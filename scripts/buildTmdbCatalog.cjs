#!/usr/bin/env node
/**
 * Builds or daily-syncs the isolated Turso `tmdb-catalog` database:
 *  - Mode 1 (--build-db /tmp/tmdb-catalog.db): fetches ~12k-16k top Movies, TV, Anime, Indian cinema,
 *    pre-resolves clearlogos + IMDb IDs for the top 2,500 titles, pre-bakes feeds, and builds a local SQLite DB
 *    for zero-row-write upload via `turso db create tmdb-catalog --from-file /tmp/tmdb-catalog.db`.
 *  - Mode 2 (--sync-turso): daily incremental sync via Turso HTTP pipeline (TURSO_TMDB_URL + TURSO_TMDB_RW_TOKEN).
 */

const fs = require("fs");
const { execFileSync } = require("child_process");

const TMDB_KEY = process.env.TMDB_API_KEY || "cfe422613b250f702980a3bbf9e90716";
const BASE = "https://api.themoviedb.org/3";

async function fetchJson(url, retries = 2) {
  for (let attempt = 0; attempt <= retries; attempt++) {
    try {
      const res = await fetch(url, {
        headers: { Accept: "application/json" },
        signal: AbortSignal.timeout(8000),
      });
      if (res.status === 429) {
        const waitMs = Math.min(3000, (parseInt(res.headers.get("Retry-After") || "1", 10) || 1) * 1000);
        await new Promise((r) => setTimeout(r, waitMs));
        continue;
      }
      if (!res.ok) return null;
      return await res.json();
    } catch {
      if (attempt < retries) await new Promise((r) => setTimeout(r, 300));
    }
  }
  return null;
}

async function mapPool(items, concurrency, fn) {
  const results = new Array(items.length);
  let idx = 0;
  async function worker() {
    while (idx < items.length) {
      const cur = idx++;
      results[cur] = await fn(items[cur], cur);
    }
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, worker));
  return results;
}

function pickLogo(images) {
  const logos = Array.isArray(images?.logos) ? images.logos : [];
  if (!logos.length) return "";
  const pngs = logos.filter((l) => l.file_path && !String(l.file_path).endsWith(".svg"));
  const pool = pngs.length ? pngs : logos;
  const en = pool.find((l) => l.iso_639_1 === "en") || pool[0];
  return en?.file_path || "";
}

async function collectCatalog(isDailySync) {
  const byKey = new Map();
  const upsert = (item, mediaType) => {
    if (!item || !item.id || (!item.poster_path && !item.backdrop_path)) return;
    const mt = mediaType || (item.media_type === "tv" || item.first_air_date ? "tv" : "movie");
    if (mt !== "movie" && mt !== "tv") return;
    const key = `${mt}:${item.id}`;
    const rel = item.release_date || item.first_air_date || "";
    const existing = byKey.get(key);
    const rec = {
      id: Number(item.id),
      media_type: mt,
      imdb_id: existing?.imdb_id || "",
      title: String(item.title || item.name || existing?.title || "").trim(),
      original_title: String(item.original_title || item.original_name || existing?.original_title || "").trim(),
      year: rel ? rel.slice(0, 4) : (existing?.year || ""),
      release_date: rel || (existing?.release_date || ""),
      overview: String(item.overview || existing?.overview || "").slice(0, 500),
      poster_path: item.poster_path || existing?.poster_path || "",
      backdrop_path: item.backdrop_path || existing?.backdrop_path || "",
      logo_path: existing?.logo_path || "",
      vote_average: Number(item.vote_average || existing?.vote_average || 0),
      vote_count: Number(item.vote_count || existing?.vote_count || 0),
      popularity: Number(item.popularity || existing?.popularity || 0),
      original_language: String(item.original_language || existing?.original_language || ""),
      genre_ids: JSON.stringify(Array.isArray(item.genre_ids) ? item.genre_ids : []),
      details_json: existing?.details_json || "",
    };
    if (!rec.title) return;
    byKey.set(key, rec);
  };

  const pageTasks = [];
  const addPages = (path, mediaType, pages) => {
    for (let p = 1; p <= pages; p++) {
      pageTasks.push({ url: `${BASE}${path}${path.includes("?") ? "&" : "?"}api_key=${TMDB_KEY}&page=${p}`, mediaType });
    }
  };

  if (isDailySync) {
    addPages("/trending/movie/day", "movie", 5);
    addPages("/trending/movie/week", "movie", 5);
    addPages("/trending/tv/day", "tv", 5);
    addPages("/trending/tv/week", "tv", 5);
    addPages("/discover/movie?sort_by=popularity.desc&include_adult=false", "movie", 25);
    addPages("/discover/tv?sort_by=popularity.desc&include_adult=false", "tv", 20);
    addPages("/movie/now_playing", "movie", 10);
    addPages("/movie/upcoming", "movie", 10);
    addPages("/discover/tv?with_genres=16&with_original_language=ja&sort_by=popularity.desc", "tv", 10);
    addPages("/discover/movie?with_original_language=hi&sort_by=popularity.desc", "movie", 10);
  } else {
    addPages("/trending/movie/day", "movie", 5);
    addPages("/trending/movie/week", "movie", 5);
    addPages("/trending/tv/day", "tv", 5);
    addPages("/trending/tv/week", "tv", 5);
    addPages("/movie/now_playing", "movie", 15);
    addPages("/movie/upcoming", "movie", 15);
    addPages("/discover/movie?sort_by=popularity.desc&include_adult=false", "movie", 500);
    addPages("/discover/movie?sort_by=vote_count.desc&include_adult=false", "movie", 250);
    addPages("/discover/tv?sort_by=popularity.desc&include_adult=false", "tv", 350);
    addPages("/discover/tv?sort_by=vote_count.desc&include_adult=false", "tv", 150);
    addPages("/discover/tv?with_genres=16&with_original_language=ja&sort_by=popularity.desc", "tv", 80);
    addPages("/discover/movie?with_original_language=hi&sort_by=popularity.desc", "movie", 60);
    addPages("/discover/movie?with_original_language=ta|te|ml|kn&sort_by=popularity.desc", "movie", 45);
    addPages("/discover/tv?with_original_language=ko&sort_by=popularity.desc", "tv", 40);
  }

  console.log(`[TMDB] Fetching ${pageTasks.length} list pages...`);
  let donePages = 0;
  await mapPool(pageTasks, 24, async (t) => {
    const data = await fetchJson(t.url);
    donePages++;
    if (donePages % 100 === 0) console.log(`[TMDB] Pages: ${donePages}/${pageTasks.length} (unique=${byKey.size})`);
    if (Array.isArray(data?.results)) {
      for (const r of data.results) upsert(r, t.mediaType);
    }
  });

  // Sort by popularity desc & enrich top items with full TMDBDetails fields (credits, images, videos, recs, seasons, etc.)
  const allRows = Array.from(byKey.values()).sort((a, b) => b.popularity - a.popularity);
  const enrichLimit = isDailySync ? Math.min(400, allRows.length) : Math.min(10000, allRows.length);
  console.log(`[TMDB] Enriching full details + logos + IMDb IDs for top ${enrichLimit} / ${allRows.length} titles...`);

  const trimMediaCards = (arr) =>
    Array.isArray(arr)
      ? arr.slice(0, 16).map((x) => ({
          id: x.id,
          title: x.title,
          name: x.name,
          poster_path: x.poster_path,
          backdrop_path: x.backdrop_path,
          vote_average: x.vote_average,
          vote_count: x.vote_count,
          popularity: x.popularity,
          release_date: x.release_date,
          first_air_date: x.first_air_date,
          original_language: x.original_language,
          media_type: x.media_type,
        }))
      : [];

  const trimDetailsPayload = (d) => {
    if (!d || typeof d !== "object") return "";
    const wpResults = d["watch/providers"]?.results;
    const trimmedWp = wpResults ? { results: { ...(wpResults.IN ? { IN: wpResults.IN } : {}), ...(wpResults.US ? { US: wpResults.US } : {}) } } : undefined;
    const compact = {
      id: d.id,
      title: d.title,
      name: d.name,
      original_title: d.original_title,
      original_name: d.original_name,
      original_language: d.original_language,
      overview: d.overview,
      tagline: d.tagline,
      status: d.status,
      homepage: d.homepage,
      budget: d.budget,
      revenue: d.revenue,
      runtime: d.runtime,
      episode_run_time: d.episode_run_time,
      release_date: d.release_date,
      first_air_date: d.first_air_date,
      last_air_date: d.last_air_date,
      number_of_seasons: d.number_of_seasons,
      number_of_episodes: d.number_of_episodes,
      seasons: Array.isArray(d.seasons) ? d.seasons.map((s) => ({
        season_number: s.season_number,
        name: s.name,
        episode_count: s.episode_count,
        poster_path: s.poster_path,
        air_date: s.air_date,
      })) : undefined,
      next_episode_to_air: d.next_episode_to_air || undefined,
      vote_average: d.vote_average,
      vote_count: d.vote_count,
      poster_path: d.poster_path,
      backdrop_path: d.backdrop_path,
      genres: d.genres,
      spoken_languages: d.spoken_languages,
      production_companies: Array.isArray(d.production_companies) ? d.production_companies.slice(0, 8) : undefined,
      production_countries: d.production_countries,
      networks: d.networks,
      created_by: d.created_by,
      belongs_to_collection: d.belongs_to_collection || undefined,
      imdb_id: d.imdb_id || d.external_ids?.imdb_id || undefined,
      external_ids: d.external_ids ? { imdb_id: d.external_ids.imdb_id } : undefined,
      credits: d.credits ? {
        cast: Array.isArray(d.credits.cast) ? d.credits.cast.slice(0, 18).map((c) => ({
          id: c.id,
          name: c.name,
          character: c.character,
          profile_path: c.profile_path,
        })) : [],
        crew: Array.isArray(d.credits.crew) ? d.credits.crew.filter((c) => ["Director", "Executive Producer", "Creator"].includes(c.job)).slice(0, 8).map((c) => ({
          id: c.id,
          name: c.name,
          job: c.job,
        })) : [],
      } : undefined,
      images: d.images ? {
        logos: Array.isArray(d.images.logos) ? d.images.logos.slice(0, 5) : [],
        backdrops: Array.isArray(d.images.backdrops) ? d.images.backdrops.slice(0, 12).map((b) => ({ file_path: b.file_path })) : [],
        posters: Array.isArray(d.images.posters) ? d.images.posters.slice(0, 8).map((p) => ({ file_path: p.file_path, iso_639_1: p.iso_639_1 })) : [],
      } : undefined,
      videos: d.videos ? { results: Array.isArray(d.videos.results) ? d.videos.results.slice(0, 10).map((v) => ({ key: v.key, name: v.name, type: v.type, site: v.site, official: v.official })) : [] } : undefined,
      recommendations: d.recommendations ? { results: trimMediaCards(d.recommendations.results) } : undefined,
      similar: d.similar ? { results: trimMediaCards(d.similar.results) } : undefined,
      keywords: d.keywords,
      content_ratings: d.content_ratings,
      release_dates: d.release_dates,
      reviews: d.reviews ? { results: Array.isArray(d.reviews.results) ? d.reviews.results.slice(0, 4).map((r) => ({
        id: r.id,
        author: r.author,
        content: String(r.content || "").slice(0, 350),
        created_at: r.created_at,
        author_details: r.author_details ? { rating: r.author_details.rating, avatar_path: r.author_details.avatar_path } : undefined,
      })) : [] } : undefined,
      "watch/providers": trimmedWp,
    };
    return JSON.stringify(compact);
  };

  let enriched = 0;
  await mapPool(allRows.slice(0, enrichLimit), 24, async (row) => {
    const d = await fetchJson(
      `${BASE}/${row.media_type}/${row.id}?api_key=${TMDB_KEY}&append_to_response=credits,recommendations,similar,videos,images,external_ids,keywords,content_ratings,release_dates,reviews,watch/providers&include_image_language=en,null`
    );
    if (d) {
      row.logo_path = pickLogo(d.images) || row.logo_path;
      row.imdb_id = d.imdb_id || d.external_ids?.imdb_id || row.imdb_id;
      row.details_json = trimDetailsPayload(d);
    }
    enriched++;
    if (enriched % 250 === 0) console.log(`[TMDB] Enriched: ${enriched}/${enrichLimit}`);
  });

  // Pre-bake ALL dedicated website feeds (Top 10 daily old+new mix, New Releases, Coming Soon, Anime, Regional)
  const toFeedItem = (r) => ({
    title: r.title,
    year: r.year,
    releaseDate: r.release_date || undefined,
    image: r.poster_path ? `https://image.tmdb.org/t/p/w500${r.poster_path}` : "",
    backdropUrl: r.backdrop_path ? `https://image.tmdb.org/t/p/w1280${r.backdrop_path}` : undefined,
    logoUrl: r.logo_path ? `https://image.tmdb.org/t/p/w500${r.logo_path}` : undefined,
    rating: r.vote_average ? r.vote_average.toFixed(1) : undefined,
    link: r.media_type === "tv" ? `/tv/${r.id}` : `/movie/${r.id}`,
    mediaType: r.media_type,
    tmdbId: r.id,
    imdbId: r.imdb_id || undefined,
    overview: r.overview,
  });

  // Fetch fresh Upcoming & On-the-Air specifically for Coming Soon & New Releases
  const todayIso = new Date().toISOString().slice(0, 10);
  const [upcomingRes1, upcomingRes2, upcomingTvRes1, upcomingAnimeRes1, nowPlayingRes, onAirRes] = await Promise.all([
    fetchJson(`${BASE}/discover/movie?api_key=${TMDB_KEY}&primary_release_date.gte=${todayIso}&sort_by=popularity.desc&include_adult=false&page=1`),
    fetchJson(`${BASE}/discover/movie?api_key=${TMDB_KEY}&primary_release_date.gte=${todayIso}&sort_by=popularity.desc&include_adult=false&page=2`),
    fetchJson(`${BASE}/discover/tv?api_key=${TMDB_KEY}&first_air_date.gte=${todayIso}&sort_by=popularity.desc&include_adult=false&page=1`),
    fetchJson(`${BASE}/discover/tv?api_key=${TMDB_KEY}&with_genres=16&with_original_language=ja&first_air_date.gte=${todayIso}&sort_by=popularity.desc&page=1`),
    fetchJson(`${BASE}/movie/now_playing?api_key=${TMDB_KEY}&page=1`),
    fetchJson(`${BASE}/tv/on_the_air?api_key=${TMDB_KEY}&page=1`),
  ]);
  const dateSeed = Number(todayIso.replace(/-/g, "")) || 20261215;
  const seededPick = (pool, count, salt) => {
    if (!pool.length) return [];
    const copy = [...pool];
    let s = (dateSeed + salt) >>> 0;
    for (let i = copy.length - 1; i > 0; i--) {
      s = (s * 1664525 + 1013904223) >>> 0;
      const j = s % (i + 1);
      [copy[i], copy[j]] = [copy[j], copy[i]];
    }
    return copy.slice(0, count);
  };

  const withLogos = (arr) =>
    arr.map((raw) => {
      const existing = byKey.get(`${raw.media_type || (raw.first_air_date ? "tv" : "movie")}:${raw.id}`);
      if (existing) return existing;
      return {
        id: raw.id,
        media_type: raw.first_air_date ? "tv" : "movie",
        imdb_id: "",
        title: raw.title || raw.name || "",
        year: (raw.release_date || raw.first_air_date || "").slice(0, 4),
        release_date: raw.release_date || raw.first_air_date || "",
        overview: raw.overview || "",
        poster_path: raw.poster_path || "",
        backdrop_path: raw.backdrop_path || "",
        logo_path: "",
        vote_average: raw.vote_average || 0,
      };
    });

  // Top 10 Movies Today: Daily rotating mix (5 new/recent 2024+ hits + 5 iconic older classics)
  const newMoviesPool = allRows.filter((r) => r.media_type === "movie" && r.backdrop_path && Number(r.year) >= 2024 && r.vote_count >= 50).slice(0, 35);
  const classicMoviesPool = allRows.filter((r) => r.media_type === "movie" && r.backdrop_path && Number(r.year) > 0 && Number(r.year) <= 2022 && r.vote_count >= 2500 && r.vote_average >= 7.4).slice(0, 50);
  const top10MoviesToday = [
    ...seededPick(newMoviesPool, 5, 11),
    ...seededPick(classicMoviesPool, 5, 29),
  ].slice(0, 10).map(toFeedItem);

  // Top 10 Shows Today: Daily rotating mix (5 new 2024+ shows + 5 iconic classic series)
  const newShowsPool = allRows.filter((r) => r.media_type === "tv" && r.backdrop_path && Number(r.year) >= 2024 && r.vote_count >= 30).slice(0, 35);
  const classicShowsPool = allRows.filter((r) => r.media_type === "tv" && r.backdrop_path && Number(r.year) > 0 && Number(r.year) <= 2022 && r.vote_count >= 1200 && r.vote_average >= 7.8).slice(0, 50);
  const top10ShowsToday = [
    ...seededPick(newShowsPool, 5, 43),
    ...seededPick(classicShowsPool, 5, 67),
  ].slice(0, 10).map(toFeedItem);

  const curYear = new Date().getFullYear();
  const feeds = {
    top_10_movies_today: top10MoviesToday,
    top_10_shows_today: top10ShowsToday,
    new_releases_movies: withLogos((nowPlayingRes?.results || []).filter((x) => x.backdrop_path)).slice(0, 30).map(toFeedItem),
    new_releases_tv: withLogos((onAirRes?.results || []).filter((x) => x.backdrop_path)).slice(0, 30).map(toFeedItem),
    new_releases_anime: allRows.filter((r) => r.media_type === "tv" && r.original_language === "ja" && r.genre_ids.includes("16") && Number(r.year) >= curYear - 1).slice(0, 30).map(toFeedItem),
    coming_soon_movies: withLogos([...(upcomingRes1?.results || []), ...(upcomingRes2?.results || [])].filter((x) => x.backdrop_path || x.poster_path)).slice(0, 30).map(toFeedItem),
    coming_soon_tv: withLogos((upcomingTvRes1?.results || []).filter((x) => x.backdrop_path || x.poster_path)).slice(0, 30).map(toFeedItem),
    coming_soon_anime: withLogos((upcomingAnimeRes1?.results || []).filter((x) => x.backdrop_path || x.poster_path), "tv").slice(0, 30).map(toFeedItem),
    popular_movies: allRows.filter((r) => r.media_type === "movie" && r.backdrop_path).slice(0, 40).map(toFeedItem),
    popular_tv: allRows.filter((r) => r.media_type === "tv" && r.backdrop_path).slice(0, 40).map(toFeedItem),
    anime_popular: allRows.filter((r) => r.media_type === "tv" && r.original_language === "ja" && r.genre_ids.includes("16")).slice(0, 40).map(toFeedItem),
    hindi_popular: allRows.filter((r) => r.original_language === "hi" && r.backdrop_path).slice(0, 40).map(toFeedItem),
    south_indian_popular: allRows.filter((r) => ["ta", "te", "ml", "kn"].includes(r.original_language) && r.backdrop_path).slice(0, 40).map(toFeedItem),
    korean_popular: allRows.filter((r) => r.original_language === "ko" && r.backdrop_path).slice(0, 40).map(toFeedItem),
    hollywood_popular: allRows.filter((r) => r.media_type === "movie" && r.original_language === "en" && r.backdrop_path).slice(0, 40).map(toFeedItem),
  };

  return { rows: allRows, feeds };
}

async function buildLocalDb(outPath) {
  const { rows, feeds } = await collectCatalog(false);
  const jsonlPath = "/tmp/tmdb_catalog_rows.json";
  fs.writeFileSync(jsonlPath, JSON.stringify({ rows, feeds, updatedAt: Date.now() }));

  const pyScript = `
import json, sqlite3, os
with open(${JSON.stringify(jsonlPath)}) as f:
    data = json.load(f)
out = ${JSON.stringify(outPath)}
if os.path.exists(out):
    os.remove(out)
conn = sqlite3.connect(out)
cur = conn.cursor()
cur.executescript("""
PRAGMA journal_mode=OFF;
PRAGMA synchronous=OFF;
CREATE TABLE tmdb_titles (
  id INTEGER NOT NULL,
  media_type TEXT NOT NULL,
  imdb_id TEXT DEFAULT '',
  title TEXT NOT NULL,
  original_title TEXT DEFAULT '',
  year TEXT DEFAULT '',
  release_date TEXT DEFAULT '',
  overview TEXT DEFAULT '',
  poster_path TEXT DEFAULT '',
  backdrop_path TEXT DEFAULT '',
  logo_path TEXT DEFAULT '',
  vote_average REAL DEFAULT 0,
  vote_count INTEGER DEFAULT 0,
  popularity REAL DEFAULT 0,
  original_language TEXT DEFAULT '',
  genre_ids TEXT DEFAULT '[]',
  details_json TEXT DEFAULT '',
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (media_type, id)
);
CREATE INDEX idx_tmdb_pop ON tmdb_titles(media_type, popularity DESC);
CREATE INDEX idx_tmdb_imdb ON tmdb_titles(imdb_id);
CREATE VIRTUAL TABLE tmdb_titles_fts USING fts5(title, original_title, content='tmdb_titles', content_rowid='rowid');
CREATE TABLE tmdb_feeds (
  feed_key TEXT PRIMARY KEY,
  payload TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);
""")
now = data["updatedAt"]
cur.executemany(
  "INSERT OR REPLACE INTO tmdb_titles VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
  [(r["id"], r["media_type"], r["imdb_id"], r["title"], r["original_title"], r["year"], r["release_date"], r["overview"], r["poster_path"], r["backdrop_path"], r["logo_path"], r["vote_average"], r["vote_count"], r["popularity"], r["original_language"], r["genre_ids"], r["details_json"], now) for r in data["rows"]]
)
cur.execute("INSERT INTO tmdb_titles_fts(tmdb_titles_fts) VALUES('rebuild')")
cur.executemany(
  "INSERT OR REPLACE INTO tmdb_feeds VALUES (?,?,?)",
  [(k, json.dumps(v), now) for k, v in data["feeds"].items()]
)
conn.commit()
conn.execute("VACUUM")
conn.close()
print("Built SQLite DB:", out, "rows:", len(data["rows"]))
`;
  execFileSync("python3", ["-c", pyScript], { stdio: "inherit" });
  fs.unlinkSync(jsonlPath);
}

async function tursoPipeline(tursoUrl, tursoToken, requests) {
  const httpUrl = tursoUrl.replace(/^libsql:\/\//, "https://") + "/v2/pipeline";
  const res = await fetch(httpUrl, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${tursoToken}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ requests }),
    signal: AbortSignal.timeout(15000),
  });
  if (!res.ok) throw new Error(`Turso HTTP ${res.status}: ${await res.text()}`);
  return res.json();
}

async function syncTurso() {
  const tursoUrl = process.env.TURSO_TMDB_URL;
  const tursoToken = process.env.TURSO_TMDB_RW_TOKEN;
  if (!tursoUrl || !tursoToken) throw new Error("Missing TURSO_TMDB_URL or TURSO_TMDB_RW_TOKEN");

  const { rows, feeds } = await collectCatalog(true);
  const now = Date.now();
  const arg = (v) =>
    v === null || v === undefined
      ? { type: "null" }
      : typeof v === "number"
        ? Number.isInteger(v)
          ? { type: "integer", value: String(v) }
          : { type: "float", value: v }
        : { type: "text", value: String(v) };

  const BATCH = 100;
  for (let i = 0; i < rows.length; i += BATCH) {
    const slice = rows.slice(i, i + BATCH);
    const reqs = slice.map((r) => ({
      type: "execute",
      stmt: {
        sql: `INSERT INTO tmdb_titles (id,media_type,imdb_id,title,original_title,year,release_date,overview,poster_path,backdrop_path,logo_path,vote_average,vote_count,popularity,original_language,genre_ids,details_json,updated_at)
              VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
              ON CONFLICT(media_type, id) DO UPDATE SET
                imdb_id=COALESCE(NULLIF(excluded.imdb_id,''), tmdb_titles.imdb_id),
                logo_path=COALESCE(NULLIF(excluded.logo_path,''), tmdb_titles.logo_path),
                backdrop_path=COALESCE(NULLIF(excluded.backdrop_path,''), tmdb_titles.backdrop_path),
                poster_path=COALESCE(NULLIF(excluded.poster_path,''), tmdb_titles.poster_path),
                details_json=COALESCE(NULLIF(excluded.details_json,''), tmdb_titles.details_json),
                vote_average=excluded.vote_average,
                vote_count=excluded.vote_count,
                popularity=excluded.popularity,
                updated_at=excluded.updated_at`,
        args: [
          arg(r.id), arg(r.media_type), arg(r.imdb_id), arg(r.title), arg(r.original_title),
          arg(r.year), arg(r.release_date), arg(r.overview), arg(r.poster_path), arg(r.backdrop_path),
          arg(r.logo_path), arg(r.vote_average), arg(r.vote_count), arg(r.popularity),
          arg(r.original_language), arg(r.genre_ids), arg(r.details_json), arg(now),
        ],
      },
    }));
    await tursoPipeline(tursoUrl, tursoToken, reqs);
  }

  const feedReqs = Object.entries(feeds).map(([k, v]) => ({
    type: "execute",
    stmt: {
      sql: "INSERT OR REPLACE INTO tmdb_feeds (feed_key, payload, updated_at) VALUES (?, ?, ?)",
      args: [arg(k), arg(JSON.stringify(v)), arg(now)],
    },
  }));
  feedReqs.push({ type: "execute", stmt: { sql: "INSERT INTO tmdb_titles_fts(tmdb_titles_fts) VALUES('rebuild')", args: [] } });
  await tursoPipeline(tursoUrl, tursoToken, feedReqs);
  console.log(`[TMDB Sync] Upserted ${rows.length} titles + ${Object.keys(feeds).length} feeds.`);
}

(async () => {
  const args = process.argv.slice(2);
  if (args.includes("--sync-turso")) {
    await syncTurso();
  } else {
    const outIdx = args.indexOf("--build-db");
    const outPath = outIdx >= 0 && args[outIdx + 1] ? args[outIdx + 1] : "/tmp/tmdb-catalog.db";
    await buildLocalDb(outPath);
  }
})();
