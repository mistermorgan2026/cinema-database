/**
 * Sync recent releases from HDHub4u, MoviesDrive, and 4kHDHub into Turso `cloud_catalog`.
 * Designed for GitHub Actions (runs every 6h) or manual local runs.
 *
 * Env required:
 *   TURSO_CLOUD_URL       (e.g. https://cloud-catalog-misteredward.aws-ap-northeast-1.turso.io/v2/pipeline)
 *   TURSO_CLOUD_RW_TOKEN  (read-write Turso token for cloud-catalog)
 *
 * Usage:
 *   node server/scripts/syncRecentCloudCatalog.cjs [--pages=3] [--dry-run]
 */

const fs = require('fs');
const path = require('path');

for (const f of ['.dev.vars', '.env']) {
  try {
    for (const line of fs.readFileSync(path.join(__dirname, '..', '..', f), 'utf8').split('\n')) {
      const m = line.match(/^([A-Z0-9_]+)=(.*)$/);
      if (m && !process.env[m[1]]) process.env[m[1]] = m[2].replace(/^"|"$/g, '');
    }
  } catch (_) {}
}

const TURSO_URL_RAW = process.env.TURSO_CLOUD_URL || '';
const TURSO_TOKEN = process.env.TURSO_CLOUD_RW_TOKEN || process.env.TURSO_CLOUD_TOKEN || '';
const DRY_RUN = process.argv.includes('--dry-run');
const PAGES = Number((process.argv.find((a) => a.startsWith('--pages=')) || '--pages=3').split('=')[1]) || 3;

const endpoint = TURSO_URL_RAW
  ? (TURSO_URL_RAW.startsWith('libsql://')
      ? `${TURSO_URL_RAW.replace('libsql://', 'https://').replace(/\/+$/, '')}/v2/pipeline`
      : (TURSO_URL_RAW.endsWith('/v2/pipeline') ? TURSO_URL_RAW : `${TURSO_URL_RAW.replace(/\/+$/, '')}/v2/pipeline`))
  : '';

const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';
const PROXIES = [
  'https://proxy.fastdevelopers.in/api/proxy?url=',
  'https://hash-mb-proxy.onrender.com/api/proxy?url=',
];

async function fetchHtml(url) {
  const attempts = [
    fetch(url, { headers: { 'User-Agent': UA, Accept: 'text/html' }, signal: AbortSignal.timeout(9000) }).then(async (r) => {
      if (!r.ok) throw new Error(`status ${r.status}`);
      const t = await r.text();
      if (!t || /Just a moment|cf-browser-verification/i.test(t.slice(0, 2000))) throw new Error('cf');
      return t;
    }),
    ...PROXIES.map((p) =>
      fetch(p + encodeURIComponent(url), { headers: { 'User-Agent': UA }, signal: AbortSignal.timeout(12000) }).then(async (r) => {
        if (!r.ok) throw new Error(`proxy ${r.status}`);
        const t = await r.text();
        if (!t || /Just a moment|Failed to fetch resource/i.test(t.slice(0, 2000))) throw new Error('proxy cf');
        return t;
      })
    ),
  ];
  return Promise.any(attempts);
}

function rot13(str) {
  return str.replace(/[a-zA-Z]/g, (c) => String.fromCharCode((c <= 'Z' ? 90 : 122) >= (c = c.charCodeAt(0) + 13) ? c : c - 26));
}

async function resolveGreenmotors(gmUrl) {
  try {
    const gHtml = await fetchHtml(gmUrl);
    const m = gHtml.match(/s\('o','([^']+)'/);
    if (!m) return null;
    const payload = JSON.parse(Buffer.from(rot13(Buffer.from(Buffer.from(m[1], 'base64').toString('utf8'), 'base64').toString('utf8')), 'base64').toString('utf8'));
    if (!payload?.o) return null;
    const hbUrl = Buffer.from(payload.o, 'base64').toString('utf8');
    const hHtml = await fetchHtml(hbUrl);
    const hc = hHtml.match(/https?:\/\/[^"'\s]*(?:hubcloud|hubdrive|gdflix)\.[^"'\s]+/i);
    return hc ? hc[0] : null;
  } catch (_) {
    return null;
  }
}

function normalizeTitle(s) {
  return String(s || '')
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/&#038;|&amp;/g, '&')
    .toLowerCase()
    .replace(/\b(19\d{2}|20\d{2})\b/g, ' ')
    .replace(/\b(web-dl|webrip|bluray|hdrip|hdts|camrip|hindi|english|tamil|telugu|malayalam|kannada|punjabi|swedish|spanish|korean|japanese|french|german|dual audio|multi audio|multi|full movie|season\s*\d+|s\d{1,2}|e\d{1,2}|4k|2160p|1080p|720p|480p|x264|x265|hevc|av1|10bit|esubs?|dd5\.1|ddp5\.1|sdr|hdr|dv|dolby vision|imax)\b/gi, ' ')
    .replace(/[^a-z0-9\s]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function extractCleanDisplayTitle(postTitle) {
  const cleaned = String(postTitle || '')
    .replace(/&#038;|&amp;/g, '&')
    .replace(/^(?:4K|2160p|1080p|720p)\s+/i, '')
    .replace(/\s*\(?(19\d{2}|20\d{2})\)?.*$/i, '')
    .replace(/\s*\[.*$/i, '')
    .trim();
  return cleaned || String(postTitle || '').trim();
}

function parseSizeBytes(txt) {
  const m = String(txt || '').match(/([\d.]+)\s*(GB|MB)/i);
  if (!m) return 0;
  return Math.round(parseFloat(m[1]) * (m[2].toUpperCase() === 'GB' ? 1024 * 1024 * 1024 : 1024 * 1024));
}

function parseQuality(txt) {
  const m = String(txt || '').match(/\b(2160p|4K|1080p|720p|480p)\b/i);
  if (!m) return 'HD';
  return (m[1].toUpperCase() === '4K' || m[1] === '2160p') ? '2160p' : m[1].toLowerCase();
}

function parseAudio(txt) {
  const langs = [];
  for (const l of ['Hindi', 'English', 'Tamil', 'Telugu', 'Malayalam', 'Kannada', 'Punjabi', 'Korean', 'Japanese']) {
    if (new RegExp(`\\b${l}\\b`, 'i').test(txt)) langs.push(l);
  }
  if (langs.length) return langs.join(', ');
  if (/\bmulti\b/i.test(txt)) return 'Multi';
  return 'Original';
}

function parseSeasonEpisode(postTitle, labelText) {
  const combined = `${postTitle} ${labelText}`;
  const isSeries = /\b(?:season|s0?\d{1,2}|all episodes|complete)\b/i.test(postTitle);
  const sMatch = combined.match(/\b(?:season\s*|s)0?(\d{1,2})\b/i);
  const eMatch = combined.match(/\b(?:e|ep|episode)\s*0?(\d{1,3})\b/i);
  const isBatch = /\b(?:zip|batch|complete|all episodes)\b/i.test(labelText) ? 1 : 0;
  return {
    season: isSeries && sMatch ? Number(sMatch[1]) : null,
    episode: isSeries && eMatch ? Number(eMatch[1]) : null,
    is_batch: isBatch,
  };
}

async function scrapeWpSite(baseUrl, sourceName, postPattern) {
  const entries = [];
  const seenPosts = new Set();

  for (let p = 1; p <= PAGES; p++) {
    const pageUrl = p === 1 ? baseUrl : `${baseUrl}/page/${p}/`;
    let html = '';
    try {
      html = await fetchHtml(pageUrl);
    } catch (e) {
      console.warn(`[${sourceName}] page ${p} failed:`, e.message);
      continue;
    }

    const aRe = /<a[^>]+href=["']([^"']+)["'][^>]*>(.*?)<\/a>/gis;
    let am;
    while ((am = aRe.exec(html)) !== null) {
      let href = am[1];
      const txt = am[2].replace(/<[^>]+>/g, ' ').replace(/&#038;|&amp;/g, '&').replace(/\s+/g, ' ').trim();
      if (!href || href.startsWith('#') || /\/category\/|\/tag\/|\/page\/|\/author\/|wp-content|wp-json/i.test(href)) continue;
      if (!txt || txt.length < 6) continue;
      if (postPattern && !postPattern.test(href)) continue;
      if (href.startsWith('/')) href = `${baseUrl}${href}`;
      if (!href.startsWith('http')) continue;
      if (seenPosts.has(href)) continue;
      seenPosts.add(href);
      entries.push({ url: href, title: txt });
    }
  }

  console.log(`[${sourceName}] discovered ${entries.length} posts`);
  const rows = [];
  let idx = 0;

  await Promise.all(
    Array.from({ length: 6 }, async () => {
      while (idx < entries.length) {
        const post = entries[idx++];
        try {
          const pHtml = await fetchHtml(post.url);
          const yearMatch = post.title.match(/\b(19\d{2}|20\d{2})\b/);
          const year = yearMatch ? Number(yearMatch[1]) : null;
          const canonical = normalizeTitle(post.title);
          if (!canonical) continue;
          const displayTitle = extractCleanDisplayTitle(post.title);
          const audio = parseAudio(post.title);

          const lRe = /<a[^>]+href=["'](https?:\/\/[^"']+)["'][^>]*>(.*?)<\/a>/gis;
          const seenLinks = new Set();
          let lm;
          while ((lm = lRe.exec(pHtml)) !== null) {
            let href = lm[1];
            if (!/(?:hubdrive|hubcloud|gdflix|mdrive|greenmotors)\./i.test(href)) continue;
            if (/\.(?:png|jpe?g|webp|gif|svg|ico|css|js)(?:\?|$)/i.test(href) || /wp-content|favicon/i.test(href)) continue;
            if (seenLinks.has(href)) continue;
            seenLinks.add(href);

            if (/greenmotors\./i.test(href)) {
              href = await resolveGreenmotors(href);
              if (!href) continue;
            }

            const label = lm[2].replace(/<[^>]+>/g, ' ').replace(/&#038;|&amp;/g, '&').replace(/[^\x20-\x7E–—]/g, ' ').replace(/\s+/g, ' ').trim();
            const quality = parseQuality(`${label} ${post.title}`);
            const sizeBytes = parseSizeBytes(label);
            const { season, episode, is_batch } = parseSeasonEpisode(post.title, label);
            const fileName = season !== null
              ? `${displayTitle} S${String(season).padStart(2, '0')}${episode !== null ? `E${String(episode).padStart(2, '0')}` : ''} — ${label || quality}`
              : `${displayTitle}${year ? ` (${year})` : ''} — ${label || quality}`;

            rows.push({
              post_id: Math.abs([...post.url].reduce((h, c) => ((h << 5) - h + c.charCodeAt(0)) | 0, 0)),
              source: sourceName,
              post_title: displayTitle,
              canonical_title: canonical,
              file_name: fileName,
              label: label || quality,
              quality,
              season,
              episode,
              is_batch,
              year,
              size_bytes: sizeBytes,
              audio,
              drive_url: href,
              server_type: /hubcloud/i.test(href) ? 'hubcloud' : (/hubdrive/i.test(href) ? 'hubdrive' : (/mdrive/i.test(href) ? 'mdrive' : 'gdflix')),
              storage_name: 'Cloud Drive',
              status: 'active',
            });
          }
        } catch (_) {}
      }
    })
  );

  return rows;
}

async function tursoPipeline(requests) {
  const res = await fetch(endpoint, {
    method: 'POST',
    headers: { Authorization: `Bearer ${TURSO_TOKEN}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ requests: [...requests, { type: 'close' }] }),
  });
  if (!res.ok) throw new Error(`Turso HTTP ${res.status}: ${await res.text()}`);
  return res.json();
}

function toArg(v) {
  if (v === null || v === undefined) return { type: 'null' };
  if (typeof v === 'number' && Number.isInteger(v)) return { type: 'integer', value: String(v) };
  return { type: 'text', value: String(v) };
}

(async () => {
  const allRows = [
    ...(await scrapeWpSite('https://new8.hdhub4u.cl', 'hdhub4u', /full-movie|all-episodes|season|hindi|webrip|bluray/i)),
    ...(await scrapeWpSite('https://new3.moviesdrive.beer', 'moviesdrive', /full-movie|season|web-dl|bluray|hdrip/i)),
    ...(await scrapeWpSite('https://4khdhub.one', '4khdhub', /movie|series|season/i)),
  ];

  // Deduplicate by drive_url in-memory
  const uniqueMap = new Map();
  for (const r of allRows) {
    if (!uniqueMap.has(r.drive_url)) uniqueMap.set(r.drive_url, r);
  }
  const candidates = Array.from(uniqueMap.values());
  console.log(`Total scraped unique drive_url candidates: ${candidates.length}`);

  if (DRY_RUN || !endpoint || !TURSO_TOKEN) {
    console.log('Dry run or missing TURSO_CLOUD_RW_TOKEN — sample rows:', candidates.slice(0, 5));
    return;
  }

  // Check existing drive_urls in batches of 80 to avoid duplicate inserts
  const existing = new Set();
  for (let i = 0; i < candidates.length; i += 80) {
    const batch = candidates.slice(i, i + 80);
    const placeholders = batch.map(() => '?').join(',');
    const res = await tursoPipeline([{
      type: 'execute',
      stmt: {
        sql: `SELECT drive_url FROM cloud_catalog WHERE drive_url IN (${placeholders})`,
        args: batch.map((b) => toArg(b.drive_url)),
      },
    }]);
    const rows = res?.results?.[0]?.response?.result?.rows || [];
    for (const r of rows) {
      if (r[0]?.value) existing.add(r[0].value);
    }
  }

  const toInsert = candidates.filter((r) => !existing.has(r.drive_url));
  console.log(`Already in DB: ${existing.size} | New rows to insert: ${toInsert.length}`);

  let inserted = 0;
  for (let i = 0; i < toInsert.length; i += 25) {
    const chunk = toInsert.slice(i, i + 25);
    const reqs = [];
    for (const r of chunk) {
      reqs.push({
        type: 'execute',
        stmt: {
          sql: `INSERT INTO cloud_catalog (post_id, source, post_title, canonical_title, file_name, label, quality, season, episode, is_batch, year, size_bytes, audio, drive_url, server_type, storage_name, is_fixed, status) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)`,
          args: [
            toArg(r.post_id), toArg(r.source), toArg(r.post_title), toArg(r.canonical_title),
            toArg(r.file_name), toArg(r.label), toArg(r.quality), toArg(r.season),
            toArg(r.episode), toArg(r.is_batch), toArg(r.year), toArg(r.size_bytes),
            toArg(r.audio), toArg(r.drive_url), toArg(r.server_type), toArg(r.storage_name), toArg(r.status),
          ],
        },
      });
      reqs.push({
        type: 'execute',
        stmt: {
          sql: `INSERT INTO cloud_catalog_fts(rowid, canonical_title, post_title, file_name) VALUES (last_insert_rowid(), ?, ?, ?)`,
          args: [toArg(r.canonical_title), toArg(r.post_title), toArg(r.file_name)],
        },
      });
    }
    await tursoPipeline(reqs);
    inserted += chunk.length;
  }

  console.log(`Done! Inserted ${inserted} new cloud_catalog rows.`);
})();

