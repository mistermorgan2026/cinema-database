/**
 * Bot 1: 24/7 Rolling-Cursor Recent-Year Archive Watcher (Resilient & Parallel)
 *
 * - Retries transient Archive.org/HashHackers timeouts automatically (via fetchArchivePage)
 * - Fetches pages in small parallel batches (CONCURRENCY = 3) for 3x faster runs
 * - Persists rolling cursor every batch & never stalls on a single slow page
 */

import {
  ensureSyncStateTable,
  fetchArchivePage,
  getSyncState,
  ingestOptimizedFiles,
  setSyncState,
} from "./optimizer.mjs";

const nowYear = new Date().getUTCFullYear();
const prevYear = nowYear - 1;
const envMax = parseInt(process.env.DAILY_MAX_PAGES || "0", 10) || 0;
const BATCH_CONCURRENCY = 3;

const TARGETS = [
  {
    collection: "mix_media_files",
    query: String(nowYear),
    pagesPerRun: Math.max(30, envMax),
    stateKey: `daily_cursor_mix_${nowYear}`,
  },
  {
    collection: "files",
    query: String(nowYear),
    pagesPerRun: Math.max(15, envMax),
    stateKey: `daily_cursor_files_${nowYear}`,
  },
  {
    collection: "mix_media_files",
    query: String(prevYear),
    pagesPerRun: Math.max(15, envMax),
    stateKey: `daily_cursor_mix_${prevYear}`,
  },
];

async function run() {
  console.log(`=== BOT 1: 24/7 ROLLING DAILY WATCHER START (years: ${nowYear}, ${prevYear}) ===`);
  await ensureSyncStateTable();

  let totalInserted = 0;
  let totalQuarantined = 0;
  let totalSkippedErrors = 0;

  for (const target of TARGETS) {
    let cursor = parseInt((await getSyncState(target.stateKey, "1")) || "1", 10);
    if (!Number.isFinite(cursor) || cursor < 1) cursor = 1;

    console.log(`\n[Daily] Sweeping ${target.collection} (q=${target.query}) from page ${cursor} (${target.pagesPerRun} pages)...`);

    let nextPage = cursor;
    let wrapped = false;

    for (let i = 0; i < target.pagesPerRun && !wrapped; i += BATCH_CONCURRENCY) {
      const pageNums = [];
      for (let j = 0; j < BATCH_CONCURRENCY && i + j < target.pagesPerRun; j++) {
        pageNums.push(cursor + i + j);
      }

      const results = await Promise.all(
        pageNums.map(async (page) => {
          try {
            const data = await fetchArchivePage(target.collection, target.query, page);
            return { page, data, err: null };
          } catch (err) {
            return { page, data: null, err: err.message };
          }
        })
      );

      for (const { page, data, err } of results) {
        if (err) {
          totalSkippedErrors++;
          console.warn(`[Daily] Page ${page} skipped after retries (${err}) — advancing cursor`);
          nextPage = page + 1;
          continue;
        }

        const files = Array.isArray(data?.files) ? data.files : [];
        const totalPages = Math.max(1, parseInt(data?.total_pages || "1", 10) || 1);

        console.log(
          `[Daily] ${target.collection}/${target.query} page ${page}/${totalPages}: fetched ${files.length} files (total_files=${data?.total_files ?? "n/a"})`
        );

        if (files.length === 0 || page >= totalPages) {
          console.log(`[Daily] Completed full sweep of ${target.collection}/${target.query} (page ${page}/${totalPages}). Wrapping to page 1.`);
          nextPage = 1;
          wrapped = true;
          break;
        }

        const stats = await ingestOptimizedFiles(files);
        totalInserted += stats.inserted;
        totalQuarantined += stats.quarantined;

        console.log(
          `[Daily] Page ${page} result -> inserted: ${stats.inserted}, existing: ${stats.skippedExisting}, quarantined: ${stats.quarantined}`
        );
        nextPage = page + 1;
      }

      await setSyncState(target.stateKey, String(nextPage));
    }

    console.log(`[Daily] Saved ${target.stateKey}=${nextPage}`);
  }

  await setSyncState("daily_last_run_at", new Date().toISOString());
  console.log(`\n=== BOT 1 COMPLETE: +${totalInserted} new optimized rows, ${totalQuarantined} quarantined, ${totalSkippedErrors} skipped errors ===`);
}

run().catch((err) => {
  console.error("❌ [Daily Bot Error]:", err.message);
  process.exit(1);
});
