import path from "node:path";
import zlib from "node:zlib";
import readline from "node:readline";
import { Readable } from "node:stream";
import {
  ROOT_DIR,
  loadConfig,
  readJson,
  writeJsonPretty,
  fetchWithRetry,
  tmdbFetchJson,
  normalizeImdbId,
  normalizeLangCode,
  runPool,
  ShardStore,
  parseCliArgs,
  formatUtcDate,
} from "./lib.mjs";

const EXPORT_PREFIX = {
  movie: "movie_ids",
  tv: "tv_series_ids",
};

function normalizeTmdbRecord(raw) {
  const orig = normalizeLangCode(raw.original_language);
  const spokenSet = new Set();
  if (Array.isArray(raw.spoken_languages)) {
    for (const lang of raw.spoken_languages) {
      const code = normalizeLangCode(lang?.iso_639_1);
      if (code) spokenSet.add(code);
    }
  }
  const imdb = normalizeImdbId(raw.imdb_id || raw.external_ids?.imdb_id);

  const rec = {};
  if (imdb) rec.imdb = imdb;
  if (orig) rec.orig = orig;
  rec.spoken = [...spokenSet].sort();
  return rec;
}

async function fetchDailyExportStream(mediaType) {
  const prefix = EXPORT_PREFIX[mediaType];
  const now = new Date();

  // Try today UTC, then yesterday, then 2 days ago (exports publish by ~08:00 UTC)
  for (let offset = 0; offset <= 2; offset++) {
    const d = new Date(now.getTime() - offset * 86400 * 1000);
    const stamp = formatUtcDate(d, "TMDB_EXPORT");
    const url = `https://files.tmdb.org/p/exports/${prefix}_${stamp}.json.gz`;
    const res = await fetchWithRetry(url, {}, { timeoutMs: 25000, retries: 2 });
    if (res.ok && res.body) {
      return {
        dateStr: formatUtcDate(d, "ISO"),
        stream: Readable.fromWeb(res.body).pipe(zlib.createGunzip()),
      };
    }
  }
  throw new Error(`Unable to download TMDB daily export for ${mediaType}`);
}

async function scanUnindexedFromExport(mediaType, indexedSet, skip404Set, cfg) {
  const { dateStr, stream } = await fetchDailyExportStream(mediaType);
  const rl = readline.createInterface({ input: stream, crlfDelay: Infinity });

  const candidates = [];
  let totalLines = 0;
  const includeAdult = Boolean(cfg.tmdb?.includeAdult);
  const minPop = Number(cfg.tmdb?.minPopularityOnSeed ?? 0);

  for await (const line of rl) {
    if (!line) continue;
    totalLines++;
    let row;
    try {
      row = JSON.parse(line);
    } catch {
      continue;
    }
    if (!row?.id) continue;
    if (!includeAdult && row.adult) continue;
    if (row.video) continue;

    const idStr = String(row.id);
    if (indexedSet.has(idStr) || skip404Set.has(idStr)) continue;

    const pop = Number(row.popularity || 0);
    if (pop < minPop) continue;

    candidates.push({ id: Number(row.id), popularity: pop });
  }

  candidates.sort((a, b) => b.popularity - a.popularity || a.id - b.id);
  return { dateStr, totalLines, candidates };
}

async function fetchChangedIds(mediaType, startDate, endDate, timeoutMs) {
  const ids = new Set();
  let page = 1;
  let totalPages = 1;

  while (page <= totalPages && page <= 500) {
    const res = await tmdbFetchJson(
      `/${mediaType}/changes`,
      { start_date: startDate, end_date: endDate, page },
      timeoutMs
    );
    if (!res.data || !Array.isArray(res.data.results)) break;
    for (const item of res.data.results) {
      if (item?.id && !item.adult) {
        ids.add(Number(item.id));
      }
    }
    totalPages = Number(res.data.total_pages || 1);
    page++;
  }

  return [...ids];
}

async function fetchAndStoreIds(mediaType, ids, store, skip404Set, cfg) {
  const concurrency = Number(cfg.tmdb?.concurrency || 18);
  const timeoutMs = Number(cfg.tmdb?.requestTimeoutMs || 8000);

  let updated = 0;
  let notFound = 0;
  let failed = 0;

  await runPool(ids, concurrency, async (id) => {
    const res = await tmdbFetchJson(
      `/${mediaType}/${id}`,
      { append_to_response: "external_ids" },
      timeoutMs
    );
    if (res.status === 404) {
      skip404Set.add(String(id));
      notFound++;
      return;
    }
    if (!res.data) {
      failed++;
      return;
    }
    const rec = normalizeTmdbRecord(res.data);
    const changed = await store.setByNumericId(id, rec);
    if (changed) updated++;
  });

  return { updated, notFound, failed };
}

async function main() {
  const args = parseCliArgs(process.argv);
  const mode = String(args.mode || "update").toLowerCase();
  const cfg = await loadConfig();

  const types = String(args.types || "movie,tv")
    .split(",")
    .map((s) => s.trim().toLowerCase())
    .filter((t) => t === "movie" || t === "tv");

  const shardSize = Number(cfg.sharding?.tmdbShardSize || 10000);
  const batchOverride = args.batch ? Number(args.batch) : null;
  const totalBatchBudget =
    Number.isFinite(batchOverride) && batchOverride > 0
      ? batchOverride
      : Number(cfg.tmdb?.seedBatchSize || 15000);

  const cursorPath = path.join(ROOT_DIR, "state", "tmdb_cursor.json");
  const skip404Path = path.join(ROOT_DIR, "state", "tmdb_404.json");

  const cursor = (await readJson(cursorPath, {})) || {};
  cursor.remainingUnindexed = cursor.remainingUnindexed || {};
  const skip404Raw = (await readJson(skip404Path, { movie: [], tv: [] })) || {
    movie: [],
    tv: [],
  };

  const todayIso = formatUtcDate(new Date(), "ISO");
  const lookbackDays = Math.max(1, Math.min(14, Number(cfg.tmdb?.changesLookbackDays || 2)));
  const defaultStart = formatUtcDate(
    new Date(Date.now() - lookbackDays * 86400 * 1000),
    "ISO"
  );
  const changesStartDate =
    cursor.lastChangesDate &&
    (Date.now() - Date.parse(cursor.lastChangesDate)) / 86400000 <= 13
      ? cursor.lastChangesDate
      : defaultStart;

  const perTypeBudget = Math.max(1, Math.floor(totalBatchBudget / Math.max(1, types.length)));
  let latestExportDate = cursor.lastExportDate || null;

  for (const mediaType of types) {
    const store = new ShardStore(
      path.join(ROOT_DIR, "data", "tmdb", mediaType),
      shardSize
    );
    const indexedSet = await store.loadAllIndexedKeys();
    const skip404Set = new Set((skip404Raw[mediaType] || []).map(String));

    console.log(
      `[TMDB:${mediaType}] mode=${mode} indexed=${indexedSet.size} known404=${skip404Set.size}`
    );

    const { dateStr, totalLines, candidates } = await scanUnindexedFromExport(
      mediaType,
      indexedSet,
      skip404Set,
      cfg
    );
    latestExportDate = dateStr;

    let idsToFetch = [];

    if (mode === "seed") {
      idsToFetch = candidates.slice(0, perTypeBudget).map((c) => c.id);
      cursor.remainingUnindexed[mediaType] = Math.max(
        0,
        candidates.length - idsToFetch.length
      );
      console.log(
        `[TMDB:${mediaType}] export=${dateStr} total=${totalLines} unindexed=${candidates.length} fetching=${idsToFetch.length}`
      );
    } else {
      // Incremental mode:
      // 1) Grab newly created titles from today's export (capped safely if repo is still unseeded)
      const newCap = Math.min(perTypeBudget, 2500);
      const newIds = candidates.slice(0, newCap).map((c) => c.id);

      // 2) Refresh already-indexed titles modified in /changes
      const changedIds = await fetchChangedIds(
        mediaType,
        changesStartDate,
        todayIso,
        Number(cfg.tmdb?.requestTimeoutMs || 8000)
      );
      const relevantChanged = changedIds.filter((id) =>
        indexedSet.has(String(id))
      );

      const merged = new Set([...newIds, ...relevantChanged]);
      idsToFetch = [...merged];
      cursor.remainingUnindexed[mediaType] = Math.max(
        0,
        candidates.length - newIds.length
      );
      console.log(
        `[TMDB:${mediaType}] export=${dateStr} new=${newIds.length} changedIndexed=${relevantChanged.length} totalFetching=${idsToFetch.length}`
      );
    }

    if (idsToFetch.length > 0) {
      const res = await fetchAndStoreIds(
        mediaType,
        idsToFetch,
        store,
        skip404Set,
        cfg
      );
      const shardsWritten = await store.flush();
      console.log(
        `[TMDB:${mediaType}] updated=${res.updated} notFound=${res.notFound} failed=${res.failed} shardsWritten=${shardsWritten}`
      );
    }

    skip404Raw[mediaType] = [...skip404Set].sort((a, b) => Number(a) - Number(b));
  }

  cursor.lastExportDate = latestExportDate;
  if (mode === "seed") {
    cursor.lastSeedRun = new Date().toISOString();
  } else {
    cursor.lastChangesDate = todayIso;
    cursor.lastUpdateRun = new Date().toISOString();
  }

  await writeJsonPretty(cursorPath, cursor);
  await writeJsonPretty(skip404Path, skip404Raw);
}

main().catch((err) => {
  console.error("sync-tmdb failed:", err);
  process.exit(1);
});
