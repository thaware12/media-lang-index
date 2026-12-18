import fs from "node:fs/promises";
import { existsSync } from "node:fs";
import path from "node:path";
import {
  ROOT_DIR,
  loadConfig,
  readJson,
  writeJsonCompact,
  writeJsonPretty,
  parseImdbNumeric,
  shardKeyForNumeric,
} from "./lib.mjs";

async function readAllShardsInDir(dirPath) {
  const entries = [];
  if (!existsSync(dirPath)) return entries;
  const files = (await fs.readdir(dirPath))
    .filter((f) => f.endsWith(".json"))
    .sort();
  for (const file of files) {
    const obj = await readJson(path.join(dirPath, file), {});
    if (!obj) continue;
    for (const [k, v] of Object.entries(obj)) {
      entries.push([k, v]);
    }
  }
  return entries;
}

function extractSeasonMap(epsObj) {
  if (!epsObj || typeof epsObj !== "object") return null;
  const bySeason = new Map();

  for (const [epKey, epLangs] of Object.entries(epsObj)) {
    if (!Array.isArray(epLangs) || epLangs.length === 0) continue;
    const seasonNum = Number(String(epKey).split(":")[0]);
    if (!Number.isInteger(seasonNum) || seasonNum < 1) continue;
    const key = String(seasonNum);
    let set = bySeason.get(key);
    if (!set) {
      set = new Set();
      bySeason.set(key, set);
    }
    for (const lang of epLangs) {
      if (lang) set.add(String(lang));
    }
  }

  if (bySeason.size === 0) return null;
  const out = {};
  const sortedKeys = [...bySeason.keys()].sort((a, b) => Number(a) - Number(b));
  for (const k of sortedKeys) {
    out[k] = [...bySeason.get(k)].sort();
  }
  return out;
}

function mergeSeasonMaps(existingMap, incomingMap) {
  if (!incomingMap) return existingMap || null;
  if (!existingMap) return incomingMap;

  const merged = new Map();
  for (const src of [existingMap, incomingMap]) {
    for (const [seasonKey, langs] of Object.entries(src)) {
      let set = merged.get(seasonKey);
      if (!set) {
        set = new Set();
        merged.set(seasonKey, set);
      }
      for (const l of langs || []) {
        if (l) set.add(String(l));
      }
    }
  }

  const out = {};
  const sortedKeys = [...merged.keys()].sort((a, b) => Number(a) - Number(b));
  for (const k of sortedKeys) {
    out[k] = [...merged.get(k)].sort();
  }
  return out;
}

async function main() {
  const cfg = await loadConfig();
  const imdbShardSize = Number(cfg.sharding?.imdbShardSize || 100000);
  const tmdbShardSize = Number(cfg.sharding?.tmdbShardSize || 10000);
  const generateLangLists = cfg.sharding?.generatePerLanguageLists !== false;

  const tmdbMovies = await readAllShardsInDir(
    path.join(ROOT_DIR, "data", "tmdb", "movie")
  );
  const tmdbTv = await readAllShardsInDir(
    path.join(ROOT_DIR, "data", "tmdb", "tv")
  );
  const mfEntries = await readAllShardsInDir(
    path.join(ROOT_DIR, "data", "mediafusion", "raw")
  );
  const aioEntries = await readAllShardsInDir(
    path.join(ROOT_DIR, "data", "aiostreams", "raw")
  );

  const unifiedByImdb = new Map();
  const origLangCounts = new Map();
  const streamLangLists = new Map();

  const countOrig = (lang) => {
    if (!lang) return;
    origLangCounts.set(lang, (origLangCounts.get(lang) || 0) + 1);
  };

  for (const [tmdbIdStr, rec] of tmdbMovies) {
    countOrig(rec.orig);
    if (!rec.imdb) continue;
    unifiedByImdb.set(rec.imdb, {
      tmdb: Number(tmdbIdStr),
      type: "movie",
      orig: rec.orig || null,
      spoken: Array.isArray(rec.spoken) ? rec.spoken : [],
      mf: [],
    });
  }

  for (const [tmdbIdStr, rec] of tmdbTv) {
    countOrig(rec.orig);
    if (!rec.imdb) continue;
    const prev = unifiedByImdb.get(rec.imdb);
    if (!prev) {
      unifiedByImdb.set(rec.imdb, {
        tmdb: Number(tmdbIdStr),
        type: "tv",
        orig: rec.orig || null,
        spoken: Array.isArray(rec.spoken) ? rec.spoken : [],
        mf: [],
      });
    }
  }

  let seasonMapCount = 0;

  const mergeStreamSource = (entries, includeSeasons = false) => {
    for (const [imdbId, srcRec] of entries) {
      const langs = Array.isArray(srcRec?.langs) ? srcRec.langs : [];
      const seasonMap = includeSeasons ? extractSeasonMap(srcRec?.eps) : null;

      const allLangs = new Set(langs);
      if (seasonMap) {
        for (const epLangs of Object.values(seasonMap)) {
          for (const l of epLangs) allLangs.add(l);
        }
      }

      let existing = unifiedByImdb.get(imdbId);
      if (existing) {
        const merged = new Set([...(existing.mf || []), ...allLangs]);
        existing.mf = [...merged].sort();
      } else {
        existing = {
          tmdb: null,
          type: srcRec?.type || "movie",
          orig: null,
          spoken: [],
          mf: [...allLangs].sort(),
        };
        unifiedByImdb.set(imdbId, existing);
      }

      if (seasonMap) {
        const mergedSeasons = mergeSeasonMaps(existing.s, seasonMap);
        if (mergedSeasons && Object.keys(mergedSeasons).length > 0) {
          existing.s = mergedSeasons;
        }
      }
    }
  };

  mergeStreamSource(mfEntries, false);
  mergeStreamSource(aioEntries, true);

  for (const [imdbId, record] of unifiedByImdb.entries()) {
    if (record.s) seasonMapCount++;
    for (const lang of record.mf || []) {
      let set = streamLangLists.get(lang);
      if (!set) {
        set = new Set();
        streamLangLists.set(lang, set);
      }
      set.add(imdbId);
    }
  }

  const shards = new Map();
  for (const [imdbId, record] of unifiedByImdb.entries()) {
    const num = parseImdbNumeric(imdbId);
    if (num == null) continue;
    const sk = shardKeyForNumeric(num, imdbShardSize);
    let bucket = shards.get(sk);
    if (!bucket) {
      bucket = {};
      shards.set(sk, bucket);
    }
    bucket[imdbId] = record;
  }

  const imdbDir = path.join(ROOT_DIR, "data", "imdb");
  await fs.mkdir(imdbDir, { recursive: true });
  for (const [sk, bucket] of shards.entries()) {
    await writeJsonCompact(path.join(imdbDir, `${sk}.json`), bucket);
  }

  const mfLangCounts = {};
  const langsDir = path.join(ROOT_DIR, "data", "mediafusion", "langs");
  if (generateLangLists && streamLangLists.size > 0) {
    await fs.mkdir(langsDir, { recursive: true });
  }

  for (const lang of [...streamLangLists.keys()].sort()) {
    const sortedIds = [...streamLangLists.get(lang)].sort((a, b) => {
      return (parseImdbNumeric(a) || 0) - (parseImdbNumeric(b) || 0);
    });
    mfLangCounts[lang] = sortedIds.length;
    if (generateLangLists) {
      await writeJsonPretty(path.join(langsDir, `${lang}.json`), sortedIds);
    }
  }

  const sortedOrigCounts = Object.fromEntries(
    [...origLangCounts.entries()].sort((a, b) => b[1] - a[1])
  );

  const manifest = {
    schemaVersion: 1,
    updatedAt: new Date().toISOString(),
    sharding: {
      tmdbShardSize,
      imdbShardSize,
    },
    stats: {
      tmdbMovies: tmdbMovies.length,
      tmdbTv: tmdbTv.length,
      imdbEntries: unifiedByImdb.size,
      mediafusionEntries: mfEntries.length,
      aiostreamsEntries: aioEntries.length,
      aiostreamsWithSeasons: seasonMapCount,
    },
    originalLanguages: sortedOrigCounts,
    mediafusionLanguages: mfLangCounts,
  };

  await writeJsonPretty(path.join(ROOT_DIR, "data", "manifest.json"), manifest);
  console.log(
    `[BUILD] imdbEntries=${unifiedByImdb.size} imdbShards=${shards.size} mfEntries=${mfEntries.length} aioEntries=${aioEntries.length} withSeasons=${seasonMapCount} langs=${Object.keys(mfLangCounts).length}`
  );
}

main().catch((err) => {
  console.error("build-index failed:", err);
  process.exit(1);
});
