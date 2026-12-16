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

  const mergeStreamSource = (entries) => {
    for (const [imdbId, srcRec] of entries) {
      const langs = Array.isArray(srcRec?.langs) ? srcRec.langs : [];
      const existing = unifiedByImdb.get(imdbId);
      if (existing) {
        const merged = new Set([...(existing.mf || []), ...langs]);
        existing.mf = [...merged].sort();
      } else {
        unifiedByImdb.set(imdbId, {
          tmdb: null,
          type: srcRec?.type || "movie",
          orig: null,
          spoken: [],
          mf: [...new Set(langs)].sort(),
        });
      }
    }
  };

  mergeStreamSource(mfEntries);
  mergeStreamSource(aioEntries);

  for (const [imdbId, record] of unifiedByImdb.entries()) {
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
    },
    originalLanguages: sortedOrigCounts,
    mediafusionLanguages: mfLangCounts,
  };

  await writeJsonPretty(path.join(ROOT_DIR, "data", "manifest.json"), manifest);
  console.log(
    `[BUILD] imdbEntries=${unifiedByImdb.size} imdbShards=${shards.size} mfEntries=${mfEntries.length} aioEntries=${aioEntries.length} langs=${Object.keys(mfLangCounts).length}`
  );
}

main().catch((err) => {
  console.error("build-index failed:", err);
  process.exit(1);
});
