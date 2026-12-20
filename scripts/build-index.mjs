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

const ALLOWED_FORMATS = new Set(["imdb", "tmdb", "tvdb", "kitsu"]);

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

function normalizeRawEpisodes(epsObj) {
  if (!epsObj || typeof epsObj !== "object") return null;

  const entries = [];
  for (const [epKey, epLangs] of Object.entries(epsObj)) {
    if (!Array.isArray(epLangs)) continue;
    const m = String(epKey).match(/^(\d+):(\d+)$/);
    if (!m) continue;
    const s = Number(m[1]);
    const e = Number(m[2]);
    if (s < 1 || e < 1) continue;

    const cleanLangs = Array.from(
      new Set(
        epLangs
          .map((l) => String(l || "").trim().toLowerCase())
          .filter(Boolean)
      )
    ).sort();

    entries.push({ key: `${s}:${e}`, s, e, langs: cleanLangs });
  }

  if (entries.length === 0) return null;

  entries.sort((a, b) => a.s - b.s || a.e - b.e);
  const out = {};
  for (const item of entries) {
    out[item.key] = item.langs;
  }
  return out;
}

function normalizeCountsObj(rawN) {
  if (!rawN || typeof rawN !== "object") return null;
  const keys = Object.keys(rawN)
    .filter((k) => /^\d+$/.test(k) && Number(k) >= 1)
    .sort((a, b) => Number(a) - Number(b));
  if (keys.length === 0) return null;
  const out = {};
  for (const k of keys) {
    const v = Number(rawN[k]);
    if (Number.isInteger(v) && v >= 1) out[String(Number(k))] = v;
  }
  return Object.keys(out).length > 0 ? out : null;
}

function normalizeCutObj(rawCut) {
  if (!rawCut || typeof rawCut !== "object") return null;
  const out = {};
  for (const [k, v] of Object.entries(rawCut).sort(([a], [b]) =>
    a.localeCompare(b)
  )) {
    const lang = String(k || "").trim().toLowerCase();
    const num = Number(v);
    if (!/^[a-z]{2,3}$/.test(lang)) continue;
    if (Number.isInteger(num) && num >= 0) {
      out[lang] = num;
    }
  }
  return Object.keys(out).length > 0 ? out : null;
}

function normalizeRawFormats(fmtsObj) {
  if (!fmtsObj || typeof fmtsObj !== "object") return null;
  const out = {};

  for (const fmt of ["imdb", "tmdb", "tvdb", "kitsu"]) {
    const raw = fmtsObj[fmt];
    if (!raw || typeof raw !== "object") continue;

    if (typeof raw.same === "string" && ALLOWED_FORMATS.has(raw.same)) {
      out[fmt] = { same: raw.same };
      continue;
    }

    const cleanN = normalizeCountsObj(raw.n);
    const cleanEps = normalizeRawEpisodes(raw.eps);
    const cleanCut = normalizeCutObj(raw.cut);
    if (!cleanN && !cleanEps && !cleanCut) continue;

    const entry = {};
    if (cleanN) entry.n = cleanN;
    if (cleanEps) entry.eps = cleanEps;
    if (cleanCut) entry.cut = cleanCut;
    out[fmt] = entry;
  }

  return Object.keys(out).length > 0 ? out : null;
}

function mergeRawEpisodes(existingEps, incomingEps) {
  if (!incomingEps) return existingEps || null;
  if (!existingEps) return incomingEps;
  return normalizeRawEpisodes({ ...existingEps, ...incomingEps });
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

  let episodesMapCount = 0;
  let multiFormatCount = 0;

  const mergeStreamSource = (entries, includeEpisodes = false) => {
    for (const [imdbId, srcRec] of entries) {
      const langs = Array.isArray(srcRec?.langs) ? srcRec.langs : [];
      const rawEps = includeEpisodes ? normalizeRawEpisodes(srcRec?.eps) : null;
      const rawFmts = includeEpisodes ? normalizeRawFormats(srcRec?.fmts) : null;

      const allLangs = new Set(langs);
      if (rawEps) {
        for (const epLangs of Object.values(rawEps)) {
          for (const l of epLangs) allLangs.add(l);
        }
      }
      if (rawFmts) {
        for (const f of Object.values(rawFmts)) {
          if (f?.eps) {
            for (const epLangs of Object.values(f.eps)) {
              for (const l of epLangs) allLangs.add(l);
            }
          }
          if (f?.cut) {
            for (const [lang, cutoff] of Object.entries(f.cut)) {
              if (Number(cutoff) >= 1) allLangs.add(lang);
            }
          }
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

      if (rawEps) {
        const mergedEps = mergeRawEpisodes(existing.eps, rawEps);
        if (mergedEps && Object.keys(mergedEps).length > 0) {
          existing.eps = mergedEps;
        }
      }

      if (rawFmts) {
        existing.fmts = rawFmts;
      }
    }
  };

  mergeStreamSource(mfEntries, false);
  mergeStreamSource(aioEntries, true);

  for (const [imdbId, record] of unifiedByImdb.entries()) {
    if (record.eps) episodesMapCount++;
    if (record.fmts) multiFormatCount++;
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
    schemaVersion: 3,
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
      aiostreamsWithSeasons: episodesMapCount,
      aiostreamsMultiFormat: multiFormatCount,
    },
    originalLanguages: sortedOrigCounts,
    mediafusionLanguages: mfLangCounts,
  };

  await writeJsonPretty(path.join(ROOT_DIR, "data", "manifest.json"), manifest);
  console.log(
    `[BUILD] imdbEntries=${unifiedByImdb.size} imdbShards=${shards.size} mfEntries=${mfEntries.length} aioEntries=${aioEntries.length} withEpisodes=${episodesMapCount} multiFormat=${multiFormatCount} langs=${Object.keys(mfLangCounts).length}`
  );
}

main().catch((err) => {
  console.error("build-index failed:", err);
  process.exit(1);
});
