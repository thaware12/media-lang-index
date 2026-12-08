import fs from "node:fs/promises";
import { existsSync } from "node:fs";
import path from "node:path";
import zlib from "node:zlib";
import readline from "node:readline";
import { Readable } from "node:stream";
import {
  ROOT_DIR,
  loadConfig,
  readJson,
  writeJsonCompact,
  writeJsonPretty,
  fetchWithRetry,
  normalizeImdbId,
  normalizeLangCode,
  parseImdbNumeric,
  shardKeyForNumeric,
  formatUtcDate,
  sleep,
  ShardStore,
  parseCliArgs,
} from "./lib.mjs";

const LANG_TOKEN_TO_ISO = {
  en: "en", eng: "en", english: "en",
  hi: "hi", hin: "hi", hindi: "hi",
  ta: "ta", tam: "ta", tamil: "ta",
  te: "te", tel: "te", telugu: "te",
  ml: "ml", mal: "ml", malayalam: "ml",
  kn: "kn", kan: "kn", kannada: "kn",
  mr: "mr", mar: "mr", marathi: "mr",
  bn: "bn", ben: "bn", bengali: "bn", bangla: "bn",
  pa: "pa", pun: "pa", pan: "pa", punjabi: "pa",
  gu: "gu", guj: "gu", gujarati: "gu",
  ur: "ur", urd: "ur", urdu: "ur",
  or: "or", ori: "or", odia: "or", oriya: "or",
  as: "as", asm: "as", assamese: "as",
  bho: "bh", bhojpuri: "bh",
  ja: "ja", jpn: "ja", jap: "ja", japanese: "ja",
  ko: "ko", kor: "ko", korean: "ko",
  zh: "zh", chi: "zh", zho: "zh", chinese: "zh", mandarin: "zh", cantonese: "zh",
  es: "es", spa: "es", spanish: "es", latino: "es", castilian: "es",
  fr: "fr", fre: "fr", fra: "fr", french: "fr",
  de: "de", ger: "de", deu: "de", german: "de",
  it: "it", ita: "it", italian: "it",
  pt: "pt", por: "pt", portuguese: "pt",
  ru: "ru", rus: "ru", russian: "ru",
  pl: "pl", pol: "pl", polish: "pl",
  tr: "tr", tur: "tr", turkish: "tr",
  ar: "ar", ara: "ar", arabic: "ar",
  th: "th", tha: "th", thai: "th",
  vi: "vi", vie: "vi", vietnamese: "vi",
  id: "id", ind: "id", indonesian: "id",
  ms: "ms", may: "ms", msa: "ms", malay: "ms",
  tl: "tl", tgl: "tl", tagalog: "tl", filipino: "tl",
  nl: "nl", dut: "nl", nld: "nl", dutch: "nl",
  sv: "sv", swe: "sv", swedish: "sv",
  no: "no", nor: "no", norwegian: "no",
  da: "da", dan: "da", danish: "da",
  fi: "fi", fin: "fi", finnish: "fi",
  cs: "cs", cze: "cs", ces: "cs", czech: "cs",
  sk: "sk", slo: "sk", slk: "sk", slovak: "sk",
  hu: "hu", hun: "hu", hungarian: "hu",
  ro: "ro", rum: "ro", ron: "ro", romanian: "ro",
  el: "el", gre: "el", ell: "el", greek: "el",
  he: "he", heb: "he", hebrew: "he",
  uk: "uk", ukr: "uk", ukrainian: "uk",
  fa: "fa", per: "fa", fas: "fa", persian: "fa", farsi: "fa",
  sr: "sr", srp: "sr", serbian: "sr",
  hr: "hr", hrv: "hr", croatian: "hr",
  bg: "bg", bul: "bg", bulgarian: "bg",
  ca: "ca", cat: "ca", catalan: "ca",
};

function getManifestBaseUrl(cfg) {
  const envUrl = (process.env.MEDIAFUSION_MANIFEST_URL || "").trim();
  const configured = Array.isArray(cfg.mediafusion?.manifestUrls)
    ? cfg.mediafusion.manifestUrls
    : [];
  const raw = envUrl || configured.find(Boolean) || "";
  if (!raw) throw new Error("MEDIAFUSION_MANIFEST_URL is not configured");
  return raw.replace(/\/manifest\.json(\?.*)?$/i, "").replace(/\/+$/, "");
}

function mapTokenToIso(rawToken) {
  const clean = String(rawToken || "")
    .toLowerCase()
    .replace(/[^a-z]/g, "");
  if (!clean) return null;
  if (LANG_TOKEN_TO_ISO[clean]) return LANG_TOKEN_TO_ISO[clean];
  if (clean.length === 2) return normalizeLangCode(clean);
  return null;
}

// Parses MediaFusion's structured audio line (🌐 English | Hindi | Tamil ...)
// across all playable streams; falls back to strict audio-only filename tags
// only when a stream lacks the 🌐 line so subtitle tags never pollute results.
function extractLanguagesFromStreams(streams) {
  const found = new Set();
  if (!Array.isArray(streams)) return [];

  for (const s of streams) {
    if (!s || typeof s !== "object") continue;
    // Skip placeholder/error cards that aren't real streams
    if (!s.infoHash && !s.url && !s.externalUrl) continue;

    const text = [s.description, s.title, s.name].filter(Boolean).join("\n");
    const globeMatches = [...text.matchAll(/🌐\s*([^\n\r]+)/gu)];

    if (globeMatches.length > 0) {
      for (const m of globeMatches) {
        const parts = m[1].split(/[|,/+•&()[\]]+/);
        for (const p of parts) {
          const code = mapTokenToIso(p);
          if (code) found.add(code);
        }
      }
      continue;
    }

    // Strict fallback only when 🌐 line is absent: look for explicit audio brackets
    const fname = [s.behaviorHints?.filename, text].filter(Boolean).join(" ");
    const cleaned = fname.replace(
      /\b(?:e?subs?|msubs?|subtitles?|napisy)\b[^\]\)\n]*/gi,
      ""
    );
    const audioBlockRe =
      /(?:\[|\(|\{)([^\]\)\}]{2,80})(?:\]|\)|\})/g;
    for (const m of cleaned.matchAll(audioBlockRe)) {
      const chunk = m[1];
      if (!/(?:dual|multi|audio|dub|5\.1|7\.1|2\.0|ddp?|aac|ac3|atmos|lektor|\+)/i.test(chunk)) {
        continue;
      }
      for (const tok of chunk.split(/[\s|,/+&._-]+/)) {
        const code = mapTokenToIso(tok);
        if (code) found.add(code);
      }
    }
  }

  return [...found].sort();
}

async function loadTmdbPopularityMap(type) {
  const map = new Map();
  const now = new Date();
  let stream = null;

  for (let offset = 0; offset <= 2; offset++) {
    const d = new Date(now.getTime() - offset * 86400 * 1000);
    const stamp = formatUtcDate(d, "TMDB_EXPORT");
    const prefix = type === "tv" ? "tv_series_ids" : "movie_ids";
    const url = `https://files.tmdb.org/p/exports/${prefix}_${stamp}.json.gz`;
    try {
      const res = await fetchWithRetry(url, {}, { timeoutMs: 25000, retries: 2 });
      if (res.ok && res.body) {
        stream = Readable.fromWeb(res.body).pipe(zlib.createGunzip());
        break;
      }
    } catch {
      // Try earlier date
    }
  }
  if (!stream) return map;

  const rl = readline.createInterface({ input: stream, crlfDelay: Infinity });
  for await (const line of rl) {
    if (!line) continue;
    try {
      const row = JSON.parse(line);
      if (row?.id != null) map.set(Number(row.id), Number(row.popularity || 0));
    } catch {
      // Skip malformed line
    }
  }
  return map;
}

class CheckedStateStore {
  constructor(dirPath, shardSize) {
    this.dirPath = dirPath;
    this.shardSize = shardSize;
    this.shards = new Map();
    this.dirty = new Set();
  }

  async loadAll() {
    const map = new Map();
    if (!existsSync(this.dirPath)) return map;
    const files = (await fs.readdir(this.dirPath))
      .filter((f) => f.endsWith(".json"))
      .sort();
    for (const file of files) {
      const sk = file.replace(/\.json$/, "");
      const obj = (await readJson(path.join(this.dirPath, file), {})) || {};
      this.shards.set(sk, obj);
      for (const [imdbId, day] of Object.entries(obj)) {
        map.set(imdbId, Number(day || 0));
      }
    }
    return map;
  }

  setDay(imdbId, epochDay) {
    const num = parseImdbNumeric(imdbId);
    if (num == null) return;
    const sk = shardKeyForNumeric(num, this.shardSize);
    let bucket = this.shards.get(sk);
    if (!bucket) {
      bucket = {};
      this.shards.set(sk, bucket);
    }
    if (bucket[imdbId] !== epochDay) {
      bucket[imdbId] = epochDay;
      this.dirty.add(sk);
    }
  }

  async flush() {
    if (this.dirty.size === 0) return 0;
    await fs.mkdir(this.dirPath, { recursive: true });
    let written = 0;
    for (const sk of this.dirty) {
      await writeJsonCompact(
        path.join(this.dirPath, `${sk}.json`),
        this.shards.get(sk) || {}
      );
      written++;
    }
    this.dirty.clear();
    return written;
  }
}

async function loadAllUnifiedImdbEntries() {
  const dir = path.join(ROOT_DIR, "data", "imdb");
  const list = [];
  if (!existsSync(dir)) return list;
  const files = (await fs.readdir(dir))
    .filter((f) => f.endsWith(".json"))
    .sort();
  for (const file of files) {
    const obj = await readJson(path.join(dir, file), {});
    if (!obj) continue;
    for (const [imdbId, rec] of Object.entries(obj)) {
      const num = parseImdbNumeric(imdbId);
      if (num == null) continue;
      list.push({
        imdbId,
        imdbNum: num,
        type: rec?.type === "tv" ? "tv" : "movie",
        tmdb: rec?.tmdb ? Number(rec.tmdb) : null,
        mfCount: Array.isArray(rec?.mf) ? rec.mf.length : 0,
      });
    }
  }
  return list;
}

async function fetchStreamLanguages(baseUrl, item, timeoutMs) {
  const pathPart =
    item.type === "tv"
      ? `stream/series/${encodeURIComponent(item.imdbId)}:1:1.json`
      : `stream/movie/${encodeURIComponent(item.imdbId)}.json`;
  const url = `${baseUrl}/${pathPart}`;

  try {
    const res = await fetch(url, {
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(timeoutMs),
    });

    if (res.status === 404) {
      return { ok: true, status: 404, langs: [] };
    }
    if (res.status === 429 || res.status >= 500) {
      return { ok: false, status: res.status, rateLimit: res.status === 429, langs: [] };
    }
    if (!res.ok) {
      return { ok: false, status: res.status, rateLimit: false, langs: [] };
    }

    const json = await res.json();
    const langs = extractLanguagesFromStreams(json?.streams);
    return { ok: true, status: 200, langs };
  } catch {
    return { ok: false, status: 0, rateLimit: false, langs: [] };
  }
}

async function main() {
  const args = parseCliArgs(process.argv);
  const mode = String(args.mode || "update").toLowerCase();
  const cfg = await loadConfig();
  const baseUrl = getManifestBaseUrl(cfg);

  const imdbShardSize = Number(cfg.sharding?.imdbShardSize || 100000);
  const batchLimit = Math.max(
    1,
    Number(args.batch || (mode === "seed" ? 15000 : 6000))
  );
  const maxMinutes = Math.max(
    5,
    Number(args["max-minutes"] || args.maxMinutes || 150)
  );
  const concurrency = Math.max(
    1,
    Math.min(6, Number(args.concurrency || 2))
  );
  const delayMs = Math.max(150, Number(args.delay || 650));
  const timeoutMs = Math.max(3000, Number(args.timeout || 10000));
  const hotRefreshDays = Math.max(1, Number(args["hot-days"] || 5));
  const hotTopCount = Math.max(1000, Number(args["hot-top"] || 20000));
  const maxConsecutiveErrors = Math.max(5, Number(args["max-errors"] || 15));

  const todayEpochDay = Math.floor(Date.now() / 86400000);
  const deadlineMs = Date.now() + maxMinutes * 60 * 1000;

  const checkedStore = new CheckedStateStore(
    path.join(ROOT_DIR, "state", "mf_stream_checked"),
    imdbShardSize
  );
  const [allItems, checkedMap, moviePop, tvPop] = await Promise.all([
    loadAllUnifiedImdbEntries(),
    checkedStore.loadAll(),
    loadTmdbPopularityMap("movie"),
    loadTmdbPopularityMap("tv"),
  ]);

  for (const item of allItems) {
    const popMap = item.type === "tv" ? tvPop : moviePop;
    item.pop = item.tmdb && popMap.has(item.tmdb) ? popMap.get(item.tmdb) : 0;
    item.lastDay = checkedMap.get(item.imdbId) || 0;
  }

  // Sort globally by popularity descending (popular & recent titles first)
  allItems.sort(
    (a, b) =>
      b.pop - a.pop || b.mfCount - a.mfCount || b.imdbNum - a.imdbNum
  );

  let queue = [];
  let initialUnchecked = 0;

  if (mode === "seed") {
    queue = allItems.filter((it) => it.lastDay === 0);
    initialUnchecked = queue.length;
  } else {
    // Daily update mode:
    // Tier 1: Any brand-new unchecked titles (100% immediate)
    // Tier 2: Hot/popular titles or newest releases not checked in `hotRefreshDays` (catches EN -> EN+HI dubs)
    // Tier 3: Rolling full-catalog sweep ordered by oldest `lastDay` first (catches old titles getting new packs)
    const tier1 = [];
    const tier2 = [];
    const tier3 = [];

    for (let idx = 0; idx < allItems.length; idx++) {
      const it = allItems[idx];
      if (it.lastDay === 0) {
        tier1.push(it);
      } else {
        const ageDays = todayEpochDay - it.lastDay;
        const isHot = idx < hotTopCount || it.imdbNum >= 20000000;
        if (isHot && ageDays >= hotRefreshDays) {
          tier2.push(it);
        } else if (ageDays >= 1) {
          tier3.push(it);
        }
      }
    }

    tier2.sort((a, b) => a.lastDay - b.lastDay || b.pop - a.pop);
    tier3.sort((a, b) => a.lastDay - b.lastDay || b.pop - a.pop);

    initialUnchecked = tier1.length;
    queue = [...tier1, ...tier2, ...tier3];
  }

  const targetSlice = queue.slice(0, batchLimit);
  console.log(
    `[MF-STREAMS] mode=${mode} totalImdb=${allItems.length} unchecked=${initialUnchecked} queued=${targetSlice.length} concurrency=${concurrency} delayMs=${delayMs} maxMin=${maxMinutes}`
  );

  if (targetSlice.length === 0) {
    const summaryPath = path.join(ROOT_DIR, "state", "mf_stream_summary.json");
    await writeJsonPretty(summaryPath, {
      mode,
      totalImdb: allItems.length,
      checkedCount: checkedMap.size,
      remainingUnchecked: initialUnchecked,
      lastRunAt: new Date().toISOString(),
      lastRunProcessed: 0,
      lastRunNewLangLinks: 0,
      stoppedByTimeBudget: false,
      rateLimited: false,
    });
    return;
  }

  let cursorIdx = 0;
  let consecutiveErrors = 0;
  let rateLimited = false;
  let stoppedByTimeBudget = false;
  let failedCount = 0;
  let okCount = 0;
  const fetchedResults = [];

  async function worker() {
    while (true) {
      if (rateLimited || stoppedByTimeBudget) return;
      if (Date.now() >= deadlineMs) {
        stoppedByTimeBudget = true;
        return;
      }

      const myIdx = cursorIdx++;
      if (myIdx >= targetSlice.length) return;
      const item = targetSlice[myIdx];

      const res = await fetchStreamLanguages(baseUrl, item, timeoutMs);

      if (res.ok) {
        consecutiveErrors = 0;
        okCount++;
        fetchedResults.push({ item, langs: res.langs });
      } else {
        failedCount++;
        consecutiveErrors++;
        if (res.rateLimit) {
          await sleep(Math.min(30000, 4000 * consecutiveErrors));
        }
        if (consecutiveErrors >= maxConsecutiveErrors) {
          rateLimited = true;
          console.warn(
            `[MF-STREAMS] Circuit breaker tripped after ${consecutiveErrors} consecutive errors (last HTTP ${res.status}). Flushing progress safely.`
          );
          return;
        }
      }

      if (delayMs > 0 && !rateLimited && !stoppedByTimeBudget) {
        await sleep(delayMs);
      }
    }
  }

  await Promise.all(Array.from({ length: concurrency }, () => worker()));

  // Apply results sequentially (race-free shard writes)
  const mfStore = new ShardStore(
    path.join(ROOT_DIR, "data", "mediafusion", "raw"),
    imdbShardSize
  );

  let newLangLinks = 0;
  let titlesWithStreams = 0;
  let newlyCheckedCount = 0;

  for (const { item, langs } of fetchedResults) {
    if (item.lastDay === 0) newlyCheckedCount++;
    checkedStore.setDay(item.imdbId, todayEpochDay);

    if (langs.length === 0) continue;
    titlesWithStreams++;

    const existing = await mfStore.getByImdbId(item.imdbId);
    const merged = new Set(existing?.langs || []);
    let addedHere = 0;
    for (const lang of langs) {
      if (!merged.has(lang)) {
        merged.add(lang);
        addedHere++;
      }
    }

    if (addedHere > 0 || !existing) {
      newLangLinks += addedHere;
      await mfStore.setByImdbId(item.imdbId, {
        type: existing?.type || item.type,
        langs: [...merged].sort(),
      });
    }
  }

  const mfShardsWritten = await mfStore.flush();
  const stateShardsWritten = await checkedStore.flush();
  const remainingUnchecked = Math.max(0, initialUnchecked - newlyCheckedCount);

  const summary = {
    mode,
    totalImdb: allItems.length,
    checkedCount: checkedMap.size + newlyCheckedCount,
    remainingUnchecked,
    lastRunAt: new Date().toISOString(),
    lastRunProcessed: okCount,
    lastRunFailed: failedCount,
    lastRunTitlesWithLangs: titlesWithStreams,
    lastRunNewLangLinks: newLangLinks,
    mfShardsWritten,
    stateShardsWritten,
    stoppedByTimeBudget,
    rateLimited,
  };

  await writeJsonPretty(
    path.join(ROOT_DIR, "state", "mf_stream_summary.json"),
    summary
  );
  console.log("[MF-STREAMS] Done:", JSON.stringify(summary));
}

main().catch((err) => {
  console.error("sync-mediafusion-streams failed:", err);
  process.exit(1);
});
