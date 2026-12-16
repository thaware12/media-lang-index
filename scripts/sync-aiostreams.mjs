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
  parseImdbNumeric,
  normalizeImdbId,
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
  pa: "pa", pan: "pa", pun: "pa", punjabi: "pa",
  gu: "gu", guj: "gu", gujarati: "gu",
  ur: "ur", urd: "ur", urdu: "ur",
  or: "or", ori: "or", odia: "or", oriya: "or",
  as: "as", asm: "as", assamese: "as",
  bh: "bh", bho: "bh", bhojpuri: "bh",
  ja: "ja", jpn: "ja", japanese: "ja",
  ko: "ko", kor: "ko", korean: "ko",
  zh: "zh", zho: "zh", chi: "zh", chinese: "zh", mandarin: "zh", cantonese: "zh",
  es: "es", spa: "es", spanish: "es", latino: "es", castilian: "es",
  fr: "fr", fre: "fr", fra: "fr", french: "fr",
  de: "de", ger: "de", deu: "de", german: "de",
  it: "it", ita: "it", italian: "it",
  pt: "pt", por: "pt", portuguese: "pt", brazilian: "pt",
  ru: "ru", rus: "ru", russian: "ru",
  pl: "pl", pol: "pl", polish: "pl",
  tr: "tr", tur: "tr", turkish: "tr",
  ar: "ar", ara: "ar", arabic: "ar",
  th: "th", tha: "th", thai: "th",
  vi: "vi", vie: "vi", vietnamese: "vi",
  id: "id", ind: "id", indonesian: "id",
  ms: "ms", msa: "ms", may: "ms", malay: "ms",
  tl: "tl", tgl: "tl", tagalog: "tl", filipino: "tl",
  nl: "nl", nld: "nl", dut: "nl", dutch: "nl",
  sv: "sv", swe: "sv", swedish: "sv",
  no: "no", nor: "no", norwegian: "no",
  da: "da", dan: "da", danish: "da",
  fi: "fi", fin: "fi", finnish: "fi",
  cs: "cs", ces: "cs", cze: "cs", czech: "cs",
  sk: "sk", slk: "sk", slo: "sk", slovak: "sk",
  hu: "hu", hun: "hu", hungarian: "hu",
  ro: "ro", ron: "ro", rum: "ro", romanian: "ro",
  el: "el", ell: "el", gre: "el", greek: "el",
  he: "he", heb: "he", hebrew: "he",
  uk: "uk", ukr: "uk", ukrainian: "uk",
  fa: "fa", fas: "fa", per: "fa", persian: "fa", farsi: "fa",
  sr: "sr", srp: "sr", serbian: "sr",
  hr: "hr", hrv: "hr", croatian: "hr",
  bg: "bg", bul: "bg", bulgarian: "bg",
  ca: "ca", cat: "ca", catalan: "ca",
  sl: "sl", slv: "sl", slovenian: "sl",
  et: "et", est: "et", estonian: "et",
  lv: "lv", lav: "lv", latvian: "lv",
  lt: "lt", lit: "lt", lithuanian: "lt",
  is: "is", isl: "is", icelandic: "is",
  af: "af", afr: "af", afrikaans: "af",
  sw: "sw", swa: "sw", swahili: "sw",
  ne: "ne", nep: "ne", nepali: "ne",
  si: "si", sin: "si", sinhala: "si",
};

const IGNORED_TOKENS = new Set([
  "multi",
  "dual",
  "dualaudio",
  "dub",
  "dubbed",
  "sub",
  "subs",
  "subbed",
  "unknown",
  "und",
  "xx",
  "zxx",
  "none",
  "na",
  "other",
]);

const VALID_ISO_CODES = new Set(Object.values(LANG_TOKEN_TO_ISO));

async function loadDotEnv() {
  const envPath = path.join(ROOT_DIR, ".env");
  if (!existsSync(envPath)) return;
  try {
    const text = await fs.readFile(envPath, "utf8");
    for (const line of text.split(/\r?\n/)) {
      const trimmed = line.trim();
      if (!trimmed || trimmed.startsWith("#")) continue;
      const eqIdx = trimmed.indexOf("=");
      if (eqIdx <= 0) continue;
      const key = trimmed.slice(0, eqIdx).trim();
      let val = trimmed.slice(eqIdx + 1).trim();
      if (
        (val.startsWith('"') && val.endsWith('"')) ||
        (val.startsWith("'") && val.endsWith("'"))
      ) {
        val = val.slice(1, -1);
      }
      if (!process.env[key]) process.env[key] = val;
    }
  } catch {
    // Ignore .env parse issues
  }
}

function getAioBaseUrl(cfg) {
  const envUrl = (process.env.AIOSTREAMS_MANIFEST_URL || "").trim();
  const configured = Array.isArray(cfg.aiostreams?.manifestUrls)
    ? cfg.aiostreams.manifestUrls
    : [];
  const raw = envUrl || configured.find(Boolean) || "";
  if (!raw) {
    throw new Error(
      "AIOSTREAMS_MANIFEST_URL is not set (add it as a GitHub Secret or in .env)"
    );
  }
  return raw.replace(/\/manifest\.json(\?.*)?$/i, "").replace(/\/+$/, "");
}

function safeOrigin(urlStr) {
  try {
    return new URL(urlStr).origin;
  } catch {
    return "unknown-host";
  }
}

function mapAioToken(rawToken, allowTwoLetter = true) {
  let clean = String(rawToken || "")
    .trim()
    .toLowerCase();
  if (!clean) return null;

  // Handle locale codes like "pt-br", "es-419", "zh-cn", "en-us"
  const localeMatch = clean.match(/^([a-z]{2,3})[-_]([a-z0-9]{2,4})$/i);
  if (localeMatch) {
    clean = localeMatch[1].toLowerCase();
  }

  // Handle multi-word AIOStreams language names like "Latin American Spanish"
  clean = clean.replace(/^[^a-z]+|[^a-z]+$/g, "");
  if (!clean || IGNORED_TOKENS.has(clean)) return null;

  if (clean.includes(" ")) {
    for (const part of clean.split(/\s+/)) {
      if (IGNORED_TOKENS.has(part)) continue;
      if (part.length >= 3 && LANG_TOKEN_TO_ISO[part]) {
        return LANG_TOKEN_TO_ISO[part];
      }
    }
    return null;
  }

  if (!allowTwoLetter && clean.length < 3) return null;
  if (!/^[a-z]{2,}$/.test(clean)) return null;
  const iso = LANG_TOKEN_TO_ISO[clean] || null;
  return iso && VALID_ISO_CODES.has(iso) ? iso : null;
}

function extractLanguagesFromAioStreams(streams) {
  const found = new Set();
  if (!Array.isArray(streams)) return [];

  for (const s of streams) {
    if (!s || typeof s !== "object") continue;
    if (!s.infoHash && !s.url && !s.externalUrl && !s.ytId) continue;

    const text = [s.description, s.title, s.name].filter(Boolean).join("\n");
    let matchedStructured = false;

    // 1. Dedicated Custom Formatter markers (AIO_LANGS:... and AIO_NAMES:...)
    for (const m of text.matchAll(/AIO_LANGS:([^\n\r]+)/g)) {
      matchedStructured = true;
      for (const tok of m[1].split(/[|,/+•]+/)) {
        const iso = mapAioToken(tok, true);
        if (iso) found.add(iso);
      }
    }
    for (const m of text.matchAll(/AIO_NAMES:([^\n\r]+)/g)) {
      matchedStructured = true;
      for (const tok of m[1].split(/[|,/+•]+/)) {
        const iso = mapAioToken(tok, false);
        if (iso) found.add(iso);
      }
    }
    if (matchedStructured) continue;

    // 2. Built-in AIOStreams formatters (🌎 or 🌐), stopping before 📝 subtitles
    const globeMatches = [...text.matchAll(/(?:🌐|🌎)\s*([^\n\r📝]+)/gu)];
    if (globeMatches.length > 0) {
      for (const m of globeMatches) {
        for (const tok of m[1].split(/[|,/+•&()[\]]+/)) {
          const iso = mapAioToken(tok, true);
          if (iso) found.add(iso);
        }
      }
      continue;
    }

    // 3. Strict filename fallback only when no AIOStreams language line exists
    const fname = [s.behaviorHints?.filename, text].filter(Boolean).join(" ");
    const cleaned = fname.replace(
      /\b(?:e?subs?|msubs?|subtitles?|napisy)\b[^\]\)\n]*/gi,
      ""
    );
    const audioBlockRe = /(?:\[|\(|\{)([^\]\)\}]{3,80})(?:\]|\)|\})/g;
    for (const m of cleaned.matchAll(audioBlockRe)) {
      const chunk = m[1];
      if (
        !/(?:dual|multi|audio|dub|5\.1|7\.1|2\.0|ddp?|aac|ac3|atmos|lektor|\+)/i.test(
          chunk
        )
      ) {
        continue;
      }
      for (const tok of chunk.split(/[\s|,/+&._-]+/)) {
        const iso = mapAioToken(tok, false);
        if (iso) found.add(iso);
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

async function fetchSingleStream(baseUrl, mediaType, streamId, timeoutMs) {
  const stremioType = mediaType === "tv" ? "series" : "movie";
  const url = `${baseUrl}/stream/${stremioType}/${encodeURIComponent(
    streamId
  )}.json`;

  try {
    const res = await fetch(url, {
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(timeoutMs),
    });

    if (res.status === 404) {
      return { ok: true, status: 404, langs: [] };
    }
    if (res.status === 429 || res.status === 403 || res.status >= 500) {
      return {
        ok: false,
        status: res.status,
        rateLimit: res.status === 429 || res.status === 403,
        langs: [],
      };
    }
    if (!res.ok) {
      return { ok: false, status: res.status, rateLimit: false, langs: [] };
    }

    const json = await res.json();
    const langs = extractLanguagesFromAioStreams(json?.streams);
    return { ok: true, status: 200, langs };
  } catch {
    return { ok: false, status: 0, rateLimit: false, langs: [] };
  }
}

function parseEpisodeSpecs(args, cfg) {
  if (args.episodes) {
    return String(args.episodes)
      .split(",")
      .map((s) => s.trim())
      .filter((s) => /^\d+:\d+$/.test(s));
  }
  if (args.season != null && args["ep-from"] != null && args["ep-to"] != null) {
    const s = Number(args.season);
    const from = Math.max(1, Number(args["ep-from"]));
    const to = Math.max(from, Number(args["ep-to"]));
    const out = [];
    for (let e = from; e <= to; e++) out.push(`${s}:${e}`);
    return out;
  }
  const configured =
    args["series-probes"] ||
    (Array.isArray(cfg.aiostreams?.seriesProbes)
      ? cfg.aiostreams.seriesProbes.join(",")
      : "1:1");
  const list = String(configured)
    .split(",")
    .map((s) => s.trim())
    .filter((s) => /^\d+:\d+$/.test(s));
  return list.length > 0 ? list : ["1:1"];
}

async function runSingleTitleMode(
  baseUrl,
  args,
  cfg,
  aioStore,
  checkedStore,
  todayEpochDay
) {
  const imdbId = normalizeImdbId(args.imdb);
  if (!imdbId) throw new Error(`Invalid --imdb value: ${args.imdb}`);

  const type =
    String(args.type || "tv").toLowerCase() === "movie" ? "movie" : "tv";
  const timeoutMs = Math.max(
    5000,
    Number(args.timeout || cfg.aiostreams?.requestTimeoutMs || 20000)
  );
  const delayMs = Math.max(
    500,
    Number(args.delay || cfg.aiostreams?.requestDelayMs || 2500)
  );

  const existing = await aioStore.getByImdbId(imdbId);
  const mergedLangs = new Set(existing?.langs || []);
  const epsMap = { ...(existing?.eps || {}) };

  if (type === "movie") {
    const res = await fetchSingleStream(baseUrl, "movie", imdbId, timeoutMs);
    if (!res.ok) throw new Error(`HTTP ${res.status} fetching ${imdbId}`);
    for (const l of res.langs) mergedLangs.add(l);
    console.log(`[AIO] movie ${imdbId} -> [${res.langs.join(", ")}]`);
  } else {
    const probes = parseEpisodeSpecs(args, cfg);
    console.log(
      `[AIO] series ${imdbId} probing ${probes.length} episode(s): ${probes.join(", ")}`
    );
    for (let i = 0; i < probes.length; i++) {
      const epKey = probes[i];
      if (i > 0) await sleep(delayMs);
      const res = await fetchSingleStream(
        baseUrl,
        "tv",
        `${imdbId}:${epKey}`,
        timeoutMs
      );
      if (!res.ok) {
        console.warn(`[AIO] ${imdbId}:${epKey} failed HTTP ${res.status}`);
        continue;
      }
      if (res.langs.length > 0) {
        epsMap[epKey] = res.langs;
        for (const l of res.langs) mergedLangs.add(l);
      }
      console.log(`[AIO] ${imdbId}:${epKey} -> [${res.langs.join(", ")}]`);
    }
  }

  checkedStore.setDay(imdbId, todayEpochDay);
  const record = {
    type,
    langs: [...mergedLangs].sort(),
  };
  if (Object.keys(epsMap).length > 0) {
    record.eps = epsMap;
  }

  await aioStore.setByImdbId(imdbId, record);
  await aioStore.flush();
  await checkedStore.flush();
  console.log(`[AIO] Saved ${imdbId}:`, JSON.stringify(record));
}

async function main() {
  await loadDotEnv();
  const args = parseCliArgs(process.argv);
  const cfg = await loadConfig();
  const baseUrl = getAioBaseUrl(cfg);
  const aioCfg = cfg.aiostreams || {};

  const imdbShardSize = Number(cfg.sharding?.imdbShardSize || 100000);
  const todayEpochDay = Math.floor(Date.now() / 86400000);

  const aioStore = new ShardStore(
    path.join(ROOT_DIR, "data", "aiostreams", "raw"),
    imdbShardSize
  );
  const checkedStore = new CheckedStateStore(
    path.join(ROOT_DIR, "state", "aio_stream_checked"),
    imdbShardSize
  );

  // Targeted single-title / per-episode mode:
  // e.g. node scripts/sync-aiostreams.mjs --imdb=tt0903747 --type=tv --episodes=1:1,1:2
  if (args.imdb) {
    await checkedStore.loadAll();
    await runSingleTitleMode(
      baseUrl,
      args,
      cfg,
      aioStore,
      checkedStore,
      todayEpochDay
    );
    return;
  }

  const mode = String(args.mode || "update").toLowerCase();
  const batchLimit = Math.max(
    1,
    Number(
      args.batch ||
        (mode === "seed"
          ? aioCfg.seedBatchSize || 2000
          : aioCfg.updateBatchSize || 800)
    )
  );
  const maxMinutes = Math.max(
    5,
    Number(args["max-minutes"] || args.maxMinutes || aioCfg.maxMinutes || 120)
  );
  const concurrency = Math.max(
    1,
    Math.min(3, Number(args.concurrency || aioCfg.concurrency || 1))
  );
  const delayMs = Math.max(
    500,
    Number(args.delay || aioCfg.requestDelayMs || 2500)
  );
  const timeoutMs = Math.max(
    5000,
    Number(args.timeout || aioCfg.requestTimeoutMs || 20000)
  );
  const hotRefreshDays = Math.max(
    1,
    Number(args["hot-days"] || aioCfg.hotRefreshDays || 14)
  );
  const topCap = Number(args.top ?? aioCfg.maxTopTitles ?? 50000);
  const minPop = Number(args["min-pop"] ?? aioCfg.minPopularity ?? 0);
  const onlyMissing = Boolean(args["only-missing"] || aioCfg.onlyMissing);
  const saveEpisodes = Boolean(args["save-episodes"] || aioCfg.saveEpisodes);
  const seriesProbes = parseEpisodeSpecs(args, cfg);
  const maxConsecutiveErrors = Math.max(3, Number(args["max-errors"] || 10));
  const flushEvery = Math.max(25, Number(args["flush-every"] || 100));

  const deadlineMs = Date.now() + maxMinutes * 60 * 1000;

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

  allItems.sort(
    (a, b) => b.pop - a.pop || b.imdbNum - a.imdbNum || b.mfCount - a.mfCount
  );

  // Restrict to high-yield popular + recent catalog when topCap > 0
  const scoped = allItems.filter((it, idx) => {
    if (onlyMissing && it.mfCount > 0) return false;
    if (minPop > 0 && it.pop < minPop && it.imdbNum < 20000000) return false;
    if (topCap > 0 && idx >= topCap && it.imdbNum < 20000000) return false;
    return true;
  });

  let queue = [];
  let initialUnchecked = 0;

  if (mode === "seed") {
    queue = scoped.filter((it) => it.lastDay === 0);
    initialUnchecked = queue.length;
  } else {
    const unchecked = [];
    const stale = [];
    for (const it of scoped) {
      if (it.lastDay === 0) {
        unchecked.push(it);
      } else if (todayEpochDay - it.lastDay >= hotRefreshDays) {
        stale.push(it);
      }
    }
    stale.sort((a, b) => a.lastDay - b.lastDay || b.pop - a.pop);
    initialUnchecked = unchecked.length;
    queue = [...unchecked, ...stale];
  }

  const targetSlice = queue.slice(0, batchLimit);
  console.log(
    `[AIO] host=${safeOrigin(baseUrl)} mode=${mode} scoped=${scoped.length} unchecked=${initialUnchecked} queued=${targetSlice.length} probes=${seriesProbes.join(",")} concurrency=${concurrency} delayMs=${delayMs}`
  );

  if (targetSlice.length === 0) {
    await writeJsonPretty(
      path.join(ROOT_DIR, "state", "aio_stream_summary.json"),
      {
        mode,
        host: safeOrigin(baseUrl),
        scopedTitles: scoped.length,
        checkedCount: checkedMap.size,
        remainingUnchecked: initialUnchecked,
        lastRunAt: new Date().toISOString(),
        lastRunProcessed: 0,
        lastRunFailed: 0,
        lastRunTitlesWithLangs: 0,
        lastRunNewLangLinks: 0,
        aioShardsWritten: 0,
        stateShardsWritten: 0,
        stoppedByTimeBudget: false,
        stoppedBySignal: false,
        rateLimited: false,
      }
    );
    return;
  }

  let stopRequested = false;
  const handleSignal = () => {
    if (!stopRequested) {
      console.log(
        "\n[AIO] Interrupt received — finishing active request and flushing progress..."
      );
      stopRequested = true;
    }
  };
  process.on("SIGINT", handleSignal);
  process.on("SIGTERM", handleSignal);

  let cursorIdx = 0;
  let consecutiveErrors = 0;
  let rateLimited = false;
  let stoppedByTimeBudget = false;
  let okCount = 0;
  let failedCount = 0;
  let newLangLinks = 0;
  let titlesWithLangs = 0;
  let newlyCheckedCount = 0;
  let pendingFlush = 0;

  async function saveResult(item, langs, epsFound) {
    if (item.lastDay === 0) newlyCheckedCount++;
    checkedStore.setDay(item.imdbId, todayEpochDay);

    if (langs.length > 0) {
      titlesWithLangs++;
      const existing = await aioStore.getByImdbId(item.imdbId);
      const merged = new Set(existing?.langs || []);
      let addedHere = 0;
      for (const l of langs) {
        if (!merged.has(l)) {
          merged.add(l);
          addedHere++;
        }
      }

      const epsObj =
        saveEpisodes || Object.keys(existing?.eps || {}).length > 0
          ? { ...(existing?.eps || {}), ...epsFound }
          : null;

      if (
        addedHere > 0 ||
        !existing ||
        (epsObj && Object.keys(epsFound).length > 0)
      ) {
        newLangLinks += addedHere;
        const rec = {
          type: existing?.type || item.type,
          langs: [...merged].sort(),
        };
        if (epsObj && Object.keys(epsObj).length > 0) {
          rec.eps = epsObj;
        }
        await aioStore.setByImdbId(item.imdbId, rec);
      }
    }

    pendingFlush++;
    if (pendingFlush >= flushEvery) {
      pendingFlush = 0;
      await aioStore.flush();
      await checkedStore.flush();
      console.log(
        `[AIO] Checkpoint: processed=${okCount}/${targetSlice.length} withLangs=${titlesWithLangs} newLinks=${newLangLinks} failed=${failedCount}`
      );
    }
  }

  async function worker() {
    while (true) {
      if (stopRequested || rateLimited || stoppedByTimeBudget) return;
      if (Date.now() >= deadlineMs) {
        stoppedByTimeBudget = true;
        return;
      }

      const myIdx = cursorIdx++;
      if (myIdx >= targetSlice.length) return;
      const item = targetSlice[myIdx];

      const collected = new Set();
      const epsFound = {};
      let itemOk = true;
      let lastRes = null;

      if (item.type === "movie") {
        lastRes = await fetchSingleStream(
          baseUrl,
          "movie",
          item.imdbId,
          timeoutMs
        );
        if (lastRes.ok) {
          for (const l of lastRes.langs) collected.add(l);
        } else {
          itemOk = false;
        }
      } else {
        for (let p = 0; p < seriesProbes.length; p++) {
          if (p > 0) await sleep(delayMs);
          const epKey = seriesProbes[p];
          lastRes = await fetchSingleStream(
            baseUrl,
            "tv",
            `${item.imdbId}:${epKey}`,
            timeoutMs
          );
          if (!lastRes.ok) {
            itemOk = false;
            break;
          }
          if (lastRes.langs.length > 0) {
            epsFound[epKey] = lastRes.langs;
            for (const l of lastRes.langs) collected.add(l);
          }
        }
      }

      if (itemOk) {
        consecutiveErrors = 0;
        okCount++;
        await saveResult(item, [...collected].sort(), epsFound);
      } else {
        failedCount++;
        consecutiveErrors++;
        if (lastRes?.rateLimit) {
          await sleep(Math.min(45000, 5000 * consecutiveErrors));
        }
        if (consecutiveErrors >= maxConsecutiveErrors) {
          rateLimited = true;
          console.warn(
            `[AIO] Circuit breaker tripped after ${consecutiveErrors} consecutive errors (last HTTP ${lastRes?.status}). Flushing progress safely.`
          );
          return;
        }
      }

      if (delayMs > 0 && !stopRequested && !rateLimited && !stoppedByTimeBudget) {
        await sleep(delayMs);
      }
    }
  }

  await Promise.all(Array.from({ length: concurrency }, () => worker()));

  const aioShardsWritten = await aioStore.flush();
  const stateShardsWritten = await checkedStore.flush();

  const summary = {
    mode,
    host: safeOrigin(baseUrl),
    scopedTitles: scoped.length,
    checkedCount: checkedMap.size + newlyCheckedCount,
    remainingUnchecked: Math.max(0, initialUnchecked - newlyCheckedCount),
    lastRunAt: new Date().toISOString(),
    lastRunProcessed: okCount,
    lastRunFailed: failedCount,
    lastRunTitlesWithLangs: titlesWithLangs,
    lastRunNewLangLinks: newLangLinks,
    aioShardsWritten,
    stateShardsWritten,
    stoppedByTimeBudget,
    stoppedBySignal: stopRequested,
    rateLimited,
  };

  await writeJsonPretty(
    path.join(ROOT_DIR, "state", "aio_stream_summary.json"),
    summary
  );
  console.log("[AIO] Done:", JSON.stringify(summary));
}

main().catch((err) => {
  console.error("sync-aiostreams failed:", err);
  process.exit(1);
});
