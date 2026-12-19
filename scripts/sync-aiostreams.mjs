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

const SKIP_SERIES_GENRES = new Set([
  "talk-show",
  "talk",
  "news",
  "game-show",
  "reality-tv",
  "reality",
  "soap",
]);

const VALID_ISO_CODES = new Set(Object.values(LANG_TOKEN_TO_ISO));

function parseBool(val, fallback = false) {
  if (val === undefined || val === null || val === "") return fallback;
  if (typeof val === "boolean") return val;
  const s = String(val).trim().toLowerCase();
  if (s === "true" || s === "1" || s === "yes") return true;
  if (s === "false" || s === "0" || s === "no") return false;
  return fallback;
}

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

  const localeMatch = clean.match(/^([a-z]{2,3})[-_]([a-z0-9]{2,4})$/i);
  if (localeMatch) {
    clean = localeMatch[1].toLowerCase();
  }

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

function groupExplicitProbes(probes) {
  const bySeason = new Map();
  for (const epKey of probes) {
    const s = Number(String(epKey).split(":")[0]);
    if (!Number.isInteger(s) || s < 1) continue;
    let list = bySeason.get(s);
    if (!list) {
      list = [];
      bySeason.set(s, list);
    }
    if (!list.includes(epKey)) list.push(epKey);
  }
  return [...bySeason.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([season, eps]) => ({ season, eps }));
}

async function fetchSeriesMetaAndProbes(
  imdbId,
  seasonCap = 20,
  skipSerials = true
) {
  const url = `https://v3-cinemeta.strem.io/meta/series/${encodeURIComponent(
    imdbId
  )}.json`;
  const fallback = {
    skip: false,
    latestOnly: false,
    totalSeasons: 1,
    seasonGroups: [{ season: 1, eps: ["1:1"] }],
  };

  try {
    const res = await fetch(url, {
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(8000),
    });
    if (!res.ok) return fallback;

    const json = await res.json();
    const meta = json?.meta || {};
    const rawGenres = Array.isArray(meta.genres)
      ? meta.genres
      : Array.isArray(meta.genre)
      ? meta.genre
      : [];
    const genres = rawGenres.map((g) => String(g || "").trim().toLowerCase());
    const isAnimation = genres.includes("animation");

    if (skipSerials) {
      const blocked = genres.find((g) => SKIP_SERIES_GENRES.has(g));
      if (blocked) {
        return { skip: true, reason: blocked, seasonGroups: [] };
      }
    }

    const videos = Array.isArray(meta.videos) ? meta.videos : [];
    if (videos.length === 0) return fallback;

    const nowMs = Date.now();
    const seasonFirstEp = new Map();
    const seasonLastEp = new Map();
    const seasonEpCount = new Map();

    for (const v of videos) {
      const s = Number(v?.season);
      const e = Number(v?.episode);
      if (!Number.isInteger(s) || s < 1) continue;
      if (!Number.isInteger(e) || e < 1) continue;

      const relRaw = v?.released || v?.firstAired;
      if (relRaw) {
        const relMs = Date.parse(relRaw);
        if (Number.isFinite(relMs) && relMs > nowMs) continue;
      }

      const prevFirst = seasonFirstEp.get(s);
      if (prevFirst == null || e < prevFirst) seasonFirstEp.set(s, e);

      const prevLast = seasonLastEp.get(s);
      if (prevLast == null || e > prevLast) seasonLastEp.set(s, e);

      seasonEpCount.set(s, (seasonEpCount.get(s) || 0) + 1);
    }

    if (seasonFirstEp.size === 0) return fallback;

    // Skip daily soap operas / TV serials (100+ episodes in one season, non-anime)
    if (skipSerials && !isAnimation) {
      const maxEpsInSeason = Math.max(...seasonEpCount.values());
      if (maxEpsInSeason >= 100) {
        return { skip: true, reason: "daily-serial", seasonGroups: [] };
      }
    }

    const seasons = [...seasonFirstEp.keys()].sort((a, b) => a - b);

    const buildGroups = (targetSeasons) =>
      targetSeasons.map((s) => {
        const first = seasonFirstEp.get(s);
        const last = seasonLastEp.get(s);
        const eps =
          last != null && last !== first
            ? [`${s}:${first}`, `${s}:${last}`]
            : [`${s}:${first}`];
        return { season: s, eps };
      });

    // Over 20 seasons: check first + last aired episode of ONLY the latest aired season
    if (seasonCap > 0 && seasons.length > seasonCap) {
      const latestSeason = seasons[seasons.length - 1];
      return {
        skip: false,
        latestOnly: true,
        totalSeasons: seasons.length,
        seasonGroups: buildGroups([latestSeason]),
      };
    }

    // 1 to 20 seasons: check first + last aired episode of EVERY aired season
    return {
      skip: false,
      latestOnly: false,
      totalSeasons: seasons.length,
      seasonGroups: buildGroups(seasons),
    };
  } catch {
    return fallback;
  }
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
      return { ok: true, status: 404, langs: [], streamCount: 0 };
    }
    if (res.status === 429 || res.status === 403 || res.status >= 500) {
      return {
        ok: false,
        status: res.status,
        rateLimit: res.status === 429 || res.status === 403,
        langs: [],
        streamCount: 0,
      };
    }
    if (!res.ok) {
      return {
        ok: false,
        status: res.status,
        rateLimit: false,
        langs: [],
        streamCount: 0,
      };
    }

    const json = await res.json();
    const rawStreams = Array.isArray(json?.streams) ? json.streams : [];
    const streamCount = rawStreams.filter(
      (s) =>
        s &&
        typeof s === "object" &&
        (s.infoHash || s.url || s.externalUrl || s.ytId)
    ).length;
    const langs = extractLanguagesFromAioStreams(rawStreams);
    return { ok: true, status: 200, langs, streamCount };
  } catch {
    return { ok: false, status: 0, rateLimit: false, langs: [], streamCount: 0 };
  }
}

function parseExplicitEpisodeSpecs(args, cfg) {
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

function mergeEpisodeMaps(existingEps, freshEps, replacedSeasons) {
  const out = {};
  for (const [k, v] of Object.entries(existingEps || {})) {
    const s = Number(String(k).split(":")[0]);
    if (replacedSeasons && replacedSeasons.has(s)) continue;
    out[k] = v;
  }
  for (const [k, v] of Object.entries(freshEps || {})) {
    out[k] = v;
  }
  // Sort keys numerically by season then episode
  const sorted = {};
  for (const k of Object.keys(out).sort((a, b) => {
    const [sa, ea] = a.split(":").map(Number);
    const [sb, eb] = b.split(":").map(Number);
    return sa - sb || ea - eb;
  })) {
    sorted[k] = out[k];
  }
  return sorted;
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

  const aioCfg = cfg.aiostreams || {};
  const type =
    String(args.type || "tv").toLowerCase() === "movie" ? "movie" : "tv";
  const timeoutMs = Math.max(
    5000,
    Number(args.timeout || aioCfg.requestTimeoutMs || 40000)
  );
  const delayMs = Math.max(
    500,
    Number(args.delay || aioCfg.requestDelayMs || 1500)
  );
  const hasExplicitEps = Boolean(
    args.episodes || (args.season != null && args["ep-from"] != null)
  );
  const allSeasons = hasExplicitEps
    ? false
    : parseBool(args["all-seasons"], aioCfg.allSeasons !== false);
  const seasonCap = Math.max(
    0,
    Number(args["season-cap"] ?? aioCfg.seasonCap ?? 20)
  );

  const existing = await aioStore.getByImdbId(imdbId);
  const freshEps = {};
  const replacedSeasons = new Set();
  const movieLangs = new Set(existing?.langs || []);

  if (type === "movie") {
    const res = await fetchSingleStream(baseUrl, "movie", imdbId, timeoutMs);
    if (!res.ok) throw new Error(`HTTP ${res.status} fetching ${imdbId}`);
    for (const l of res.langs) movieLangs.add(l);
    console.log(
      `[AIO] movie ${imdbId} (streams=${res.streamCount}) -> [${res.langs.join(", ")}]`
    );
  } else {
    let seasonGroups;
    if (allSeasons) {
      const meta = await fetchSeriesMetaAndProbes(imdbId, seasonCap, false);
      seasonGroups = meta.seasonGroups;
      if (meta.latestOnly) {
        console.log(
          `[AIO] series ${imdbId} has ${meta.totalSeasons} seasons (> ${seasonCap}) -> checking latest season first+last: ${seasonGroups.flatMap((g) => g.eps).join(", ")}`
        );
      }
    } else {
      seasonGroups = groupExplicitProbes(parseExplicitEpisodeSpecs(args, cfg));
    }

    const flatProbes = seasonGroups.flatMap((g) => g.eps);
    console.log(
      `[AIO] series ${imdbId} probing ${flatProbes.length} episode(s): ${flatProbes.join(", ")}`
    );

    let reqIdx = 0;
    for (const group of seasonGroups) {
      let allGroupOk = true;
      for (const epKey of group.eps) {
        if (reqIdx++ > 0) await sleep(delayMs);
        const res = await fetchSingleStream(
          baseUrl,
          "tv",
          `${imdbId}:${epKey}`,
          timeoutMs
        );
        if (!res.ok) {
          allGroupOk = false;
          console.warn(`[AIO] ${imdbId}:${epKey} failed HTTP ${res.status}`);
          continue;
        }
        freshEps[epKey] = res.langs;
        console.log(
          `[AIO] ${imdbId}:${epKey} (streams=${res.streamCount}) -> [${res.langs.join(", ")}]`
        );
      }
      if (allSeasons && allGroupOk) {
        replacedSeasons.add(group.season);
      }
    }
  }

  checkedStore.setDay(imdbId, todayEpochDay);

  const epsMap =
    type === "tv"
      ? mergeEpisodeMaps(existing?.eps, freshEps, replacedSeasons)
      : {};

  const finalLangs = new Set(type === "movie" ? movieLangs : []);
  if (type === "tv") {
    for (const arr of Object.values(epsMap)) {
      for (const l of arr || []) finalLangs.add(l);
    }
  }

  const record = {
    type,
    langs: [...finalLangs].sort(),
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
          ? aioCfg.seedBatchSize || 1000
          : aioCfg.updateBatchSize || 500)
    )
  );
  const maxMinutes = Math.max(
    5,
    Number(args["max-minutes"] || args.maxMinutes || aioCfg.maxMinutes || 150)
  );
  const concurrency = Math.max(
    1,
    Math.min(4, Number(args.concurrency || aioCfg.concurrency || 2))
  );
  const delayMs = Math.max(
    500,
    Number(args.delay || aioCfg.requestDelayMs || 1500)
  );
  const timeoutMs = Math.max(
    5000,
    Number(args.timeout || aioCfg.requestTimeoutMs || 40000)
  );
  const hotRefreshDays = Math.max(
    1,
    Number(args["hot-days"] || aioCfg.hotRefreshDays || 14)
  );
  const topCap = Number(args.top ?? aioCfg.maxTopTitles ?? 50000);
  const minPop = Number(args["min-pop"] ?? aioCfg.minPopularity ?? 0);
  const recentMinPop = Number(
    args["recent-min-pop"] ?? aioCfg.recentMinPopularity ?? 2
  );
  const onlyMissing = parseBool(args["only-missing"], Boolean(aioCfg.onlyMissing));
  const saveEpisodes = parseBool(args["save-episodes"], aioCfg.saveEpisodes !== false);
  const skipSerials = parseBool(args["skip-serials"], aioCfg.skipSerials !== false);
  const hasExplicitProbes = Boolean(args.episodes || args["series-probes"]);
  const useAllSeasons = hasExplicitProbes
    ? false
    : parseBool(args["all-seasons"], aioCfg.allSeasons !== false);
  const seasonCap = Math.max(
    0,
    Number(args["season-cap"] ?? aioCfg.seasonCap ?? 20)
  );
  const explicitGroups = groupExplicitProbes(parseExplicitEpisodeSpecs(args, cfg));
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

  // Scope: Top popular titles + recent releases that actually have popularity (or MF data)
  const scoped = allItems.filter((it, idx) => {
    if (onlyMissing && it.mfCount > 0) return false;
    const isWatchableRecent =
      it.imdbNum >= 20000000 && (it.pop >= recentMinPop || it.mfCount > 0);
    if (minPop > 0 && it.pop < minPop && !isWatchableRecent) return false;
    if (topCap > 0 && idx >= topCap && !isWatchableRecent) return false;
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
  const probeLabel = useAllSeasons
    ? seasonCap > 0
      ? `first+last-ep(<= ${seasonCap}, >${seasonCap}=latest)`
      : "first+last-ep(unlimited)"
    : explicitGroups.flatMap((g) => g.eps).join(",");
  console.log(
    `[AIO] host=${safeOrigin(baseUrl)} mode=${mode} scoped=${scoped.length} unchecked=${initialUnchecked} queued=${targetSlice.length} probes=${probeLabel} skipSerials=${skipSerials} concurrency=${concurrency} delayMs=${delayMs}`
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
        lastRunSkippedSerials: 0,
        lastRunFailed: 0,
        lastRunTitlesWithLangs: 0,
        lastRunNewLangLinks: 0,
        lastRunSeasonRequests: 0,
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
        "\n[AIO] Interrupt received — finishing active requests and flushing progress..."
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
  let skippedSerials = 0;
  let failedCount = 0;
  let newLangLinks = 0;
  let titlesWithLangs = 0;
  let newlyCheckedCount = 0;
  let seasonRequests = 0;
  let pendingFlush = 0;

  let saveChain = Promise.resolve();
  function enqueueSave(fn) {
    saveChain = saveChain.then(fn, fn);
    return saveChain;
  }

  async function maybeCheckpoint() {
    pendingFlush++;
    if (pendingFlush >= flushEvery) {
      pendingFlush = 0;
      await aioStore.flush();
      await checkedStore.flush();
      console.log(
        `[AIO] Checkpoint: processed=${okCount} skippedSerials=${skippedSerials} / ${targetSlice.length} withLangs=${titlesWithLangs} newLinks=${newLangLinks} seasonReqs=${seasonRequests} failed=${failedCount}`
      );
    }
  }

  async function markSkippedSerial(item) {
    skippedSerials++;
    if (item.lastDay === 0) newlyCheckedCount++;
    checkedStore.setDay(item.imdbId, todayEpochDay);
    await maybeCheckpoint();
  }

  async function saveResult(item, langs, epsFound, replacedSeasons) {
    if (item.lastDay === 0) newlyCheckedCount++;
    checkedStore.setDay(item.imdbId, todayEpochDay);

    const existing = await aioStore.getByImdbId(item.imdbId);
    const hasFreshEps = Object.keys(epsFound).length > 0;

    if (langs.length > 0 || (existing && hasFreshEps)) {
      if (langs.length > 0) titlesWithLangs++;

      const epsObj =
        item.type === "tv" &&
        (saveEpisodes || Object.keys(existing?.eps || {}).length > 0)
          ? mergeEpisodeMaps(existing?.eps, epsFound, replacedSeasons)
          : null;

      let finalLangs;
      if (item.type === "tv" && epsObj && useAllSeasons) {
        const union = new Set();
        for (const arr of Object.values(epsObj)) {
          for (const l of arr || []) union.add(l);
        }
        finalLangs = [...union].sort();
      } else {
        const merged = new Set(existing?.langs || []);
        for (const l of langs) merged.add(l);
        finalLangs = [...merged].sort();
      }

      const prevSet = new Set(existing?.langs || []);
      let addedHere = 0;
      for (const l of finalLangs) {
        if (!prevSet.has(l)) addedHere++;
      }
      newLangLinks += addedHere;

      const rec = {
        type: existing?.type || item.type,
        langs: finalLangs,
      };
      if (epsObj && Object.keys(epsObj).length > 0) {
        rec.eps = epsObj;
      }
      await aioStore.setByImdbId(item.imdbId, rec);
    }

    await maybeCheckpoint();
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
      const replacedSeasons = new Set();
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
        let seasonGroups = explicitGroups;
        if (useAllSeasons) {
          const meta = await fetchSeriesMetaAndProbes(
            item.imdbId,
            seasonCap,
            skipSerials
          );
          if (meta.skip) {
            await enqueueSave(() => markSkippedSerial(item));
            await sleep(150);
            continue;
          }
          seasonGroups = meta.seasonGroups;
        }

        let consecutiveEmptySeasons = 0;
        let reqCountForTitle = 0;

        for (const group of seasonGroups) {
          if (stopRequested || rateLimited) {
            itemOk = false;
            break;
          }

          let seasonHadStreams = false;
          let seasonOk = true;

          for (const epKey of group.eps) {
            if (stopRequested || rateLimited) {
              itemOk = false;
              seasonOk = false;
              break;
            }
            if (reqCountForTitle > 0 && delayMs > 0) await sleep(delayMs);
            reqCountForTitle++;
            seasonRequests++;

            lastRes = await fetchSingleStream(
              baseUrl,
              "tv",
              `${item.imdbId}:${epKey}`,
              timeoutMs
            );
            if (!lastRes.ok) {
              itemOk = false;
              seasonOk = false;
              break;
            }

            // Record every probed episode (including []) so incomplete seasons stay accurate
            epsFound[epKey] = lastRes.langs;
            for (const l of lastRes.langs) collected.add(l);
            if (lastRes.streamCount > 0) seasonHadStreams = true;
          }

          if (!seasonOk) break;
          if (useAllSeasons) replacedSeasons.add(group.season);

          if (!seasonHadStreams) {
            consecutiveEmptySeasons++;
            if (useAllSeasons && consecutiveEmptySeasons >= 2) break;
          } else {
            consecutiveEmptySeasons = 0;
          }
        }
      }

      if (itemOk) {
        consecutiveErrors = 0;
        okCount++;
        await enqueueSave(() =>
          saveResult(item, [...collected].sort(), epsFound, replacedSeasons)
        );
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
  await saveChain;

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
    lastRunSkippedSerials: skippedSerials,
    lastRunFailed: failedCount,
    lastRunTitlesWithLangs: titlesWithLangs,
    lastRunNewLangLinks: newLangLinks,
    lastRunSeasonRequests: seasonRequests,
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
