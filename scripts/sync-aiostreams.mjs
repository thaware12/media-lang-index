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
  getTmdbAuth,
  tmdbFetchJson,
  parseImdbNumeric,
  normalizeImdbId,
  shardKeyForNumeric,
  formatUtcDate,
  sleep,
  ShardStore,
  parseCliArgs,
} from "./lib.mjs";

const FRIBB_FULL_URL =
  "https://raw.githubusercontent.com/Fribb/anime-lists/master/anime-list-full.json";
const ANIBRIDGE_CANDIDATE_URLS = [
  "https://github.com/anibridge/anibridge-mappings/releases/latest/download/mappings.min.json",
  "https://github.com/anibridge/anibridge-mappings/releases/latest/download/mappings.json",
];
const ANIBRIDGE_RELEASE_API =
  "https://api.github.com/repos/anibridge/anibridge-mappings/releases/latest";
const ANILIST_GRAPHQL_URL = "https://graphql.anilist.co";
const DEFAULT_BINARY_SEARCH_LANGS = ["hi", "en"];

const LANG_TOKEN_TO_ISO = {
  en: "en", eng: "en", english: "en",
  hi: "hi", hin: "hi", hindi: "hi",
  ta: "ta", tam: "ta", tamil: "ta",
  te: "te", tel: "te", telugu: "te",
  ml: "ml", mal: "ml", malayalam: "ml",
  kn: "kn", kan: "kn", kannada: "kn",
  mr: "mr", mar: "mr", marathi: "mr",
  bn: "bn", ben: "bn", bengali: "bn", bangla: "bn",
  pa: "pa", pan: "pa", punjabi: "pa",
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
const anilistEpCache = new Map();
const tvdbRemoteIdCache = new Map();
let tvdbTokenState = { token: null, attempted: false, pending: null };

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

function normalizePrefixToken(raw) {
  const s = String(raw || "")
    .trim()
    .toLowerCase()
    .replace(/:+$/, "");
  if (s === "tt" || s === "imdb") return "tt";
  if (s === "tmdb" || s === "tvdb" || s === "kitsu") return s;
  return null;
}

async function detectAioSupportedPrefixes(baseUrl, timeoutMs = 15000) {
  const found = new Set();
  try {
    const res = await fetch(`${baseUrl}/manifest.json`, {
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(Math.min(timeoutMs, 15000)),
    });
    if (res.ok) {
      const manifest = await res.json();
      const streamRes = Array.isArray(manifest?.resources)
        ? manifest.resources.find(
            (r) => r && typeof r === "object" && r.name === "stream"
          )
        : null;

      const rawList = Array.isArray(streamRes?.idPrefixes)
        ? streamRes.idPrefixes
        : Array.isArray(manifest?.idPrefixes)
        ? manifest.idPrefixes
        : [];

      for (const tok of rawList) {
        const norm = normalizePrefixToken(tok);
        if (norm) found.add(norm);
      }
    }
  } catch {
    // Fallback below
  }
  if (found.size === 0) found.add("tt");
  return found;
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

function countsEqual(a, b) {
  if (!a || !b) return false;
  const ka = Object.keys(a).sort((x, y) => Number(x) - Number(y));
  const kb = Object.keys(b).sort((x, y) => Number(x) - Number(y));
  if (ka.length === 0 || ka.length !== kb.length) return false;
  for (let i = 0; i < ka.length; i++) {
    if (ka[i] !== kb[i] || Number(a[ka[i]]) !== Number(b[kb[i]])) return false;
  }
  return true;
}

function sortCountsObject(counts) {
  const out = {};
  for (const k of Object.keys(counts || {}).sort((a, b) => Number(a) - Number(b))) {
    const v = Number(counts[k]);
    if (Number.isInteger(Number(k)) && Number(k) >= 1 && Number.isInteger(v) && v >= 1) {
      out[String(k)] = v;
    }
  }
  return out;
}

function sumCountsObject(counts) {
  let total = 0;
  for (const v of Object.values(counts || {})) {
    const n = Number(v);
    if (Number.isInteger(n) && n > 0) total += n;
  }
  return total;
}

function groupExplicitProbes(probes) {
  const bySeason = new Map();
  for (const epKey of probes) {
    const parts = String(epKey).split(":");
    const s = Number(parts[0]);
    const e = Number(parts[1]);
    if (!Number.isInteger(s) || s < 1 || !Number.isInteger(e) || e < 1) continue;
    let list = bySeason.get(s);
    if (!list) {
      list = [];
      bySeason.set(s, list);
    }
    if (!list.includes(e)) list.push(e);
  }
  return [...bySeason.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([season, eps]) => ({
      season,
      rawSeason: season,
      firstEp: eps[0],
      lastEp: eps[eps.length - 1],
      explicitEps: eps.sort((a, b) => a - b),
    }));
}

function parseBinarySearchLangs(args, cfg) {
  const raw = args["bs-langs"] || cfg.aiostreams?.binarySearchLangs;
  const list = Array.isArray(raw)
    ? raw
    : typeof raw === "string" && raw.trim()
    ? raw.split(",")
    : DEFAULT_BINARY_SEARCH_LANGS;
  const clean = Array.from(
    new Set(
      list
        .map((l) => String(l || "").trim().toLowerCase())
        .filter((l) => VALID_ISO_CODES.has(l))
    )
  );
  return clean.length > 0 ? clean : DEFAULT_BINARY_SEARCH_LANGS;
}

// --- Absolute Episode Index Helpers (Cross-Format Episode Translation) ---

function attachAbsOffsets(seasonSpecs) {
  let cursor = 0;
  return (seasonSpecs || []).map((spec) => {
    const count = Math.max(1, Number(spec.lastEp || 1));
    const absStart = cursor + 1;
    const absEnd = cursor + count;
    cursor += count;
    return { ...spec, absStart, absEnd };
  });
}

function mapAbsToStreamId(specsWithAbs, absEp) {
  if (!Array.isArray(specsWithAbs) || !Number.isInteger(absEp) || absEp < 1) {
    return null;
  }
  for (const spec of specsWithAbs) {
    if (absEp >= spec.absStart && absEp <= spec.absEnd) {
      const localEp = absEp - spec.absStart + 1;
      return spec.makeStreamId ? spec.makeStreamId(localEp) : null;
    }
  }
  return null;
}

// --- AniBridge Exact TVDB + TMDB Anime Mappings ($0, No API Key) ---

function parseAnibridgeDescriptor(raw) {
  if (!raw || typeof raw !== "string" || raw.startsWith("$")) return null;
  const parts = raw.split(":");
  if (parts.length < 2) return null;
  const provider = parts[0].trim().toLowerCase();
  const id = parts[1].trim();
  const scope = parts[2] ? parts[2].trim().toLowerCase() : null;
  if (!provider || !id) return null;

  let season = null;
  if (scope) {
    const m = scope.match(/^s(\d+)$/i);
    if (m) season = Number(m[1]);
  }
  return { provider, id, scope, season };
}

function parseAnibridgeRangeExpr(raw) {
  if (raw == null || raw === "") {
    return { start: 1, end: 0, openEnded: true, hasRatio: false };
  }
  let s = String(raw).trim();
  if (!s) return { start: 1, end: 0, openEnded: true, hasRatio: false };

  let hasRatio = false;
  const pipeIdx = s.indexOf("|");
  if (pipeIdx !== -1) {
    hasRatio = true;
    s = s.slice(0, pipeIdx).trim();
  }

  let minStart = Infinity;
  let maxEnd = 0;
  let openEnded = false;

  for (const seg of s.split(",")) {
    const clean = seg.trim();
    if (!clean) continue;
    const m = clean.match(/^(\d+)(?:-(\d*))?$/);
    if (!m) continue;
    const a = Number(m[1]);
    if (!Number.isInteger(a) || a < 1) continue;
    if (a < minStart) minStart = a;

    if (m[2] === undefined) {
      if (a > maxEnd) maxEnd = a;
    } else if (m[2] === "") {
      openEnded = true;
    } else {
      const b = Number(m[2]);
      if (Number.isInteger(b) && b >= a && b > maxEnd) maxEnd = b;
    }
  }

  if (!Number.isFinite(minStart)) {
    return { start: 1, end: 0, openEnded: true, hasRatio };
  }

  return {
    start: minStart,
    end: openEnded ? 0 : maxEnd,
    openEnded,
    hasRatio,
  };
}

function extractAnibridgeAlPairs(rangeMap, alIsSource) {
  if (!rangeMap || typeof rangeMap !== "object") {
    return [{ start: 1, end: 0 }];
  }
  const entries = Object.entries(rangeMap);
  if (entries.length === 0) return [{ start: 1, end: 0 }];

  const out = [];
  for (const [srcExpr, dstExpr] of entries) {
    const alR = parseAnibridgeRangeExpr(alIsSource ? srcExpr : dstExpr);
    const provR = parseAnibridgeRangeExpr(alIsSource ? dstExpr : srcExpr);

    let start = alR.start;
    let end = alR.end;
    if (
      alR.openEnded &&
      !provR.openEnded &&
      !alR.hasRatio &&
      !provR.hasRatio &&
      provR.end >= provR.start
    ) {
      end = start + (provR.end - provR.start);
    }
    out.push({ start, end });
  }
  return out.length > 0 ? out : [{ start: 1, end: 0 }];
}

function recordAnibridgeSeason(
  store,
  alId,
  provKey,
  showId,
  seasonNum,
  rangeMap,
  alIsSource
) {
  if (!Number.isInteger(seasonNum) || seasonNum < 1) return;
  let byProv = store.get(alId);
  if (!byProv) {
    byProv = { tvdb: new Map(), tmdb: new Map() };
    store.set(alId, byProv);
  }
  const showMap = byProv[provKey];
  let seasonMap = showMap.get(showId);
  if (!seasonMap) {
    seasonMap = new Map();
    showMap.set(showId, seasonMap);
  }
  for (const p of extractAnibridgeAlPairs(rangeMap, alIsSource)) {
    const prev = seasonMap.get(seasonNum);
    if (!prev) {
      seasonMap.set(seasonNum, { start: p.start, end: p.end });
    } else {
      prev.start = Math.min(prev.start, p.start);
      if (prev.end === 0 && p.end > 0) prev.end = p.end;
      else if (prev.end > 0 && p.end > 0) prev.end = Math.max(prev.end, p.end);
    }
  }
}

function finalizeAnibridgeShow(showMap) {
  if (!showMap || showMap.size === 0) return null;
  let bestId = null;
  let bestTuples = null;
  let bestScore = -1;

  for (const [showId, seasonMap] of showMap.entries()) {
    const entries = [...seasonMap.entries()]
      .sort((a, b) => a[0] - b[0])
      .map(([season, r]) => ({ season, start: r.start, end: r.end }));
    if (entries.length === 0) continue;

    for (let i = 0; i < entries.length - 1; i++) {
      if (entries[i].end === 0 && entries[i + 1].start > entries[i].start) {
        entries[i].end = entries[i + 1].start - 1;
      }
    }

    const tuples = entries.map((e) => [e.season, e.start, e.end]);
    const bounded = entries.filter((e) => e.end > 0).length;
    const score = entries.length * 1000 + bounded;
    if (score > bestScore) {
      bestScore = score;
      bestId = showId;
      bestTuples = tuples;
    }
  }
  return bestId && bestTuples ? { showId: bestId, tuples: bestTuples } : null;
}

async function loadAnibridgeIndex() {
  const empty = {
    byAnilist: new Map(),
    byTvdb: new Map(),
    byTmdb: new Map(),
    malToAnilist: new Map(),
  };

  let json = null;
  const headers = {
    Accept: "application/json",
    "User-Agent": "media-lang-index-anibridge",
  };

  for (const url of ANIBRIDGE_CANDIDATE_URLS) {
    try {
      const res = await fetch(url, {
        headers,
        redirect: "follow",
        signal: AbortSignal.timeout(40000),
      });
      if (res.ok) {
        json = await res.json();
        break;
      }
    } catch {
      // Try next URL
    }
  }

  if (!json) {
    try {
      const relRes = await fetch(ANIBRIDGE_RELEASE_API, {
        headers: {
          Accept: "application/vnd.github+json",
          "User-Agent": "media-lang-index-anibridge",
        },
        signal: AbortSignal.timeout(15000),
      });
      if (relRes.ok) {
        const rel = await relRes.json();
        const picked = (rel?.assets || []).find(
          (a) => a?.name === "mappings.min.json" || a?.name === "mappings.json"
        );
        if (picked?.browser_download_url) {
          const assetRes = await fetch(picked.browser_download_url, {
            headers,
            redirect: "follow",
            signal: AbortSignal.timeout(40000),
          });
          if (assetRes.ok) json = await assetRes.json();
        }
      }
    } catch {
      // Fall back safely to empty
    }
  }

  if (!json || typeof json !== "object") {
    console.warn("[AIO] AniBridge mappings unavailable — falling back to Fribb");
    return empty;
  }

  const rawByAl = new Map();
  const malToAnilist = new Map();

  for (const [srcKey, targets] of Object.entries(json)) {
    if (!targets || typeof targets !== "object") continue;
    const src = parseAnibridgeDescriptor(srcKey);
    if (!src) continue;

    for (const [dstKey, rangeMap] of Object.entries(targets)) {
      const dst = parseAnibridgeDescriptor(dstKey);
      if (!dst) continue;

      if (src.provider === "mal" && dst.provider === "anilist") {
        if (!malToAnilist.has(src.id)) malToAnilist.set(src.id, dst.id);
      } else if (src.provider === "anilist" && dst.provider === "mal") {
        if (!malToAnilist.has(dst.id)) malToAnilist.set(dst.id, src.id);
      }

      if (
        src.provider === "anilist" &&
        (dst.provider === "tvdb_show" || dst.provider === "tmdb_show") &&
        dst.season != null
      ) {
        recordAnibridgeSeason(
          rawByAl,
          src.id,
          dst.provider === "tvdb_show" ? "tvdb" : "tmdb",
          dst.id,
          dst.season,
          rangeMap,
          true
        );
      }

      if (
        (src.provider === "tvdb_show" || src.provider === "tmdb_show") &&
        src.season != null &&
        dst.provider === "anilist"
      ) {
        recordAnibridgeSeason(
          rawByAl,
          dst.id,
          src.provider === "tvdb_show" ? "tvdb" : "tmdb",
          src.id,
          src.season,
          rangeMap,
          false
        );
      }
    }
  }

  const byAnilist = new Map();
  const byTvdb = new Map();
  const byTmdb = new Map();
  const push = (map, key, alId) => {
    let set = map.get(key);
    if (!set) {
      set = new Set();
      map.set(key, set);
    }
    set.add(alId);
  };

  for (const [alId, provs] of rawByAl.entries()) {
    const tvdb = finalizeAnibridgeShow(provs.tvdb);
    const tmdb = finalizeAnibridgeShow(provs.tmdb);
    if (!tvdb && !tmdb) continue;
    byAnilist.set(alId, { tvdb, tmdb });
    if (tvdb) push(byTvdb, tvdb.showId, alId);
    if (tmdb) push(byTmdb, tmdb.showId, alId);
  }

  return { byAnilist, byTvdb, byTmdb, malToAnilist };
}

// --- Format 1: IMDb / Cinemeta ---

async function fetchSeriesMetaAndProbes(imdbId, skipSerials = true) {
  const url = `https://v3-cinemeta.strem.io/meta/series/${encodeURIComponent(
    imdbId
  )}.json`;
  const fallback = {
    skip: false,
    noAiredEpisodes: false,
    counts: {},
    seasonSpecs: [
      {
        season: 1,
        rawSeason: 1,
        firstEp: 1,
        lastEp: 1,
        makeStreamId: (e) => `${imdbId}:1:${e}`,
      },
    ],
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
        return { skip: true, reason: blocked, counts: {}, seasonSpecs: [] };
      }
    }

    const videos = Array.isArray(meta.videos) ? meta.videos : [];
    if (videos.length === 0) return fallback;

    const nowMs = Date.now();
    let hasAnyValidDate = false;
    for (const v of videos) {
      const relRaw = v?.released || v?.firstAired;
      if (relRaw && Number.isFinite(Date.parse(relRaw))) {
        hasAnyValidDate = true;
        break;
      }
    }

    const seasonFirstEp = new Map();
    const seasonLastEp = new Map();
    const seasonEpCount = new Map();

    for (const v of videos) {
      const s = Number(v?.season);
      const e = Number(v?.episode);
      if (!Number.isInteger(s) || s < 1) continue;
      if (!Number.isInteger(e) || e < 1) continue;

      const relRaw = v?.released || v?.firstAired;
      const relMs = relRaw ? Date.parse(relRaw) : NaN;

      if (hasAnyValidDate) {
        if (!Number.isFinite(relMs) || relMs > nowMs) continue;
      }

      const prevFirst = seasonFirstEp.get(s);
      if (prevFirst == null || e < prevFirst) seasonFirstEp.set(s, e);

      const prevLast = seasonLastEp.get(s);
      if (prevLast == null || e > prevLast) seasonLastEp.set(s, e);

      seasonEpCount.set(s, (seasonEpCount.get(s) || 0) + 1);
    }

    if (seasonFirstEp.size === 0) {
      return {
        skip: false,
        noAiredEpisodes: true,
        counts: {},
        seasonSpecs: [],
      };
    }

    if (skipSerials && !isAnimation) {
      const maxEpsInSeason = Math.max(...seasonEpCount.values());
      if (maxEpsInSeason >= 100) {
        return { skip: true, reason: "daily-serial", counts: {}, seasonSpecs: [] };
      }
    }

    const seasons = [...seasonFirstEp.keys()].sort((a, b) => a - b);
    const counts = {};
    const seasonSpecs = [];

    for (const s of seasons) {
      const firstEp = seasonFirstEp.get(s);
      const lastEp = seasonLastEp.get(s);
      counts[String(s)] = lastEp;
      seasonSpecs.push({
        season: s,
        rawSeason: s,
        firstEp,
        lastEp,
        makeStreamId: (e) => `${imdbId}:${s}:${e}`,
      });
    }

    return {
      skip: false,
      noAiredEpisodes: false,
      counts: sortCountsObject(counts),
      seasonSpecs,
    };
  } catch {
    return fallback;
  }
}

// --- Format 2: TMDB (uses existing TMDB_ACCESS_TOKEN / TMDB_API_KEY) ---

async function fetchTmdbSeriesMeta(tmdbId) {
  if (!tmdbId || !getTmdbAuth()) return null;
  try {
    const res = await tmdbFetchJson(
      `/tv/${encodeURIComponent(tmdbId)}`,
      { append_to_response: "external_ids" },
      8000
    );
    const data = res?.data;
    if (!data || !Array.isArray(data.seasons)) return null;

    const nowMs = Date.now();
    const lastAiredS = Number(data.last_episode_to_air?.season_number || 0);
    const lastAiredE = Number(data.last_episode_to_air?.episode_number || 0);
    const tvdbId = data.external_ids?.tvdb_id
      ? String(data.external_ids.tvdb_id)
      : null;

    const counts = {};
    const seasonSpecs = [];
    for (const sObj of data.seasons) {
      const s = Number(sObj?.season_number);
      const epCount = Number(sObj?.episode_count || 0);
      if (!Number.isInteger(s) || s < 1 || epCount < 1) continue;

      if (sObj.air_date) {
        const airMs = Date.parse(sObj.air_date);
        if (Number.isFinite(airMs) && airMs > nowMs) continue;
      } else if (lastAiredS === 0 || s > lastAiredS) {
        continue;
      }

      if (lastAiredS > 0 && s > lastAiredS) continue;

      let airedLast = epCount;
      if (lastAiredS > 0 && s === lastAiredS && lastAiredE > 0) {
        airedLast = Math.min(epCount, lastAiredE);
      }
      if (airedLast >= 1) {
        counts[String(s)] = airedLast;
        seasonSpecs.push({
          season: s,
          rawSeason: s,
          firstEp: 1,
          lastEp: airedLast,
          makeStreamId: (e) => `tmdb:${tmdbId}:${s}:${e}`,
        });
      }
    }

    if (seasonSpecs.length === 0) return null;
    seasonSpecs.sort((a, b) => a.season - b.season);

    return {
      tmdbId: String(tmdbId),
      tvdbId,
      counts: sortCountsObject(counts),
      seasonSpecs,
    };
  } catch {
    return null;
  }
}

// --- Format 3: Official TheTVDB v4 API (activates automatically when TVDB_API_KEY is set) ---

async function getTvdbV4Token() {
  if (tvdbTokenState.token) return tvdbTokenState.token;
  if (tvdbTokenState.attempted && !tvdbTokenState.pending) return null;

  const apiKey = (process.env.TVDB_API_KEY || "").trim();
  if (!apiKey) {
    tvdbTokenState.attempted = true;
    return null;
  }

  if (!tvdbTokenState.pending) {
    tvdbTokenState.pending = (async () => {
      try {
        const body = { apikey: apiKey };
        const pin = (process.env.TVDB_PIN || "").trim();
        if (pin) body.pin = pin;

        const res = await fetch("https://api4.thetvdb.com/v4/login", {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Accept: "application/json",
          },
          body: JSON.stringify(body),
          signal: AbortSignal.timeout(10000),
        });
        if (!res.ok) {
          console.warn(`[AIO] TVDB v4 login failed: HTTP ${res.status}`);
          return null;
        }
        const json = await res.json();
        const tok = json?.data?.token || null;
        if (tok) tvdbTokenState.token = tok;
        return tok;
      } catch (err) {
        console.warn(`[AIO] TVDB v4 login warning: ${err.message}`);
        return null;
      } finally {
        tvdbTokenState.attempted = true;
        tvdbTokenState.pending = null;
      }
    })();
  }

  return tvdbTokenState.pending;
}

async function findTvdbIdByImdb(imdbId) {
  if (!imdbId) return null;
  if (tvdbRemoteIdCache.has(imdbId)) return tvdbRemoteIdCache.get(imdbId);

  const token = await getTvdbV4Token();
  if (!token) return null;

  try {
    const res = await fetch(
      `https://api4.thetvdb.com/v4/search/remoteid/${encodeURIComponent(imdbId)}`,
      {
        headers: {
          Accept: "application/json",
          Authorization: `Bearer ${token}`,
        },
        signal: AbortSignal.timeout(8000),
      }
    );
    if (!res.ok) {
      tvdbRemoteIdCache.set(imdbId, null);
      return null;
    }
    const json = await res.json();
    const list = Array.isArray(json?.data) ? json.data : [];
    const hit = list.find((item) => item?.series?.id);
    const id = hit?.series?.id ? String(hit.series.id) : null;
    tvdbRemoteIdCache.set(imdbId, id);
    return id;
  } catch {
    return null;
  }
}

async function fetchTvdbV4SeriesMeta(tvdbId) {
  if (!tvdbId) return null;
  const token = await getTvdbV4Token();
  if (!token) return null;

  const allEpisodes = [];
  try {
    for (let page = 0; page < 15; page++) {
      const res = await fetch(
        `https://api4.thetvdb.com/v4/series/${encodeURIComponent(
          tvdbId
        )}/episodes/default?page=${page}`,
        {
          headers: {
            Accept: "application/json",
            Authorization: `Bearer ${token}`,
          },
          signal: AbortSignal.timeout(10000),
        }
      );
      if (!res.ok) break;
      const json = await res.json();
      const episodes = Array.isArray(json?.data?.episodes)
        ? json.data.episodes
        : [];
      if (episodes.length === 0) break;
      allEpisodes.push(...episodes);
      if (!json?.links?.next) break;
    }

    if (allEpisodes.length === 0) return null;

    const nowMs = Date.now();
    let hasAnyValidDate = false;
    for (const ep of allEpisodes) {
      if (ep?.aired && Number.isFinite(Date.parse(ep.aired))) {
        hasAnyValidDate = true;
        break;
      }
    }

    const seasonFirstEp = new Map();
    const seasonLastEp = new Map();

    for (const ep of allEpisodes) {
      const s = Number(ep?.seasonNumber);
      const e = Number(ep?.number);
      if (!Number.isInteger(s) || s < 1 || !Number.isInteger(e) || e < 1) {
        continue;
      }
      if (hasAnyValidDate) {
        const ms = ep?.aired ? Date.parse(ep.aired) : NaN;
        if (!Number.isFinite(ms) || ms > nowMs) continue;
      }
      const prevFirst = seasonFirstEp.get(s);
      if (prevFirst == null || e < prevFirst) seasonFirstEp.set(s, e);
      const prevLast = seasonLastEp.get(s);
      if (prevLast == null || e > prevLast) seasonLastEp.set(s, e);
    }

    if (seasonFirstEp.size === 0) return null;

    const rawSeasons = [...seasonFirstEp.keys()].sort((a, b) => a - b);
    const hasYearSeasons = rawSeasons.some((s) => s >= 1900);
    let seq = 1;

    const counts = {};
    const seasonSpecs = [];
    for (const rawS of rawSeasons) {
      const firstEp = seasonFirstEp.get(rawS);
      const lastEp = seasonLastEp.get(rawS);
      let normS = rawS;
      if (hasYearSeasons) {
        if (rawS < 1900) {
          normS = rawS;
          if (normS >= seq) seq = normS + 1;
        } else {
          normS = seq++;
        }
      }
      counts[String(normS)] = lastEp;
      seasonSpecs.push({
        season: normS,
        rawSeason: rawS,
        firstEp,
        lastEp,
        makeStreamId: (e) => `tvdb:${tvdbId}:${rawS}:${e}`,
      });
    }

    return {
      showId: String(tvdbId),
      counts: sortCountsObject(counts),
      seasonSpecs,
      source: "tvdb-v4",
    };
  } catch {
    return null;
  }
}

// --- Anime Mapping Structures (AniBridge + Fribb + AniList) ---

async function loadFribbAnimeIndex() {
  const byImdb = new Map();
  const byTmdbTv = new Map();
  const byAnilist = new Map();

  const push = (map, key, rec) => {
    if (!key) return;
    let arr = map.get(key);
    if (!arr) {
      arr = [];
      map.set(key, arr);
    }
    arr.push(rec);
  };

  try {
    const res = await fetchWithRetry(
      FRIBB_FULL_URL,
      { headers: { Accept: "application/json" } },
      { timeoutMs: 20000, retries: 2 }
    );
    if (!res.ok) return { byImdb, byTmdbTv, byAnilist };
    const rows = await res.json();
    for (const raw of Array.isArray(rows) ? rows : []) {
      if (!raw || typeof raw !== "object") continue;
      const type = String(raw.type || "TV").toUpperCase();
      if (type !== "TV" && type !== "ONA") continue;

      const imdbList = Array.isArray(raw.imdb_id)
        ? raw.imdb_id.map(normalizeImdbId).filter(Boolean)
        : normalizeImdbId(raw.imdb_id)
        ? [normalizeImdbId(raw.imdb_id)]
        : [];

      const tmdbTv =
        raw.themoviedb_id &&
        typeof raw.themoviedb_id === "object" &&
        raw.themoviedb_id.tv
          ? String(raw.themoviedb_id.tv)
          : typeof raw.themoviedb_id === "number"
          ? String(raw.themoviedb_id)
          : null;

      const rec = {
        type,
        anilistId: raw.anilist_id ? Number(raw.anilist_id) : null,
        malId: raw.mal_id ? Number(raw.mal_id) : null,
        kitsuId: raw.kitsu_id ? String(raw.kitsu_id) : null,
        tvdbId: raw.tvdb_id ? String(raw.tvdb_id) : null,
        seasonTvdb:
          raw.season && typeof raw.season === "object" && raw.season.tvdb != null
            ? Number(raw.season.tvdb)
            : null,
        seasonTmdb:
          raw.season && typeof raw.season === "object" && raw.season.tmdb != null
            ? Number(raw.season.tmdb)
            : null,
      };

      for (const id of imdbList) push(byImdb, id, rec);
      if (tmdbTv) push(byTmdbTv, tmdbTv, rec);
      if (rec.anilistId && !byAnilist.has(String(rec.anilistId))) {
        byAnilist.set(String(rec.anilistId), rec);
      }
    }
  } catch (err) {
    console.warn("[AIO] Fribb anime index load warning:", err.message);
  }

  return { byImdb, byTmdbTv, byAnilist };
}

async function fetchBatchedAniListAired(anilistIds) {
  const result = new Map();
  const missing = [];
  for (const id of anilistIds) {
    if (!Number.isInteger(id) || id <= 0) continue;
    if (anilistEpCache.has(id)) {
      result.set(id, anilistEpCache.get(id));
    } else if (!missing.includes(id)) {
      missing.push(id);
    }
  }

  if (missing.length === 0) return result;

  const query = `
    query ($ids: [Int]) {
      Page(perPage: 50) {
        media(id_in: $ids, type: ANIME) {
          id
          status
          episodes
          nextAiringEpisode { episode }
        }
      }
    }
  `;

  for (let i = 0; i < missing.length; i += 50) {
    const chunk = missing.slice(i, i + 50);
    try {
      const res = await fetchWithRetry(
        ANILIST_GRAPHQL_URL,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Accept: "application/json",
          },
          body: JSON.stringify({ query, variables: { ids: chunk } }),
        },
        { timeoutMs: 8000, retries: 2, baseDelayMs: 2000 }
      );
      if (!res.ok) continue;
      const json = await res.json();
      for (const m of json?.data?.Page?.media || []) {
        if (!m?.id) continue;
        const info = {
          status: m.status || null,
          episodes: typeof m.episodes === "number" ? m.episodes : 0,
          nextEp:
            typeof m.nextAiringEpisode?.episode === "number"
              ? m.nextAiringEpisode.episode
              : 0,
        };
        anilistEpCache.set(m.id, info);
        result.set(m.id, info);
      }
    } catch {
      // Ignore single AniList failure
    }
  }

  return result;
}

function getAnibridgeEntry(ent, anibridgeIndex) {
  if (!anibridgeIndex || !ent) return null;
  const alKey =
    (ent.anilistId ? String(ent.anilistId) : null) ||
    (ent.malId ? anibridgeIndex.malToAnilist.get(String(ent.malId)) : null);
  if (!alKey) return null;
  return anibridgeIndex.byAnilist.get(alKey) || null;
}

function buildProviderStructureFromAnime(
  airedEntries,
  provKey,
  anibridgeIndex,
  fallbackShowId
) {
  let showId = fallbackShowId || null;
  let usedAnibridge = false;
  const bucketMap = new Map();
  let fallbackSeq = 1;

  const addToBucket = (rawSeason, eps) => {
    if (!Number.isInteger(rawSeason) || rawSeason < 1 || eps < 1) return;
    let b = bucketMap.get(rawSeason);
    if (!b) {
      b = { rawSeason, normSeason: rawSeason, airedEps: 0 };
      bucketMap.set(rawSeason, b);
    }
    b.airedEps += eps;
  };

  for (const ent of airedEntries) {
    const ab = getAnibridgeEntry(ent, anibridgeIndex);
    const provMap = ab?.[provKey] || null;

    if (provMap && provMap.showId && provMap.tuples.length > 0) {
      usedAnibridge = true;
      if (!showId) showId = provMap.showId;
      for (const [sNum, startEp, endEp] of provMap.tuples) {
        if (ent.airedEps < startEp) continue;
        const sliceEps =
          endEp > 0
            ? Math.min(ent.airedEps, endEp) - startEp + 1
            : ent.airedEps - startEp + 1;
        if (sliceEps >= 1) {
          addToBucket(sNum, sliceEps);
          if (sNum < 1900 && sNum >= fallbackSeq) fallbackSeq = sNum + 1;
        }
      }
      continue;
    }

    const rawS = provKey === "tmdb" ? ent.seasonTmdb : ent.seasonTvdb;
    let bucketKey;
    if (rawS != null && rawS > 0) {
      bucketKey = rawS;
      if (rawS < 1900 && rawS >= fallbackSeq) fallbackSeq = rawS + 1;
    } else if (airedEntries.length === 1) {
      bucketKey = 1;
    } else {
      bucketKey = fallbackSeq++;
    }
    addToBucket(bucketKey, ent.airedEps);
  }

  if (!showId || bucketMap.size === 0) return null;

  const buckets = [...bucketMap.values()].sort(
    (a, b) => a.rawSeason - b.rawSeason
  );
  if (buckets.some((b) => b.rawSeason >= 1900)) {
    let seq = 1;
    for (const b of buckets) {
      if (b.rawSeason < 1900) {
        b.normSeason = b.rawSeason;
        if (b.normSeason >= seq) seq = b.normSeason + 1;
      } else {
        b.normSeason = seq++;
      }
    }
  }

  const counts = {};
  const seasonSpecs = [];
  for (const b of buckets) {
    counts[String(b.normSeason)] = b.airedEps;
    seasonSpecs.push({
      season: b.normSeason,
      rawSeason: b.rawSeason,
      firstEp: 1,
      lastEp: b.airedEps,
      makeStreamId: (e) => `${provKey}:${showId}:${b.rawSeason}:${e}`,
    });
  }

  return {
    showId,
    counts: sortCountsObject(counts),
    seasonSpecs,
    usedAnibridge,
    source: usedAnibridge ? "anibridge" : "fribb",
  };
}

async function fetchAnimeStructures(
  imdbId,
  tmdbId,
  fribbIndex,
  anibridgeIndex,
  fallbackTotalEps = 0
) {
  if (!fribbIndex) return null;
  const seedPool =
    fribbIndex.byImdb.get(imdbId) ||
    (tmdbId ? fribbIndex.byTmdbTv.get(String(tmdbId)) : null) ||
    null;
  if (!seedPool || seedPool.length === 0) return null;

  const seen = new Set();
  const entries = [];
  const addEntry = (r) => {
    if (!r) return;
    if (r.seasonTvdb === 0) return;
    const key = r.anilistId || r.malId || r.kitsuId;
    if (!key || seen.has(key)) return;
    seen.add(key);
    entries.push(r);
  };

  for (const r of seedPool) addEntry(r);

  if (anibridgeIndex) {
    const extraAlIds = new Set();
    for (const r of [...entries]) {
      const ab = getAnibridgeEntry(r, anibridgeIndex);
      if (ab?.tvdb?.showId && anibridgeIndex.byTvdb.has(ab.tvdb.showId)) {
        for (const alId of anibridgeIndex.byTvdb.get(ab.tvdb.showId)) {
          extraAlIds.add(alId);
        }
      }
    }
    for (const alId of extraAlIds) {
      const fRec = fribbIndex.byAnilist.get(String(alId));
      if (fRec) {
        addEntry(fRec);
      } else if (!seen.has(Number(alId))) {
        addEntry({
          type: "TV",
          anilistId: Number(alId),
          malId: null,
          kitsuId: null,
          tvdbId: null,
          seasonTvdb: null,
          seasonTmdb: null,
        });
      }
    }
  }

  if (entries.length === 0) return null;

  entries.sort((a, b) => {
    const abA = getAnibridgeEntry(a, anibridgeIndex);
    const abB = getAnibridgeEntry(b, anibridgeIndex);
    const sa = abA?.tvdb?.tuples?.[0]?.[0] ?? a.seasonTvdb ?? a.seasonTmdb ?? 99999;
    const sb = abB?.tvdb?.tuples?.[0]?.[0] ?? b.seasonTvdb ?? b.seasonTmdb ?? 99999;
    if (sa !== sb) return sa - sb;
    return (a.anilistId || 99999999) - (b.anilistId || 99999999);
  });

  const alIds = entries.map((e) => e.anilistId).filter(Boolean);
  const alMap = await fetchBatchedAniListAired(alIds);

  const airedEntries = [];
  for (const ent of entries) {
    const al = ent.anilistId ? alMap.get(ent.anilistId) : null;
    if (al?.status === "NOT_YET_RELEASED") continue;

    let airedEps = 0;
    if (al?.status === "RELEASING" && al.nextEp > 1) {
      airedEps = al.nextEp - 1;
    } else if (al?.episodes > 0) {
      airedEps = al.episodes;
    } else if (al?.status === "RELEASING") {
      const ab = getAnibridgeEntry(ent, anibridgeIndex);
      const tuples = ab?.tvdb?.tuples || ab?.tmdb?.tuples || [];
      let maxTupleEp = 0;
      for (const [, startEp, endEp] of tuples) {
        maxTupleEp = Math.max(maxTupleEp, endEp > 0 ? endEp : startEp);
      }
      if (entries.length === 1 && fallbackTotalEps > 0) {
        airedEps = Math.max(fallbackTotalEps, maxTupleEp);
      } else if (maxTupleEp > 0) {
        airedEps = maxTupleEp;
      }
    }

    if (airedEps < 1) continue;
    airedEntries.push({ ...ent, airedEps });
  }
  if (airedEntries.length === 0) return null;

  const fallbackTvdbId = airedEntries.find((e) => e.tvdbId)?.tvdbId || null;
  const tvdbStruct = buildProviderStructureFromAnime(
    airedEntries,
    "tvdb",
    anibridgeIndex,
    fallbackTvdbId
  );
  const tmdbStruct = buildProviderStructureFromAnime(
    airedEntries,
    "tmdb",
    anibridgeIndex,
    tmdbId ? String(tmdbId) : null
  );

  let kitsuStruct = null;
  const kitsuEntries = airedEntries.filter((e) => e.kitsuId);
  if (kitsuEntries.length > 0) {
    const counts = {};
    const seasonSpecs = [];
    for (let i = 0; i < kitsuEntries.length; i++) {
      const idx = i + 1;
      const ent = kitsuEntries[i];
      counts[String(idx)] = ent.airedEps;
      seasonSpecs.push({
        season: idx,
        rawSeason: idx,
        firstEp: 1,
        lastEp: ent.airedEps,
        makeStreamId: (e) => `kitsu:${ent.kitsuId}:${e}`,
      });
    }
    kitsuStruct = {
      counts: sortCountsObject(counts),
      seasonSpecs,
      fullCoverage: kitsuEntries.length === airedEntries.length,
    };
  }

  return {
    isAnime: true,
    tvdbId: tvdbStruct?.showId || fallbackTvdbId || null,
    tvdb: tvdbStruct,
    tmdb: tmdbStruct,
    kitsu: kitsuStruct,
  };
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

async function lookupUnifiedImdbEntry(imdbId, imdbShardSize) {
  const num = parseImdbNumeric(imdbId);
  if (num == null) return null;
  const sk = shardKeyForNumeric(num, imdbShardSize);
  const shard = await readJson(
    path.join(ROOT_DIR, "data", "imdb", `${sk}.json`),
    {}
  );
  return shard?.[imdbId] || null;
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

/**
 * Queries ordered stream ID candidates with 1 transient retry per candidate.
 * Stops immediately as soon as a candidate returns streams with detected audio languages;
 * falls back to the next allowed ID only when 0 streams or 0 language tags are found.
 */
async function probeStreamCandidates({
  candidates,
  mediaType,
  baseUrl,
  timeoutMs,
  delayMs,
  shouldStop,
  onRequest,
  hasPriorRequest,
  logContext = "",
  verbose = false,
}) {
  let bestOk = null;
  let lastRes = null;
  let reqCount = 0;

  for (let i = 0; i < candidates.length; i++) {
    const cand = candidates[i];
    if (!cand?.streamId) continue;

    if (shouldStop && shouldStop()) {
      return { ok: false, aborted: true, reqCount, lastRes };
    }
    if ((hasPriorRequest || reqCount > 0) && delayMs > 0) {
      await sleep(delayMs);
    }
    reqCount++;
    if (onRequest) onRequest();

    let res = await fetchSingleStream(baseUrl, mediaType, cand.streamId, timeoutMs);

    // Retry once on transient timeout / 5xx before falling back
    if (!res.ok && !res.rateLimit && !(shouldStop && shouldStop())) {
      if (verbose) {
        console.log(
          `[AIO] ${logContext}${cand.label} ${cand.streamId} -> transient error (status=${res.status}), retrying once...`
        );
      }
      await sleep(Math.max(2500, delayMs));
      if (shouldStop && shouldStop()) {
        return { ok: false, aborted: true, reqCount, lastRes: res };
      }
      reqCount++;
      if (onRequest) onRequest();
      res = await fetchSingleStream(baseUrl, mediaType, cand.streamId, timeoutMs);
    }

    lastRes = res;

    if (res.rateLimit) {
      return { ok: false, rateLimited: true, reqCount, lastRes: res };
    }

    if (!res.ok) {
      if (verbose) {
        console.log(
          `[AIO] ${logContext}${cand.label} ${cand.streamId} -> FAILED (status=${res.status})${
            i + 1 < candidates.length ? ", trying fallback..." : ""
          }`
        );
      }
      continue;
    }

    const isFallback = i > 0;
    if (verbose) {
      console.log(
        `[AIO] ${logContext}${isFallback ? "fallback:" : ""}${cand.label} ${
          cand.streamId
        } -> (streams=${res.streamCount}) [${res.langs.join(", ")}]`
      );
    }

    if (res.streamCount > 0 && res.langs.length > 0) {
      return {
        ok: true,
        langs: res.langs,
        streamCount: res.streamCount,
        usedPrefix: cand.label,
        reqCount,
        lastRes: res,
      };
    }

    if (!bestOk || res.streamCount > bestOk.streamCount) {
      bestOk = {
        ok: true,
        langs: res.langs,
        streamCount: res.streamCount,
        usedPrefix: cand.label,
        reqCount,
        lastRes: res,
      };
    }
  }

  if (bestOk) {
    return { ...bestOk, reqCount, lastRes };
  }

  return {
    ok: false,
    rateLimited: Boolean(lastRes?.rateLimit),
    reqCount,
    lastRes,
  };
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

function sortEpisodeMap(obj) {
  const sorted = {};
  for (const k of Object.keys(obj || {}).sort((a, b) => {
    const [sa, ea] = a.split(":").map(Number);
    const [sb, eb] = b.split(":").map(Number);
    return sa - sb || ea - eb;
  })) {
    sorted[k] = obj[k];
  }
  return sorted;
}

function mergeEpisodeMaps(existingEps, freshEps, replacedSeasons, replaceAll = false) {
  if (replaceAll) {
    return sortEpisodeMap(freshEps || {});
  }
  const out = {};
  for (const [k, v] of Object.entries(existingEps || {})) {
    const s = Number(String(k).split(":")[0]);
    if (replacedSeasons && replacedSeasons.has(s)) continue;
    out[k] = v;
  }
  for (const [k, v] of Object.entries(freshEps || {})) {
    out[k] = v;
  }
  return sortEpisodeMap(out);
}

function collectAllLangsFromRecord(epsObj, fmtsObj) {
  const union = new Set();
  for (const arr of Object.values(epsObj || {})) {
    for (const l of arr || []) union.add(l);
  }
  for (const f of Object.values(fmtsObj || {})) {
    if (!f || typeof f !== "object") continue;
    if (f.eps) {
      for (const arr of Object.values(f.eps)) {
        for (const l of arr || []) union.add(l);
      }
    }
    if (f.cut) {
      for (const [lang, cutoff] of Object.entries(f.cut)) {
        if (Number(cutoff) >= 1) union.add(lang);
      }
    }
  }
  return [...union].sort();
}

/**
 * Unified season prober with true per-episode fallback & binary search:
 * - Full per-season crawl when seasonSpecs.length <= seasonCap (or seasonCap === 0)
 * - Binary search across Seasons 1..N when seasonSpecs.length > seasonCap
 */
async function probeSeasonSpecsWithFallback({
  formatLabel,
  seasonSpecs,
  getCandidatesForEp,
  seasonCap,
  binarySearchLangs,
  baseUrl,
  timeoutMs,
  delayMs,
  shouldStop,
  onRequest,
  verbose = false,
}) {
  const epsOut = {};
  const probedCache = new Map();
  let totalReqs = 0;
  let lastRes = null;
  let anyDetectedLangs = false;

  const probeSpecAt = async (idx) => {
    if (probedCache.has(idx)) return probedCache.get(idx);
    const spec = seasonSpecs[idx];
    const epNums = Array.isArray(spec.explicitEps)
      ? spec.explicitEps
      : spec.lastEp != null && spec.lastEp !== spec.firstEp
      ? [spec.firstEp, spec.lastEp]
      : [spec.firstEp];

    const epLangSets = [];
    let seasonStreams = 0;

    for (const epNum of epNums) {
      const candidates = getCandidatesForEp(spec, epNum);
      if (!candidates || candidates.length === 0) {
        epLangSets.push(new Set());
        continue;
      }

      const storeKey = `${spec.season}:${epNum}`;
      const epRes = await probeStreamCandidates({
        candidates,
        mediaType: "tv",
        baseUrl,
        timeoutMs,
        delayMs,
        shouldStop,
        onRequest,
        hasPriorRequest: totalReqs > 0,
        logContext: `${formatLabel} key=${storeKey} `,
        verbose,
      });

      totalReqs += epRes.reqCount || 0;
      if (epRes.lastRes) lastRes = epRes.lastRes;

      if (!epRes.ok) {
        return {
          ok: false,
          rateLimited: Boolean(epRes.rateLimited),
          lastRes: epRes.lastRes || lastRes,
        };
      }

      epsOut[storeKey] = epRes.langs;
      if (epRes.langs.length > 0) anyDetectedLangs = true;
      seasonStreams += epRes.streamCount;
      epLangSets.push(new Set(epRes.langs));
    }

    let common = new Set();
    if (epLangSets.length > 0) {
      common = new Set(epLangSets[0]);
      for (let i = 1; i < epLangSets.length && common.size > 0; i++) {
        for (const l of [...common]) {
          if (!epLangSets[i].has(l)) common.delete(l);
        }
      }
    }

    const result = {
      ok: true,
      season: spec.season,
      langs: common,
      streamCount: seasonStreams,
    };
    probedCache.set(idx, result);
    return result;
  };

  if (!Array.isArray(seasonSpecs) || seasonSpecs.length === 0) {
    return {
      ok: true,
      eps: {},
      cut: null,
      anyDetectedLangs: false,
      lastRes,
    };
  }

  const useBinarySearch = seasonCap > 0 && seasonSpecs.length > seasonCap;

  if (!useBinarySearch) {
    let consecutiveEmpty = 0;
    for (let i = 0; i < seasonSpecs.length; i++) {
      const r = await probeSpecAt(i);
      if (!r.ok) {
        return {
          ok: false,
          rateLimited: Boolean(r.rateLimited),
          eps: sortEpisodeMap(epsOut),
          cut: null,
          anyDetectedLangs,
          lastRes: r.lastRes || lastRes,
        };
      }
      if (r.streamCount === 0) {
        consecutiveEmpty++;
        if (consecutiveEmpty >= 2) break;
      } else {
        consecutiveEmpty = 0;
      }
    }
    return {
      ok: true,
      eps: sortEpisodeMap(epsOut),
      cut: null,
      anyDetectedLangs,
      lastRes,
    };
  }

  // Binary search mode (> seasonCap seasons)
  const N = seasonSpecs.length;
  if (verbose) {
    console.log(
      `[AIO] ${formatLabel} has ${N} seasons (> ${seasonCap}) -> binary-searching [${binarySearchLangs.join(", ")}]`
    );
  }

  const firstRes = await probeSpecAt(0);
  if (!firstRes.ok) {
    return {
      ok: false,
      rateLimited: Boolean(firstRes.rateLimited),
      eps: sortEpisodeMap(epsOut),
      cut: null,
      anyDetectedLangs,
      lastRes: firstRes.lastRes || lastRes,
    };
  }

  const lastSeasonRes = await probeSpecAt(N - 1);
  if (!lastSeasonRes.ok) {
    return {
      ok: false,
      rateLimited: Boolean(lastSeasonRes.rateLimited),
      eps: sortEpisodeMap(epsOut),
      cut: null,
      anyDetectedLangs,
      lastRes: lastSeasonRes.lastRes || lastRes,
    };
  }

  if (!anyDetectedLangs) {
    if (verbose) {
      console.log(
        `[AIO] ${formatLabel} returned 0 tagged languages -> skipping empty cut`
      );
    }
    return {
      ok: true,
      eps: sortEpisodeMap(epsOut),
      cut: null,
      anyDetectedLangs: false,
      lastRes,
    };
  }

  const cut = {};
  const tentativeFull = [];

  for (const lang of binarySearchLangs) {
    if (!firstRes.langs.has(lang)) {
      cut[lang] = 0;
      continue;
    }
    if (lastSeasonRes.langs.has(lang)) {
      cut[lang] = seasonSpecs[N - 1].season;
      tentativeFull.push(lang);
      continue;
    }

    let lo = 0;
    let hi = N - 1;
    while (hi - lo > 1) {
      const mid = Math.floor((lo + hi) / 2);
      const midRes = await probeSpecAt(mid);
      if (!midRes.ok) {
        return {
          ok: false,
          rateLimited: Boolean(midRes.rateLimited),
          eps: sortEpisodeMap(epsOut),
          cut: null,
          anyDetectedLangs,
          lastRes: midRes.lastRes || lastRes,
        };
      }
      if (midRes.langs.has(lang)) {
        lo = mid;
      } else {
        hi = mid;
      }
    }
    cut[lang] = seasonSpecs[lo].season;
  }

  for (const lang of tentativeFull) {
    let earliestFailIdx = -1;
    for (const [idx, resObj] of probedCache.entries()) {
      if (idx > 0 && idx < N - 1 && !resObj.langs.has(lang)) {
        if (earliestFailIdx === -1 || idx < earliestFailIdx) {
          earliestFailIdx = idx;
        }
      }
    }
    if (earliestFailIdx !== -1) {
      let lo = 0;
      let hi = earliestFailIdx;
      while (hi - lo > 1) {
        const mid = Math.floor((lo + hi) / 2);
        const midRes = await probeSpecAt(mid);
        if (!midRes.ok) {
          return {
            ok: false,
            rateLimited: Boolean(midRes.rateLimited),
            eps: sortEpisodeMap(epsOut),
            cut: null,
            anyDetectedLangs,
            lastRes: midRes.lastRes || lastRes,
          };
        }
        if (midRes.langs.has(lang)) lo = mid;
        else hi = mid;
      }
      cut[lang] = seasonSpecs[lo].season;
    }
  }

  if (verbose) {
    console.log(`[AIO] ${formatLabel} binary-search cut=${JSON.stringify(cut)}`);
  }

  return {
    ok: true,
    eps: sortEpisodeMap(epsOut),
    cut,
    anyDetectedLangs,
    lastRes,
  };
}

/**
 * Per-Type Clean Probe Orchestrator:
 * - Anime:  TVDB primary -> Kitsu fallback (IMDb excluded when TVDB/Kitsu exist)
 * - Series: TVDB primary -> IMDb fallback -> TMDB fallback (Kitsu excluded)
 * Saves official counts (`n`) across all available orderings without re-probing 4x.
 */
async function probeSeriesSmart({
  item,
  baseUrl,
  supportedPrefixes,
  fribbIndex,
  anibridgeIndex,
  useAllSeasons,
  explicitGroups,
  seasonCap,
  binarySearchLangs,
  skipSerials,
  timeoutMs,
  delayMs,
  shouldStop,
  onRequest,
  verbose = false,
}) {
  // 1. Gather official metadata structures in parallel
  const [imdbMeta, tmdbMeta] = await Promise.all([
    useAllSeasons
      ? fetchSeriesMetaAndProbes(item.imdbId, skipSerials)
      : Promise.resolve({
          skip: false,
          noAiredEpisodes: false,
          counts: {},
          seasonSpecs: explicitGroups.map((g) => ({
            ...g,
            makeStreamId: (e) => `${item.imdbId}:${g.season}:${e}`,
          })),
        }),
    useAllSeasons ? fetchTmdbSeriesMeta(item.tmdb) : Promise.resolve(null),
  ]);

  if (imdbMeta.skip) {
    return { skip: true, reason: imdbMeta.reason };
  }

  const fallbackTotalEps = sumCountsObject(imdbMeta.counts);
  const animeStructs = await fetchAnimeStructures(
    item.imdbId,
    item.tmdb,
    fribbIndex,
    anibridgeIndex,
    fallbackTotalEps
  );
  const isAnime = Boolean(animeStructs?.isAnime);

  // Resolve official TVDB ID (Anime mapping -> TMDB external_ids -> TVDB v4 remoteid search)
  let tvdbId = animeStructs?.tvdbId || tmdbMeta?.tvdbId || null;
  if (!tvdbId && (process.env.TVDB_API_KEY || "").trim()) {
    tvdbId = await findTvdbIdByImdb(item.imdbId);
  }

  // Prefer official TVDB v4 API season/episode list whenever TVDB_API_KEY is available
  let officialTvdb = null;
  if (useAllSeasons && tvdbId && (process.env.TVDB_API_KEY || "").trim()) {
    officialTvdb = await fetchTvdbV4SeriesMeta(tvdbId);
  }

  const effectiveTvdb = officialTvdb || animeStructs?.tvdb || null;
  const effectiveTmdb = tmdbMeta || animeStructs?.tmdb || null;
  const effectiveKitsu = isAnime ? animeStructs?.kitsu || null : null;

  // Guard legacy Fribb-only collapse if neither TVDB v4 nor AniBridge mapped this anime
  let usableTvdb = effectiveTvdb;
  if (usableTvdb && usableTvdb.source === "fribb") {
    const tvdbSeasonCount = Object.keys(usableTvdb.counts || {}).length;
    const maxTvdbEps = Math.max(0, ...Object.values(usableTvdb.counts || {}));
    const imdbSeasonCount = Object.keys(imdbMeta.counts || {}).length;
    const tmdbSeasonCount = Object.keys(effectiveTmdb?.counts || {}).length;
    if (
      maxTvdbEps > 60 &&
      (imdbSeasonCount > tvdbSeasonCount || tmdbSeasonCount > tvdbSeasonCount)
    ) {
      usableTvdb = null;
    }
  }

  const tvdbSpecsAbs = usableTvdb ? attachAbsOffsets(usableTvdb.seasonSpecs) : null;
  const imdbSpecsAbs =
    imdbMeta.seasonSpecs?.length > 0
      ? attachAbsOffsets(imdbMeta.seasonSpecs)
      : null;
  const tmdbSpecsAbs = effectiveTmdb
    ? attachAbsOffsets(effectiveTmdb.seasonSpecs)
    : null;
  const kitsuSpecsAbs = effectiveKitsu
    ? attachAbsOffsets(effectiveKitsu.seasonSpecs)
    : null;

  if (useAllSeasons && imdbMeta.noAiredEpisodes && !tvdbSpecsAbs && !tmdbSpecsAbs) {
    return {
      skip: false,
      itemOk: true,
      primaryFormat: "imdb",
      epsFound: {},
      replaceAllEps: true,
      replacedSeasons: new Set(),
      fmts: null,
      lastRes: null,
    };
  }

  // 2. Choose primary structure & per-episode fallback candidate builder by media type
  let primaryFormat = "imdb";
  let primarySpecsAbs = imdbSpecsAbs || [];

  if (useAllSeasons) {
    if (isAnime) {
      if (tvdbSpecsAbs && tvdbSpecsAbs.length > 0 && supportedPrefixes.has("tvdb")) {
        primaryFormat = "tvdb";
        primarySpecsAbs = tvdbSpecsAbs;
      } else if (
        kitsuSpecsAbs &&
        kitsuSpecsAbs.length > 0 &&
        supportedPrefixes.has("kitsu")
      ) {
        primaryFormat = "kitsu";
        primarySpecsAbs = kitsuSpecsAbs;
      } else if (tvdbSpecsAbs && tvdbSpecsAbs.length > 0) {
        primaryFormat = "tvdb";
        primarySpecsAbs = tvdbSpecsAbs;
      } else {
        primaryFormat = "imdb";
        primarySpecsAbs = imdbSpecsAbs || [];
      }
    } else {
      // Non-Anime Series: TVDB primary when official TVDB structure is available, else IMDb
      if (tvdbSpecsAbs && tvdbSpecsAbs.length > 0 && supportedPrefixes.has("tvdb")) {
        primaryFormat = "tvdb";
        primarySpecsAbs = tvdbSpecsAbs;
      } else {
        primaryFormat = "imdb";
        primarySpecsAbs = imdbSpecsAbs || [];
      }
    }
  }

  if (verbose) {
    console.log(
      `[AIO] ${item.imdbId} kind=${isAnime ? "anime" : "series"} primaryFormat=${primaryFormat} tvdbId=${
        tvdbId || "none"
      }(${usableTvdb?.source || "none"}) seasons=${primarySpecsAbs.length}`
    );
  }

  const getCandidatesForEp = (spec, epNum) => {
    const absEp = spec.absStart + (epNum - 1);
    const candidates = [];
    const seenIds = new Set();
    const push = (label, streamId) => {
      if (!streamId || seenIds.has(streamId)) return;
      seenIds.add(streamId);
      candidates.push({ label, streamId });
    };

    if (isAnime) {
      // ANIME: TVDB primary -> Kitsu fallback (IMDb excluded whenever TVDB or Kitsu exists)
      if (supportedPrefixes.has("tvdb")) {
        const tvdbStream =
          primaryFormat === "tvdb"
            ? spec.makeStreamId(epNum)
            : mapAbsToStreamId(tvdbSpecsAbs, absEp);
        if (tvdbStream) push("tvdb", tvdbStream);
      }
      if (supportedPrefixes.has("kitsu")) {
        const kitsuStream =
          primaryFormat === "kitsu"
            ? spec.makeStreamId(epNum)
            : mapAbsToStreamId(kitsuSpecsAbs, absEp);
        if (kitsuStream) push("kitsu", kitsuStream);
      }
      // Last-resort safety net ONLY if an obscure anime has neither TVDB nor Kitsu mapping
      if (candidates.length === 0 && supportedPrefixes.has("tt")) {
        const imdbStream =
          primaryFormat === "imdb"
            ? spec.makeStreamId(epNum)
            : mapAbsToStreamId(imdbSpecsAbs, absEp) ||
              `${item.imdbId}:${spec.season}:${epNum}`;
        push("imdb", imdbStream);
      }
      return candidates;
    }

    // NON-ANIME TV SERIES: TVDB primary -> IMDb fallback -> TMDB fallback (Kitsu excluded)
    if (supportedPrefixes.has("tvdb")) {
      const tvdbStream =
        primaryFormat === "tvdb"
          ? spec.makeStreamId(epNum)
          : tvdbSpecsAbs
          ? mapAbsToStreamId(tvdbSpecsAbs, absEp)
          : tvdbId
          ? `tvdb:${tvdbId}:${spec.rawSeason}:${epNum}`
          : null;
      if (tvdbStream) push("tvdb", tvdbStream);
    }
    if (supportedPrefixes.has("tt")) {
      const imdbStream =
        primaryFormat === "imdb"
          ? spec.makeStreamId(epNum)
          : mapAbsToStreamId(imdbSpecsAbs, absEp) ||
            `${item.imdbId}:${spec.season}:${epNum}`;
      if (imdbStream) push("imdb", imdbStream);
    }
    if (supportedPrefixes.has("tmdb")) {
      const tmdbStream =
        mapAbsToStreamId(tmdbSpecsAbs, absEp) ||
        (item.tmdb ? `tmdb:${item.tmdb}:${spec.season}:${epNum}` : null);
      if (tmdbStream) push("tmdb", tmdbStream);
    }
    return candidates;
  };

  // 3. Execute single clean crawl with per-episode fallback
  const probeRes = await probeSeasonSpecsWithFallback({
    formatLabel: primaryFormat,
    seasonSpecs: primarySpecsAbs,
    getCandidatesForEp,
    seasonCap: useAllSeasons ? seasonCap : 0,
    binarySearchLangs,
    baseUrl,
    timeoutMs,
    delayMs,
    shouldStop,
    onRequest,
    verbose,
  });

  if (!probeRes.ok) {
    return { skip: false, itemOk: false, lastRes: probeRes.lastRes };
  }

  // 4. Pack official counts + verified probe results cleanly into `fmts`
  if (!useAllSeasons) {
    return {
      skip: false,
      itemOk: true,
      primaryFormat: "imdb",
      epsFound: probeRes.eps,
      replaceAllEps: false,
      replacedSeasons: new Set(primarySpecsAbs.map((s) => s.season)),
      fmts: null,
      lastRes: probeRes.lastRes,
    };
  }

  const countsByFmt = {
    tvdb: usableTvdb?.counts || null,
    imdb: Object.keys(imdbMeta.counts || {}).length > 0 ? imdbMeta.counts : null,
    tmdb: effectiveTmdb?.counts || null,
    kitsu: effectiveKitsu?.counts || null,
  };

  const fmts = {};
  const primaryCounts = countsByFmt[primaryFormat];

  // Primary format holds the verified probe data (`eps` and/or binary-search `cut`)
  const primaryEntry = {};
  if (primaryCounts && Object.keys(primaryCounts).length > 0) {
    primaryEntry.n = primaryCounts;
  }
  if (primaryFormat !== "imdb" && Object.keys(probeRes.eps || {}).length > 0) {
    primaryEntry.eps = probeRes.eps;
  }
  if (probeRes.cut && Object.keys(probeRes.cut).length > 0) {
    primaryEntry.cut = probeRes.cut;
  }
  if (Object.keys(primaryEntry).length > 0) {
    fmts[primaryFormat] = primaryEntry;
  }

  // Record other formats' official season/episode counts (referencing primary when identical)
  const secondaryOrder = isAnime
    ? ["tvdb", "tmdb", "kitsu", "imdb"]
    : ["tvdb", "imdb", "tmdb"];

  for (const fmt of secondaryOrder) {
    if (fmt === primaryFormat) continue;
    const c = countsByFmt[fmt];
    if (!c || Object.keys(c).length === 0) continue;

    if (primaryCounts && countsEqual(c, primaryCounts)) {
      fmts[fmt] = { same: primaryFormat };
    } else {
      fmts[fmt] = { n: c };
    }
  }

  return {
    skip: false,
    itemOk: true,
    primaryFormat,
    // Keep top-level `eps` ONLY when IMDb is primary; wipes legacy polluted IMDb eps on anime
    epsFound: primaryFormat === "imdb" ? probeRes.eps : {},
    replaceAllEps: true,
    replacedSeasons: new Set(primarySpecsAbs.map((s) => s.season)),
    fmts: Object.keys(fmts).length > 0 ? fmts : null,
    lastRes: probeRes.lastRes,
  };
}

async function probeMovieSmart({
  item,
  baseUrl,
  supportedPrefixes,
  timeoutMs,
  delayMs,
  shouldStop,
  onRequest,
  verbose = false,
}) {
  // MOVIES: IMDb primary -> TMDB fallback (excludes TVDB and Kitsu)
  const candidates = [];
  if (supportedPrefixes.has("tt") && item.imdbId) {
    candidates.push({ label: "imdb", streamId: item.imdbId });
  }
  if (supportedPrefixes.has("tmdb") && item.tmdb) {
    candidates.push({ label: "tmdb", streamId: `tmdb:${item.tmdb}` });
  }
  if (candidates.length === 0 && item.imdbId) {
    candidates.push({ label: "imdb", streamId: item.imdbId });
  }

  return probeStreamCandidates({
    candidates,
    mediaType: "movie",
    baseUrl,
    timeoutMs,
    delayMs,
    shouldStop,
    onRequest,
    hasPriorRequest: false,
    logContext: `movie ${item.imdbId} `,
    verbose,
  });
}

async function runSingleTitleMode(
  baseUrl,
  args,
  cfg,
  aioStore,
  checkedStore,
  todayEpochDay,
  supportedPrefixes,
  fribbIndex,
  anibridgeIndex,
  binarySearchLangs,
  imdbShardSize
) {
  const imdbId = normalizeImdbId(args.imdb);
  if (!imdbId) throw new Error(`Invalid --imdb value: ${args.imdb}`);

  const aioCfg = cfg.aiostreams || {};
  const unified = await lookupUnifiedImdbEntry(imdbId, imdbShardSize);
  const type =
    String(args.type || unified?.type || "tv").toLowerCase() === "movie"
      ? "movie"
      : "tv";
  const tmdbId = args.tmdb
    ? Number(args.tmdb)
    : unified?.tmdb
    ? Number(unified.tmdb)
    : null;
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

  if (type === "movie") {
    const res = await probeMovieSmart({
      item: { imdbId, tmdb: tmdbId, type: "movie" },
      baseUrl,
      supportedPrefixes,
      timeoutMs,
      delayMs,
      verbose: true,
    });
    if (!res.ok) throw new Error(`HTTP ${res.lastRes?.status || 0} fetching ${imdbId}`);
    const record = { type: "movie", langs: [...new Set(res.langs)].sort() };
    checkedStore.setDay(imdbId, todayEpochDay);
    await aioStore.setByImdbId(imdbId, record);
    await aioStore.flush();
    await checkedStore.flush();
    console.log(`[AIO] Saved ${imdbId}:`, JSON.stringify(record));
    return;
  }

  const probeRes = await probeSeriesSmart({
    item: { imdbId, tmdb: tmdbId, type: "tv" },
    baseUrl,
    supportedPrefixes,
    fribbIndex,
    anibridgeIndex,
    useAllSeasons: allSeasons,
    explicitGroups: groupExplicitProbes(parseExplicitEpisodeSpecs(args, cfg)),
    seasonCap,
    binarySearchLangs,
    skipSerials: false,
    timeoutMs,
    delayMs,
    verbose: true,
  });

  if (!probeRes.itemOk) {
    throw new Error(
      `Failed probing ${imdbId}: HTTP ${probeRes.lastRes?.status || 0}`
    );
  }

  const epsMap = mergeEpisodeMaps(
    existing?.eps,
    probeRes.epsFound,
    probeRes.replacedSeasons,
    probeRes.replaceAllEps
  );
  const fmts = probeRes.fmts || existing?.fmts || null;
  const finalLangs = collectAllLangsFromRecord(epsMap, fmts);

  const record = {
    type: "tv",
    langs: finalLangs,
  };
  if (Object.keys(epsMap).length > 0) record.eps = epsMap;
  if (fmts && Object.keys(fmts).length > 0) record.fmts = fmts;

  checkedStore.setDay(imdbId, todayEpochDay);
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
  const binarySearchLangs = parseBinarySearchLangs(args, cfg);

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

  const [supportedPrefixes, fribbIndex, anibridgeIndex, tvdbTok] =
    await Promise.all([
      detectAioSupportedPrefixes(baseUrl),
      loadFribbAnimeIndex(),
      loadAnibridgeIndex(),
      getTvdbV4Token(),
    ]);

  console.log(
    `[AIO] manifest prefixes=[${[...supportedPrefixes].join(", ")}] tmdbAuth=${Boolean(
      getTmdbAuth()
    )} tvdbAuth=${Boolean(tvdbTok)} fribbAnimeImdb=${
      fribbIndex.byImdb.size
    } anibridgeAnilist=${anibridgeIndex.byAnilist.size} bsLangs=[${binarySearchLangs.join(
      ","
    )}]`
  );

  if (args.imdb) {
    await checkedStore.loadAll();
    await runSingleTitleMode(
      baseUrl,
      args,
      cfg,
      aioStore,
      checkedStore,
      todayEpochDay,
      supportedPrefixes,
      fribbIndex,
      anibridgeIndex,
      binarySearchLangs,
      imdbShardSize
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

  const rawHotDays =
    args["hot-days"] !== undefined && args["hot-days"] !== ""
      ? Number(args["hot-days"])
      : Number(aioCfg.hotRefreshDays ?? 14);
  const hotRefreshDays = Number.isFinite(rawHotDays)
    ? Math.max(0, rawHotDays)
    : 14;

  const rawHotTop =
    args["hot-top"] !== undefined && args["hot-top"] !== ""
      ? Number(args["hot-top"])
      : Number(aioCfg.hotTopTitles ?? 3000);
  const hotTopCap = Number.isFinite(rawHotTop) ? Math.max(0, rawHotTop) : 3000;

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
  let hotStaleCount = 0;

  if (mode === "seed") {
    queue = scoped.filter((it) => it.lastDay === 0);
    initialUnchecked = queue.length;
  } else {
    const unchecked = [];
    const hotStale = [];
    const coldStale = [];

    for (let idx = 0; idx < scoped.length; idx++) {
      const it = scoped[idx];
      if (it.lastDay === 0) {
        unchecked.push(it);
      } else if (todayEpochDay - it.lastDay >= hotRefreshDays) {
        if (hotRefreshDays === 0 || (hotTopCap > 0 && idx < hotTopCap)) {
          hotStale.push(it);
        } else {
          coldStale.push(it);
        }
      }
    }

    if (hotRefreshDays === 0) {
      hotStale.sort((a, b) => b.pop - a.pop || a.lastDay - b.lastDay);
    } else {
      hotStale.sort((a, b) => a.lastDay - b.lastDay || b.pop - a.pop);
    }
    coldStale.sort((a, b) => a.lastDay - b.lastDay || b.pop - a.pop);

    hotStaleCount = hotStale.length;
    initialUnchecked = unchecked.length;
    queue = [...hotStale, ...unchecked, ...coldStale];
  }

  const targetSlice = queue.slice(0, batchLimit);
  const probeLabel = useAllSeasons
    ? seasonCap > 0
      ? `per-type-fallback(<= ${seasonCap}, >${seasonCap}=binary-search)`
      : "per-type-fallback(unlimited)"
    : explicitGroups
        .flatMap((g) => g.explicitEps.map((e) => `${g.season}:${e}`))
        .join(",");
  console.log(
    `[AIO] host=${safeOrigin(baseUrl)} mode=${mode} scoped=${scoped.length} hotStale=${hotStaleCount} unchecked=${initialUnchecked} queued=${targetSlice.length} hotDays=${hotRefreshDays} hotTop=${hotTopCap} probes=${probeLabel} skipSerials=${skipSerials} concurrency=${concurrency} delayMs=${delayMs}`
  );

  if (targetSlice.length === 0) {
    await writeJsonPretty(
      path.join(ROOT_DIR, "state", "aio_stream_summary.json"),
      {
        mode,
        host: safeOrigin(baseUrl),
        supportedPrefixes: [...supportedPrefixes],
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

  async function saveResult(
    item,
    langs,
    epsFound,
    replacedSeasons,
    replaceAllEps,
    fmts
  ) {
    if (item.lastDay === 0) newlyCheckedCount++;
    checkedStore.setDay(item.imdbId, todayEpochDay);

    const existing = await aioStore.getByImdbId(item.imdbId);
    const hasFreshEps = Object.keys(epsFound || {}).length > 0;
    const hasFmts = Boolean(fmts && Object.keys(fmts).length > 0);

    if (langs.length > 0 || hasFmts || (existing && hasFreshEps)) {
      const epsObj =
        item.type === "tv" &&
        (saveEpisodes || Object.keys(existing?.eps || {}).length > 0)
          ? mergeEpisodeMaps(
              existing?.eps,
              epsFound,
              replacedSeasons,
              replaceAllEps
            )
          : null;

      const finalFmts = item.type === "tv" ? fmts || existing?.fmts || null : null;

      let finalLangs;
      if (item.type === "tv" && useAllSeasons && (epsObj || finalFmts)) {
        finalLangs = collectAllLangsFromRecord(epsObj, finalFmts);
      } else {
        const merged = new Set(existing?.langs || []);
        for (const l of langs) merged.add(l);
        finalLangs = [...merged].sort();
      }

      if (finalLangs.length > 0) titlesWithLangs++;

      const prevSet = new Set(existing?.langs || []);
      let addedHere = 0;
      for (const l of finalLangs) {
        if (!prevSet.has(l)) addedHere++;
      }
      newLangLinks += addedHere;

      if (
        finalLangs.length > 0 ||
        existing ||
        (epsObj && Object.keys(epsObj).length > 0) ||
        (finalFmts && Object.keys(finalFmts).length > 0)
      ) {
        const rec = {
          type: existing?.type || item.type,
          langs: finalLangs,
        };
        if (epsObj && Object.keys(epsObj).length > 0) {
          rec.eps = epsObj;
        }
        if (finalFmts && Object.keys(finalFmts).length > 0) {
          rec.fmts = finalFmts;
        }
        await aioStore.setByImdbId(item.imdbId, rec);
      }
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

      let itemOk = true;
      let lastRes = null;
      let movieLangs = [];
      let epsFound = {};
      let replacedSeasons = new Set();
      let replaceAllEps = false;
      let fmts = null;

      if (item.type === "movie") {
        const movRes = await probeMovieSmart({
          item,
          baseUrl,
          supportedPrefixes,
          timeoutMs,
          delayMs,
          shouldStop: () =>
            stopRequested || rateLimited || Date.now() >= deadlineMs,
          onRequest: () => {
            seasonRequests++;
          },
          verbose: false,
        });
        lastRes = movRes.lastRes;
        if (movRes.ok) {
          movieLangs = movRes.langs;
        } else {
          itemOk = false;
        }
      } else {
        const probeRes = await probeSeriesSmart({
          item,
          baseUrl,
          supportedPrefixes,
          fribbIndex,
          anibridgeIndex,
          useAllSeasons,
          explicitGroups,
          seasonCap,
          binarySearchLangs,
          skipSerials,
          timeoutMs,
          delayMs,
          shouldStop: () =>
            stopRequested || rateLimited || Date.now() >= deadlineMs,
          onRequest: () => {
            seasonRequests++;
          },
          verbose: false,
        });

        if (probeRes.skip) {
          await enqueueSave(() => markSkippedSerial(item));
          await sleep(150);
          continue;
        }

        itemOk = probeRes.itemOk;
        lastRes = probeRes.lastRes;
        if (itemOk) {
          epsFound = probeRes.epsFound || {};
          replacedSeasons = probeRes.replacedSeasons || new Set();
          replaceAllEps = Boolean(probeRes.replaceAllEps);
          fmts = probeRes.fmts || null;
        }
      }

      if (itemOk) {
        consecutiveErrors = 0;
        okCount++;
        const collected =
          item.type === "movie"
            ? movieLangs
            : collectAllLangsFromRecord(epsFound, fmts);
        await enqueueSave(() =>
          saveResult(
            item,
            collected,
            epsFound,
            replacedSeasons,
            replaceAllEps,
            fmts
          )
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
    supportedPrefixes: [...supportedPrefixes],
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
