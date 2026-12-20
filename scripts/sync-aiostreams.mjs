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
const ANILIST_GRAPHQL_URL = "https://graphql.anilist.co";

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

function pickFirstAndLatest(list) {
  if (!Array.isArray(list) || list.length === 0) return [];
  if (list.length === 1) return [list[0]];
  return [list[0], list[list.length - 1]];
}

// --- Format 1: IMDb / Cinemeta ---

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
    noAiredEpisodes: false,
    sampledFirstLatest: false,
    totalSeasons: 1,
    counts: {},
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
        return { skip: true, reason: blocked, counts: {}, seasonGroups: [] };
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

      // Skip undated placeholder episodes (e.g. leaked/TBA future seasons) when show has dated episodes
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
        sampledFirstLatest: false,
        totalSeasons: 0,
        counts: {},
        seasonGroups: [],
      };
    }

    // Skip daily soap operas / TV serials (100+ episodes in one season, non-anime)
    if (skipSerials && !isAnimation) {
      const maxEpsInSeason = Math.max(...seasonEpCount.values());
      if (maxEpsInSeason >= 100) {
        return { skip: true, reason: "daily-serial", counts: {}, seasonGroups: [] };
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

    if (seasonCap > 0 && seasons.length > seasonCap) {
      const targetSeasons = pickFirstAndLatest(seasons);
      const counts = {};
      for (const s of targetSeasons) {
        counts[String(s)] = seasonLastEp.get(s);
      }
      return {
        skip: false,
        noAiredEpisodes: false,
        sampledFirstLatest: true,
        totalSeasons: seasons.length,
        counts,
        seasonGroups: buildGroups(targetSeasons),
      };
    }

    const counts = {};
    for (const s of seasons) {
      counts[String(s)] = seasonLastEp.get(s);
    }

    return {
      skip: false,
      noAiredEpisodes: false,
      sampledFirstLatest: false,
      totalSeasons: seasons.length,
      counts,
      seasonGroups: buildGroups(seasons),
    };
  } catch {
    return fallback;
  }
}

// --- Format 2: TMDB (uses existing TMDB_ACCESS_TOKEN / TMDB_API_KEY) ---

async function fetchTmdbSeriesMeta(tmdbId, seasonCap = 20) {
  if (!tmdbId || !getTmdbAuth()) return null;
  try {
    const res = await tmdbFetchJson(`/tv/${encodeURIComponent(tmdbId)}`, {}, 8000);
    const data = res?.data;
    if (!data || !Array.isArray(data.seasons)) return null;

    const nowMs = Date.now();
    const lastAiredS = Number(data.last_episode_to_air?.season_number || 0);
    const lastAiredE = Number(data.last_episode_to_air?.episode_number || 0);

    const counts = {};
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
      }
    }

    const seasons = Object.keys(counts)
      .map(Number)
      .sort((a, b) => a - b);
    if (seasons.length === 0) return null;

    const targetSeasons =
      seasonCap > 0 && seasons.length > seasonCap
        ? pickFirstAndLatest(seasons)
        : seasons;

    const finalCounts = {};
    const probes = [];
    for (const s of targetSeasons) {
      const last = counts[String(s)];
      finalCounts[String(s)] = last;
      probes.push({
        storeKey: `${s}:1`,
        streamId: `tmdb:${tmdbId}:${s}:1`,
      });
      if (last > 1) {
        probes.push({
          storeKey: `${s}:${last}`,
          streamId: `tmdb:${tmdbId}:${s}:${last}`,
        });
      }
    }

    return {
      counts: finalCounts,
      totalSeasons: seasons.length,
      probes,
    };
  } catch {
    return null;
  }
}

// --- Format 3 & 4: TVDB + Kitsu for Anime (Free via Fribb + AniList, no TVDB key) ---

async function loadFribbAnimeIndex() {
  const byImdb = new Map();
  const byTmdbTv = new Map();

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
    if (!res.ok) return { byImdb, byTmdbTv };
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
    }
  } catch (err) {
    console.warn("[AIO] Fribb anime index load warning:", err.message);
  }

  return { byImdb, byTmdbTv };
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

async function fetchAnimeFribbStructures(
  imdbId,
  tmdbId,
  fribbIndex,
  seasonCap = 20
) {
  if (!fribbIndex) return null;
  const rawPool =
    fribbIndex.byImdb.get(imdbId) ||
    (tmdbId ? fribbIndex.byTmdbTv.get(String(tmdbId)) : null) ||
    null;
  if (!rawPool || rawPool.length === 0) return null;

  const seen = new Set();
  const entries = [];
  for (const r of rawPool) {
    if (r.seasonTvdb === 0) continue;
    const key = r.anilistId || r.malId || r.kitsuId;
    if (!key || seen.has(key)) continue;
    seen.add(key);
    entries.push(r);
  }
  if (entries.length === 0) return null;

  entries.sort((a, b) => {
    const sa = a.seasonTvdb ?? a.seasonTmdb ?? 99999;
    const sb = b.seasonTvdb ?? b.seasonTmdb ?? 99999;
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
    }
    if (airedEps < 1) continue;

    airedEntries.push({ ...ent, airedEps });
  }
  if (airedEntries.length === 0) return null;

  // 1) Build TVDB season structure
  const tvdbId = airedEntries.find((e) => e.tvdbId)?.tvdbId || null;
  let tvdbStruct = null;

  if (tvdbId) {
    const bucketMap = new Map();
    let fallbackSeq = 1;
    for (const ent of airedEntries) {
      const rawS = ent.seasonTvdb;
      let bucketKey;
      if (rawS != null && rawS > 0) {
        bucketKey = rawS;
        if (rawS < 1900 && rawS >= fallbackSeq) fallbackSeq = rawS + 1;
      } else if (airedEntries.length === 1) {
        bucketKey = 1;
      } else {
        bucketKey = fallbackSeq++;
      }

      let b = bucketMap.get(bucketKey);
      if (!b) {
        b = { rawSeason: bucketKey, normSeason: bucketKey, airedEps: 0 };
        bucketMap.set(bucketKey, b);
      }
      b.airedEps += ent.airedEps;
    }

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

    const targetBuckets =
      seasonCap > 0 && buckets.length > seasonCap
        ? pickFirstAndLatest(buckets)
        : buckets;

    const tvdbCounts = {};
    const tvdbProbes = [];
    for (const b of targetBuckets) {
      tvdbCounts[String(b.normSeason)] = b.airedEps;
      tvdbProbes.push({
        storeKey: `${b.normSeason}:1`,
        streamId: `tvdb:${tvdbId}:${b.rawSeason}:1`,
      });
      if (b.airedEps > 1) {
        tvdbProbes.push({
          storeKey: `${b.normSeason}:${b.airedEps}`,
          streamId: `tvdb:${tvdbId}:${b.rawSeason}:${b.airedEps}`,
        });
      }
    }
    tvdbStruct = {
      counts: tvdbCounts,
      totalSeasons: buckets.length,
      probes: tvdbProbes,
    };
  }

  // 2) Build Kitsu cour-level structure
  let kitsuStruct = null;
  const kitsuEntries = airedEntries.filter((e) => e.kitsuId);
  if (kitsuEntries.length === airedEntries.length && kitsuEntries.length > 0) {
    const indexedCours = kitsuEntries.map((ent, i) => ({ idx: i + 1, ent }));
    const targetCours =
      seasonCap > 0 && indexedCours.length > seasonCap
        ? pickFirstAndLatest(indexedCours)
        : indexedCours;

    const kitsuCounts = {};
    const kitsuProbes = [];
    for (const { idx, ent } of targetCours) {
      kitsuCounts[String(idx)] = ent.airedEps;
      kitsuProbes.push({
        storeKey: `${idx}:1`,
        streamId: `kitsu:${ent.kitsuId}:1`,
      });
      if (ent.airedEps > 1) {
        kitsuProbes.push({
          storeKey: `${idx}:${ent.airedEps}`,
          streamId: `kitsu:${ent.kitsuId}:${ent.airedEps}`,
        });
      }
    }
    kitsuStruct = { counts: kitsuCounts, probes: kitsuProbes };
  }

  return { tvdb: tvdbStruct, kitsu: kitsuStruct };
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
  return sortEpisodeMap(out);
}

function collectAllLangsFromRecord(epsObj, fmtsObj) {
  const union = new Set();
  for (const arr of Object.values(epsObj || {})) {
    for (const l of arr || []) union.add(l);
  }
  for (const f of Object.values(fmtsObj || {})) {
    if (!f || typeof f !== "object" || !f.eps) continue;
    for (const arr of Object.values(f.eps)) {
      for (const l of arr || []) union.add(l);
    }
  }
  return [...union].sort();
}

async function probeAuxiliaryFormat({
  baseUrl,
  probes,
  timeoutMs,
  delayMs,
  shouldStop,
  onRequest,
  verbose = false,
}) {
  const epsOut = {};
  let lastRes = null;
  let rateLimited = false;

  for (let i = 0; i < probes.length; i++) {
    if (shouldStop && shouldStop()) break;
    if (delayMs > 0) await sleep(delayMs);
    if (onRequest) onRequest();

    const p = probes[i];
    lastRes = await fetchSingleStream(baseUrl, "tv", p.streamId, timeoutMs);
    if (!lastRes.ok) {
      if (lastRes.rateLimit) {
        rateLimited = true;
        break;
      }
      continue;
    }

    // Record auxiliary probe ONLY when streams actually resolved (prevents false [] on unsupported prefix)
    if (lastRes.streamCount > 0) {
      epsOut[p.storeKey] = lastRes.langs;
    }
    if (verbose) {
      console.log(
        `[AIO] aux ${p.streamId} -> key=${p.storeKey} (streams=${lastRes.streamCount}) [${lastRes.langs.join(", ")}]`
      );
    }
  }

  return { eps: sortEpisodeMap(epsOut), rateLimited, lastRes };
}

async function probeAllFormatsForSeries({
  item,
  baseUrl,
  supportedPrefixes,
  fribbIndex,
  useAllSeasons,
  explicitGroups,
  seasonCap,
  skipSerials,
  timeoutMs,
  delayMs,
  shouldStop,
  onRequest,
  verbose = false,
}) {
  let imdbCounts = {};
  let imdbTotalSeasons = 0;
  let seasonGroups = explicitGroups;
  let noAiredEpisodes = false;

  if (useAllSeasons) {
    const meta = await fetchSeriesMetaAndProbes(
      item.imdbId,
      seasonCap,
      skipSerials
    );
    if (meta.skip) {
      return { skip: true, reason: meta.reason };
    }
    imdbCounts = sortCountsObject(meta.counts);
    imdbTotalSeasons = meta.totalSeasons || Object.keys(imdbCounts).length;
    seasonGroups = meta.seasonGroups;
    noAiredEpisodes = Boolean(meta.noAiredEpisodes);
    if (verbose && meta.sampledFirstLatest) {
      console.log(
        `[AIO] series ${item.imdbId} has ${meta.totalSeasons} seasons (> ${seasonCap}) -> checking first + latest season`
      );
    }
  }

  const epsFound = {};
  const replacedSeasons = new Set();
  let itemOk = true;
  let lastRes = null;
  let reqCount = 0;
  let consecutiveEmptySeasons = 0;
  let imdbHadEmptySeason = false;

  if (!noAiredEpisodes) {
    for (const group of seasonGroups) {
      if (shouldStop && shouldStop()) {
        itemOk = false;
        break;
      }

      let seasonHadStreams = false;
      let seasonOk = true;

      for (const epKey of group.eps) {
        if (shouldStop && shouldStop()) {
          itemOk = false;
          seasonOk = false;
          break;
        }
        if (reqCount > 0 && delayMs > 0) await sleep(delayMs);
        reqCount++;
        if (onRequest) onRequest();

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

        epsFound[epKey] = lastRes.langs;
        if (lastRes.streamCount > 0) seasonHadStreams = true;
        if (verbose) {
          console.log(
            `[AIO] imdb ${item.imdbId}:${epKey} (streams=${lastRes.streamCount}) -> [${lastRes.langs.join(", ")}]`
          );
        }
      }

      if (!seasonOk) break;
      if (useAllSeasons) replacedSeasons.add(group.season);

      if (!seasonHadStreams) {
        imdbHadEmptySeason = true;
        consecutiveEmptySeasons++;
        if (useAllSeasons && consecutiveEmptySeasons >= 2) break;
      } else {
        consecutiveEmptySeasons = 0;
      }
    }
  }

  if (!itemOk) {
    return { skip: false, itemOk: false, lastRes };
  }

  // Build multi-format structures (only in all-seasons mode)
  const fmts = {};
  if (useAllSeasons) {
    if (Object.keys(imdbCounts).length > 0) {
      fmts.imdb = { n: imdbCounts };
    }

    // Fetch TMDB + Fribb/AniList (TVDB & Kitsu) structures in parallel
    const [tmdbMeta, animeStructs] = await Promise.all([
      fetchTmdbSeriesMeta(item.tmdb, seasonCap),
      fetchAnimeFribbStructures(item.imdbId, item.tmdb, fribbIndex, seasonCap),
    ]);

    // 1) TMDB format
    if (tmdbMeta && Object.keys(tmdbMeta.counts).length > 0) {
      const tmdbCounts = sortCountsObject(tmdbMeta.counts);
      if (countsEqual(tmdbCounts, imdbCounts)) {
        fmts.tmdb = { same: "imdb" };
      } else {
        fmts.tmdb = { n: tmdbCounts };
        if (supportedPrefixes.has("tmdb") && tmdbMeta.probes.length > 0) {
          const aux = await probeAuxiliaryFormat({
            baseUrl,
            probes: tmdbMeta.probes,
            timeoutMs,
            delayMs,
            shouldStop,
            onRequest,
            verbose,
          });
          if (aux.rateLimited) {
            return { skip: false, itemOk: false, lastRes: aux.lastRes };
          }
          if (Object.keys(aux.eps).length > 0) {
            fmts.tmdb.eps = aux.eps;
          }
        }
      }
    }

    // 2) TVDB format (for anime via Fribb + AniList)
    if (animeStructs?.tvdb && Object.keys(animeStructs.tvdb.counts).length > 0) {
      const tvdbCounts = sortCountsObject(animeStructs.tvdb.counts);
      const tvdbTotalSeasons =
        animeStructs.tvdb.totalSeasons || Object.keys(tvdbCounts).length;
      const maxTvdbBucketEps = Math.max(0, ...Object.values(tvdbCounts));
      const tmdbTotalSeasons = tmdbMeta?.totalSeasons || 0;

      // Skip collapsed continuous anime (e.g. One Piece, Naruto, HxH, Bleach, Black Clover)
      // where Fribb merges arc-based TVDB seasons into a single 60+ episode bucket
      const isCollapsedContinuousTvdb =
        maxTvdbBucketEps > 60 &&
        (imdbTotalSeasons > tvdbTotalSeasons ||
          tmdbTotalSeasons > tvdbTotalSeasons);

      if (isCollapsedContinuousTvdb) {
        if (verbose) {
          console.log(
            `[AIO] skipping collapsed Fribb TVDB for ${item.imdbId} (tvdbSeasons=${tvdbTotalSeasons}, maxEps=${maxTvdbBucketEps}, imdbSeasons=${imdbTotalSeasons}, tmdbSeasons=${tmdbTotalSeasons})`
          );
        }
      } else if (countsEqual(tvdbCounts, imdbCounts)) {
        fmts.tvdb = { same: "imdb" };
      } else if (fmts.tmdb?.n && countsEqual(tvdbCounts, fmts.tmdb.n)) {
        fmts.tvdb = { same: "tmdb" };
      } else {
        fmts.tvdb = { n: tvdbCounts };
        if (supportedPrefixes.has("tvdb") && animeStructs.tvdb.probes.length > 0) {
          const aux = await probeAuxiliaryFormat({
            baseUrl,
            probes: animeStructs.tvdb.probes,
            timeoutMs,
            delayMs,
            shouldStop,
            onRequest,
            verbose,
          });
          if (aux.rateLimited) {
            return { skip: false, itemOk: false, lastRes: aux.lastRes };
          }
          if (Object.keys(aux.eps).length > 0) {
            fmts.tvdb.eps = aux.eps;
          }
        }
      }
    }

    // 3) Kitsu format (cour-level / absolute-episode checkpoints for anime)
    if (
      animeStructs?.kitsu &&
      Object.keys(animeStructs.kitsu.counts).length > 0
    ) {
      const kitsuCounts = sortCountsObject(animeStructs.kitsu.counts);
      const differsFromImdb = !countsEqual(kitsuCounts, imdbCounts);
      const shouldProbeKitsu =
        supportedPrefixes.has("kitsu") &&
        animeStructs.kitsu.probes.length > 0 &&
        (differsFromImdb || imdbHadEmptySeason);

      if (shouldProbeKitsu) {
        const aux = await probeAuxiliaryFormat({
          baseUrl,
          probes: animeStructs.kitsu.probes,
          timeoutMs,
          delayMs,
          shouldStop,
          onRequest,
          verbose,
        });
        if (aux.rateLimited) {
          return { skip: false, itemOk: false, lastRes: aux.lastRes };
        }
        if (Object.keys(aux.eps).length > 0) {
          fmts.kitsu = { n: kitsuCounts, eps: aux.eps };
        } else if (differsFromImdb) {
          fmts.kitsu = { n: kitsuCounts };
        }
      } else if (differsFromImdb) {
        fmts.kitsu = { n: kitsuCounts };
      }
    }
  }

  return {
    skip: false,
    itemOk: true,
    epsFound,
    replacedSeasons,
    fmts: Object.keys(fmts).length > 0 ? fmts : null,
    lastRes,
  };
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
    const movieLangs = new Set(existing?.langs || []);
    const res = await fetchSingleStream(baseUrl, "movie", imdbId, timeoutMs);
    if (!res.ok) throw new Error(`HTTP ${res.status} fetching ${imdbId}`);
    for (const l of res.langs) movieLangs.add(l);
    console.log(
      `[AIO] movie ${imdbId} (streams=${res.streamCount}) -> [${res.langs.join(", ")}]`
    );
    const record = { type: "movie", langs: [...movieLangs].sort() };
    checkedStore.setDay(imdbId, todayEpochDay);
    await aioStore.setByImdbId(imdbId, record);
    await aioStore.flush();
    await checkedStore.flush();
    console.log(`[AIO] Saved ${imdbId}:`, JSON.stringify(record));
    return;
  }

  const probeRes = await probeAllFormatsForSeries({
    item: { imdbId, tmdb: tmdbId, type: "tv" },
    baseUrl,
    supportedPrefixes,
    fribbIndex,
    useAllSeasons: allSeasons,
    explicitGroups: groupExplicitProbes(parseExplicitEpisodeSpecs(args, cfg)),
    seasonCap,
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
    probeRes.replacedSeasons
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

  const [supportedPrefixes, fribbIndex] = await Promise.all([
    detectAioSupportedPrefixes(baseUrl),
    loadFribbAnimeIndex(),
  ]);

  console.log(
    `[AIO] manifest prefixes=[${[...supportedPrefixes].join(", ")}] tmdbAuth=${Boolean(
      getTmdbAuth()
    )} fribbAnimeImdb=${fribbIndex.byImdb.size}`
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
      ? `multi-format(<= ${seasonCap}, >${seasonCap}=first+latest)`
      : "multi-format(unlimited)"
    : explicitGroups.flatMap((g) => g.eps).join(",");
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

  async function saveResult(item, langs, epsFound, replacedSeasons, fmts) {
    if (item.lastDay === 0) newlyCheckedCount++;
    checkedStore.setDay(item.imdbId, todayEpochDay);

    const existing = await aioStore.getByImdbId(item.imdbId);
    const hasFreshEps = Object.keys(epsFound || {}).length > 0;
    const hasFmts = Boolean(fmts && Object.keys(fmts).length > 0);

    if (langs.length > 0 || hasFmts || (existing && hasFreshEps)) {
      const epsObj =
        item.type === "tv" &&
        (saveEpisodes || Object.keys(existing?.eps || {}).length > 0)
          ? mergeEpisodeMaps(existing?.eps, epsFound, replacedSeasons)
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
      let fmts = null;

      if (item.type === "movie") {
        lastRes = await fetchSingleStream(
          baseUrl,
          "movie",
          item.imdbId,
          timeoutMs
        );
        if (lastRes.ok) {
          movieLangs = lastRes.langs;
        } else {
          itemOk = false;
        }
      } else {
        const probeRes = await probeAllFormatsForSeries({
          item,
          baseUrl,
          supportedPrefixes,
          fribbIndex,
          useAllSeasons,
          explicitGroups,
          seasonCap,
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
          saveResult(item, collected, epsFound, replacedSeasons, fmts)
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
