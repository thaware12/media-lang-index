import fs from "node:fs/promises";
import { existsSync } from "node:fs";
import path from "node:path";

export const ROOT_DIR = process.cwd();

export const LANGUAGE_NAME_TO_ISO = {
  afrikaans: "af",
  albanian: "sq",
  amharic: "am",
  arabic: "ar",
  armenian: "hy",
  assamese: "as",
  azerbaijani: "az",
  bangla: "bn",
  basque: "eu",
  belarusian: "be",
  bengali: "bn",
  bhojpuri: "bh",
  bosnian: "bs",
  bulgarian: "bg",
  burmese: "my",
  cantonese: "zh",
  catalan: "ca",
  chinese: "zh",
  croatian: "hr",
  czech: "cs",
  danish: "da",
  dutch: "nl",
  english: "en",
  estonian: "et",
  farsi: "fa",
  filipino: "tl",
  finnish: "fi",
  french: "fr",
  galician: "gl",
  georgian: "ka",
  german: "de",
  greek: "el",
  gujarati: "gu",
  hebrew: "he",
  hindi: "hi",
  hungarian: "hu",
  icelandic: "is",
  indonesian: "id",
  irish: "ga",
  italian: "it",
  japanese: "ja",
  kannada: "kn",
  kazakh: "kk",
  khmer: "km",
  korean: "ko",
  kurdish: "ku",
  latvian: "lv",
  lithuanian: "lt",
  macedonian: "mk",
  malay: "ms",
  malayalam: "ml",
  mandarin: "zh",
  marathi: "mr",
  mongolian: "mn",
  nepali: "ne",
  norwegian: "no",
  odia: "or",
  oriya: "or",
  pashto: "ps",
  persian: "fa",
  polish: "pl",
  portuguese: "pt",
  punjabi: "pa",
  romanian: "ro",
  russian: "ru",
  serbian: "sr",
  sinhala: "si",
  slovak: "sk",
  slovenian: "sl",
  spanish: "es",
  swahili: "sw",
  swedish: "sv",
  tagalog: "tl",
  tamil: "ta",
  telugu: "te",
  thai: "th",
  turkish: "tr",
  ukrainian: "uk",
  urdu: "ur",
  uzbek: "uz",
  vietnamese: "vi",
  welsh: "cy",
};

const VALID_ISO_CODES = new Set(Object.values(LANGUAGE_NAME_TO_ISO));

export async function loadConfig() {
  const raw = await fs.readFile(path.join(ROOT_DIR, "config.json"), "utf8");
  return JSON.parse(raw);
}

export async function readJson(filePath, fallback = null) {
  try {
    const raw = await fs.readFile(filePath, "utf8");
    return JSON.parse(raw);
  } catch {
    return fallback;
  }
}

export async function writeJsonCompact(filePath, data) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const keys = Object.keys(data).sort((a, b) => {
    const na = Number(a.replace(/^tt/, ""));
    const nb = Number(b.replace(/^tt/, ""));
    if (Number.isFinite(na) && Number.isFinite(nb) && na !== nb) {
      return na - nb;
    }
    return a.localeCompare(b);
  });

  const lines = ["{"];
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i];
    const comma = i < keys.length - 1 ? "," : "";
    lines.push(`  ${JSON.stringify(k)}: ${JSON.stringify(data[k])}${comma}`);
  }
  lines.push("}");
  await fs.writeFile(filePath, lines.join("\n") + "\n", "utf8");
}

export async function writeJsonPretty(filePath, data) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.writeFile(filePath, JSON.stringify(data, null, 2) + "\n", "utf8");
}

export function shardKeyForNumeric(numId, shardSize) {
  const n = Number(numId);
  if (!Number.isFinite(n) || n < 0) return null;
  return String(Math.floor(n / shardSize)).padStart(4, "0");
}

export function parseImdbNumeric(imdbId) {
  if (!imdbId || typeof imdbId !== "string") return null;
  const m = imdbId.trim().match(/^tt(\d+)$/i);
  if (!m) return null;
  const n = Number(m[1]);
  return Number.isFinite(n) ? n : null;
}

export function normalizeImdbId(raw) {
  if (!raw || typeof raw !== "string") return null;
  const m = raw.trim().match(/^(tt\d+)$/i);
  return m ? m[1].toLowerCase() : null;
}

export function normalizeLangCode(raw) {
  if (!raw || typeof raw !== "string") return null;
  const s = raw.trim().toLowerCase();
  if (!s || s === "xx" || s === "zxx" || s === "und") return null;
  if (LANGUAGE_NAME_TO_ISO[s]) return LANGUAGE_NAME_TO_ISO[s];
  if (/^[a-z]{2}$/.test(s)) return s;
  return null;
}

export function extractLangFromCatalog(catalog) {
  const haystack = `${catalog?.id || ""} ${catalog?.name || ""}`
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, " ")
    .trim();
  if (!haystack) return null;

  const tokens = haystack.split(/\s+/);
  for (const token of tokens) {
    if (LANGUAGE_NAME_TO_ISO[token]) {
      return LANGUAGE_NAME_TO_ISO[token];
    }
  }
  // Check two-character ISO prefix on catalog id like "hi_movies" or "en_series"
  const idParts = String(catalog?.id || "")
    .toLowerCase()
    .split(/[^a-z0-9]+/)
    .filter(Boolean);
  if (idParts.length > 0 && VALID_ISO_CODES.has(idParts[0])) {
    return idParts[0];
  }
  return null;
}

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function fetchWithRetry(
  url,
  options = {},
  { timeoutMs = 10000, retries = 3, baseDelayMs = 1000 } = {}
) {
  let lastErr = null;
  for (let attempt = 0; attempt <= retries; attempt++) {
    try {
      const res = await fetch(url, {
        ...options,
        signal: AbortSignal.timeout(timeoutMs),
      });

      if (res.status === 429 || (res.status >= 500 && res.status < 600)) {
        if (attempt < retries) {
          const retryAfter = Number(res.headers.get("retry-after"));
          const waitMs =
            Number.isFinite(retryAfter) && retryAfter > 0
              ? retryAfter * 1000
              : baseDelayMs * Math.pow(2, attempt);
          await sleep(Math.min(waitMs, 30000));
          continue;
        }
      }
      return res;
    } catch (err) {
      lastErr = err;
      if (attempt < retries) {
        await sleep(baseDelayMs * Math.pow(2, attempt));
      }
    }
  }
  throw lastErr || new Error(`Failed to fetch ${url}`);
}

export function getTmdbAuth() {
  const token = (process.env.TMDB_ACCESS_TOKEN || "").trim();
  const apiKey = (process.env.TMDB_API_KEY || "").trim();
  if (!token && !apiKey) return null;
  return { token, apiKey };
}

export async function tmdbFetchJson(endpoint, params = {}, timeoutMs = 8000) {
  const auth = getTmdbAuth();
  if (!auth) {
    throw new Error("Missing TMDB_ACCESS_TOKEN or TMDB_API_KEY environment variable");
  }

  const url = new URL(`https://api.themoviedb.org/3${endpoint}`);
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && v !== "") {
      url.searchParams.set(k, String(v));
    }
  }

  const headers = { Accept: "application/json" };
  if (auth.token) {
    headers.Authorization = `Bearer ${auth.token}`;
  } else {
    url.searchParams.set("api_key", auth.apiKey);
  }

  const res = await fetchWithRetry(url.toString(), { headers }, { timeoutMs, retries: 3 });
  if (res.status === 404) return { status: 404, data: null };
  if (!res.ok) {
    return { status: res.status, data: null };
  }
  const data = await res.json();
  return { status: res.status, data };
}

export async function runPool(items, concurrency, worker) {
  const limit = Math.max(1, Number(concurrency) || 10);
  let index = 0;

  async function next() {
    while (index < items.length) {
      const current = items[index++];
      await worker(current);
    }
  }

  const workers = Array.from(
    { length: Math.min(limit, items.length) },
    () => next()
  );
  await Promise.all(workers);
}

export class ShardStore {
  constructor(dirPath, shardSize) {
    this.dirPath = dirPath;
    this.shardSize = shardSize;
    this.cache = new Map();
    this.dirty = new Set();
  }

  async loadShard(shardKey) {
    if (this.cache.has(shardKey)) return this.cache.get(shardKey);
    const filePath = path.join(this.dirPath, `${shardKey}.json`);
    const data = (await readJson(filePath, {})) || {};
    this.cache.set(shardKey, data);
    return data;
  }

  async getByNumericId(numId) {
    const key = shardKeyForNumeric(numId, this.shardSize);
    if (!key) return null;
    const shard = await this.loadShard(key);
    return shard[String(numId)] || null;
  }

  async setByNumericId(numId, record) {
    const key = shardKeyForNumeric(numId, this.shardSize);
    if (!key) return false;
    const shard = await this.loadShard(key);
    const idStr = String(numId);
    const prev = shard[idStr];
    if (JSON.stringify(prev) === JSON.stringify(record)) return false;
    shard[idStr] = record;
    this.dirty.add(key);
    return true;
  }

  async setByImdbId(imdbId, record) {
    const num = parseImdbNumeric(imdbId);
    if (num == null) return false;
    const key = shardKeyForNumeric(num, this.shardSize);
    const shard = await this.loadShard(key);
    const prev = shard[imdbId];
    if (JSON.stringify(prev) === JSON.stringify(record)) return false;
    shard[imdbId] = record;
    this.dirty.add(key);
    return true;
  }

  async getByImdbId(imdbId) {
    const num = parseImdbNumeric(imdbId);
    if (num == null) return null;
    const key = shardKeyForNumeric(num, this.shardSize);
    const shard = await this.loadShard(key);
    return shard[imdbId] || null;
  }

  async loadAllIndexedKeys() {
    const keys = new Set();
    if (!existsSync(this.dirPath)) return keys;
    const files = await fs.readdir(this.dirPath);
    for (const file of files) {
      if (!file.endsWith(".json")) continue;
      const data = await readJson(path.join(this.dirPath, file), {});
      if (!data) continue;
      for (const k of Object.keys(data)) {
        keys.add(k);
      }
    }
    return keys;
  }

  async flush() {
    let written = 0;
    for (const shardKey of this.dirty) {
      const filePath = path.join(this.dirPath, `${shardKey}.json`);
      await writeJsonCompact(filePath, this.cache.get(shardKey));
      written++;
    }
    this.dirty.clear();
    return written;
  }
}

export function parseCliArgs(argv) {
  const args = {};
  for (const token of argv.slice(2)) {
    const m = token.match(/^--([^=]+)=(.+)$/);
    if (m) {
      args[m[1]] = m[2];
    } else if (token.startsWith("--")) {
      args[token.slice(2)] = true;
    }
  }
  return args;
}

export function formatUtcDate(date, format = "ISO") {
  const yyyy = date.getUTCFullYear();
  const mm = String(date.getUTCMonth() + 1).padStart(2, "0");
  const dd = String(date.getUTCDate()).padStart(2, "0");
  if (format === "TMDB_EXPORT") return `${mm}_${dd}_${yyyy}`;
  return `${yyyy}-${mm}-${dd}`;
}
