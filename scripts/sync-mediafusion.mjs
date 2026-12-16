import path from "node:path";
import {
  ROOT_DIR,
  loadConfig,
  readJson,
  writeJsonPretty,
  fetchWithRetry,
  tmdbFetchJson,
  getTmdbAuth,
  normalizeImdbId,
  normalizeLangCode,
  extractLangFromCatalog,
  sleep,
  ShardStore,
  parseCliArgs,
} from "./lib.mjs";

function getManifestUrls(cfg) {
  const envOverride = (process.env.MEDIAFUSION_MANIFEST_URL || "").trim();
  const configured = Array.isArray(cfg.mediafusion?.manifestUrls)
    ? cfg.mediafusion.manifestUrls
    : [];
  const all = envOverride ? [envOverride, ...configured] : configured;
  return [...new Set(all.map((u) => String(u || "").trim()).filter(Boolean))];
}

function manifestBaseUrl(manifestUrl) {
  return manifestUrl.replace(/\/manifest\.json(\?.*)?$/i, "").replace(/\/+$/, "");
}

function isCatalogExcluded(catalog, cfg) {
  const type = String(catalog?.type || "").toLowerCase();
  if (type !== "movie" && type !== "series") return true;

  // Skip catalogs requiring search or mandatory filters
  if (Array.isArray(catalog?.extra)) {
    const hasRequiredExtra = catalog.extra.some(
      (e) => e && e.isRequired === true
    );
    if (hasRequiredExtra) return true;
  }

  const patterns = (cfg.mediafusion?.excludeCatalogPatterns || []).map((p) =>
    String(p).toLowerCase()
  );
  const combined = `${catalog.id || ""} ${catalog.name || ""}`.toLowerCase();
  return patterns.some((p) => p && combined.includes(p));
}

async function fetchActiveManifest(manifestUrls) {
  for (const url of manifestUrls) {
    try {
      const res = await fetchWithRetry(
        url,
        { headers: { Accept: "application/json" } },
        { timeoutMs: 12000, retries: 2 }
      );
      if (!res.ok) {
        console.warn(`[MF] Manifest HTTP ${res.status} for ${url}`);
        continue;
      }
      const manifest = await res.json();
      if (Array.isArray(manifest?.catalogs)) {
        return { manifestUrl: url, baseUrl: manifestBaseUrl(url), manifest };
      }
    } catch (err) {
      console.warn(`[MF] Failed manifest ${url}: ${err.message}`);
    }
  }
  throw new Error("All configured MediaFusion manifest URLs failed");
}

function discoverLanguageCatalogs(manifest, cfg) {
  const allowFilter = Array.isArray(cfg.mediafusion?.includeLanguages)
    ? cfg.mediafusion.includeLanguages
        .map((l) => normalizeLangCode(l))
        .filter(Boolean)
    : [];
  const allowSet = new Set(allowFilter);

  const discovered = [];
  for (const cat of manifest.catalogs || []) {
    if (isCatalogExcluded(cat, cfg)) continue;
    const lang = extractLangFromCatalog(cat);
    if (!lang) continue;
    if (allowSet.size > 0 && !allowSet.has(lang)) continue;

    discovered.push({
      id: cat.id,
      type: String(cat.type).toLowerCase(),
      name: cat.name || cat.id,
      lang,
      key: `${String(cat.type).toLowerCase()}:${cat.id}`,
    });
  }
  return discovered;
}

async function fetchCatalogPage(baseUrl, type, catalogId, skip) {
  const encodedId = encodeURIComponent(catalogId);
  const url =
    skip > 0
      ? `${baseUrl}/catalog/${type}/${encodedId}/skip=${skip}.json`
      : `${baseUrl}/catalog/${type}/${encodedId}.json`;

  const res = await fetchWithRetry(
    url,
    { headers: { Accept: "application/json" } },
    { timeoutMs: 12000, retries: 2, baseDelayMs: 2500 }
  );
  if (!res.ok) {
    return { ok: false, status: res.status, metas: [] };
  }
  const json = await res.json();
  return {
    ok: true,
    status: res.status,
    metas: Array.isArray(json?.metas) ? json.metas : [],
  };
}

async function enrichImdbWithTmdb(imdbId, mfType, tmdbMovieStore, tmdbTvStore, timeoutMs) {
  const res = await tmdbFetchJson(
    `/find/${encodeURIComponent(imdbId)}`,
    { external_source: "imdb_id" },
    timeoutMs
  );
  if (!res.data) return false;

  const movieHit = Array.isArray(res.data.movie_results)
    ? res.data.movie_results[0]
    : null;
  const tvHit = Array.isArray(res.data.tv_results)
    ? res.data.tv_results[0]
    : null;

  const picked =
    mfType === "tv" ? tvHit || movieHit : movieHit || tvHit;
  if (!picked?.id) return false;

  const pickedType = picked === tvHit ? "tv" : "movie";
  const store = pickedType === "tv" ? tmdbTvStore : tmdbMovieStore;
  const existing = await store.getByNumericId(picked.id);
  if (existing && existing.imdb === imdbId) return false;

  // Fetch full details to also capture spoken_languages accurately
  const fullRes = await tmdbFetchJson(
    `/${pickedType}/${picked.id}`,
    { append_to_response: "external_ids" },
    timeoutMs
  );
  const src = fullRes.data || picked;
  const orig = normalizeLangCode(src.original_language);
  const spokenSet = new Set();
  if (Array.isArray(src.spoken_languages)) {
    for (const l of src.spoken_languages) {
      const c = normalizeLangCode(l?.iso_639_1);
      if (c) spokenSet.add(c);
    }
  } else if (orig) {
    spokenSet.add(orig);
  }

  const rec = { imdb: imdbId };
  if (orig) rec.orig = orig;
  rec.spoken = [...spokenSet].sort();

  return store.setByNumericId(picked.id, rec);
}

async function main() {
  const args = parseCliArgs(process.argv);
  const mode = String(args.mode || "update").toLowerCase();
  const cfg = await loadConfig();

  const manifestUrls = getManifestUrls(cfg);
  if (manifestUrls.length === 0) {
    throw new Error("No MediaFusion manifest URLs configured in config.json");
  }

  const { manifestUrl, baseUrl, manifest } = await fetchActiveManifest(manifestUrls);
  const catalogs = discoverLanguageCatalogs(manifest, cfg);
  console.log(
    `[MF] Connected to ${baseUrl} | mode=${mode} | languageCatalogs=${catalogs.length}`
  );

  if (catalogs.length === 0) {
    console.warn("[MF] No language catalogs discovered from manifest. Exiting cleanly.");
    return;
  }

  const imdbShardSize = Number(cfg.sharding?.imdbShardSize || 100000);
  const tmdbShardSize = Number(cfg.sharding?.tmdbShardSize || 10000);
  const delayMs = Math.max(500, Number(cfg.mediafusion?.requestDelayMs ?? 3500));
  const pageSize = Math.max(10, Number(cfg.mediafusion?.pageSize ?? 25));
  const maxIncPages = Math.max(
    1,
    Number(cfg.mediafusion?.incrementalMaxPagesPerCatalog ?? 3)
  );
  const seedPagesOverride = args.pages ? Number(args.pages) : null;
  const seedBudget =
    Number.isFinite(seedPagesOverride) && seedPagesOverride > 0
      ? seedPagesOverride
      : Number(cfg.mediafusion?.seedPagesPerRun ?? 40);

  const mfStore = new ShardStore(
    path.join(ROOT_DIR, "data", "mediafusion", "raw"),
    imdbShardSize
  );
  const tmdbMovieStore = new ShardStore(
    path.join(ROOT_DIR, "data", "tmdb", "movie"),
    tmdbShardSize
  );
  const tmdbTvStore = new ShardStore(
    path.join(ROOT_DIR, "data", "tmdb", "tv"),
    tmdbShardSize
  );

  const cursorPath = path.join(ROOT_DIR, "state", "mf_cursor.json");
  const cursor = (await readJson(cursorPath, { catalogs: {} })) || {
    catalogs: {},
  };
  cursor.catalogs = cursor.catalogs || {};

  const newlyDiscoveredImdb = new Map();
  let totalRequests = 0;
  let newLinks = 0;

  async function ingestMetas(metas, cat) {
    const mediaType = cat.type === "series" ? "tv" : "movie";
    let addedOnPage = 0;

    for (const meta of metas) {
      const imdbId = normalizeImdbId(meta?.id);
      if (!imdbId) continue;

      const existing = await mfStore.getByImdbId(imdbId);
      const langs = new Set(existing?.langs || []);
      const hadLang = langs.has(cat.lang);
      langs.add(cat.lang);

      const record = {
        type: existing?.type || mediaType,
        langs: [...langs].sort(),
      };
      const changed = await mfStore.setByImdbId(imdbId, record);
      if (!hadLang) {
        addedOnPage++;
        newLinks++;
      }
      if (!existing) {
        newlyDiscoveredImdb.set(imdbId, mediaType);
      } else if (changed && !newlyDiscoveredImdb.has(imdbId)) {
        // Keep enrichment focused on brand-new IMDb IDs
      }
    }
    return addedOnPage;
  }

  if (mode === "update") {
    for (const cat of catalogs) {
      for (let page = 0; page < maxIncPages; page++) {
        const skip = page * pageSize;
        if (totalRequests > 0) await sleep(delayMs);
        totalRequests++;

        const res = await fetchCatalogPage(baseUrl, cat.type, cat.id, skip);
        if (!res.ok) {
          console.warn(
            `[MF] ${cat.key} skip=${skip} failed HTTP ${res.status}`
          );
          break;
        }
        if (res.metas.length === 0) break;

        const added = await ingestMetas(res.metas, cat);
        if (added === 0 && page > 0) break;
        if (res.metas.length < pageSize) break;
      }

      cursor.catalogs[cat.key] = {
        ...(cursor.catalogs[cat.key] || { nextSkip: pageSize, done: false }),
        lang: cat.lang,
        lastChecked: new Date().toISOString(),
      };
    }
    cursor.lastUpdateRun = new Date().toISOString();
  } else {
    // Seed mode: round-robin pages across all catalogs not marked done
    let pagesSpent = 0;
    let madeProgress = true;

    while (pagesSpent < seedBudget && madeProgress) {
      madeProgress = false;
      for (const cat of catalogs) {
        if (pagesSpent >= seedBudget) break;

        const state = cursor.catalogs[cat.key] || {
          lang: cat.lang,
          nextSkip: 0,
          done: false,
        };
        if (state.done) continue;

        madeProgress = true;
        if (totalRequests > 0) await sleep(delayMs);
        totalRequests++;
        pagesSpent++;

        const res = await fetchCatalogPage(
          baseUrl,
          cat.type,
          cat.id,
          state.nextSkip
        );
        if (!res.ok) {
          console.warn(
            `[MF:seed] ${cat.key} skip=${state.nextSkip} HTTP ${res.status}`
          );
          continue;
        }

        if (res.metas.length === 0) {
          state.done = true;
        } else {
          await ingestMetas(res.metas, cat);
          state.nextSkip += res.metas.length;
          if (res.metas.length < pageSize) {
            state.done = true;
          }
        }
        state.lang = cat.lang;
        state.lastChecked = new Date().toISOString();
        cursor.catalogs[cat.key] = state;
      }
    }
    cursor.lastSeedRun = new Date().toISOString();
  }

  const mfShardsWritten = await mfStore.flush();
  console.log(
    `[MF] requests=${totalRequests} newLangLinks=${newLinks} newImdbIds=${newlyDiscoveredImdb.size} mfShardsWritten=${mfShardsWritten}`
  );

  // Optional TMDB enrichment for newly discovered MediaFusion IMDb IDs
  if (
    cfg.mediafusion?.enrichMissingWithTmdb &&
    getTmdbAuth() &&
    newlyDiscoveredImdb.size > 0
  ) {
    const existingImdbStore = new ShardStore(
      path.join(ROOT_DIR, "data", "imdb"),
      imdbShardSize
    );
    let enriched = 0;
    const timeoutMs = Number(cfg.tmdb?.requestTimeoutMs || 8000);

    for (const [imdbId, mfType] of newlyDiscoveredImdb.entries()) {
      const existingUnified = await existingImdbStore.getByImdbId(imdbId);
      if (existingUnified?.tmdb && existingUnified?.orig) continue;
      const changed = await enrichImdbWithTmdb(
        imdbId,
        mfType,
        tmdbMovieStore,
        tmdbTvStore,
        timeoutMs
      );
      if (changed) enriched++;
    }

    const movieShards = await tmdbMovieStore.flush();
    const tvShards = await tmdbTvStore.flush();
    console.log(
      `[MF->TMDB] enriched=${enriched} movieShards=${movieShards} tvShards=${tvShards}`
    );
  }

  try {
    cursor.lastManifestUrl = new URL(manifestUrl).origin;
  } catch {
    cursor.lastManifestUrl = null;
  }
  await writeJsonPretty(cursorPath, cursor);
}

main().catch((err) => {
  console.error("sync-mediafusion failed:", err);
  process.exit(1);
});
