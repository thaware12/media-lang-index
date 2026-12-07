# media-lang-index

A universal, zero-dependency, auto-updating, sharded JSON dataset combining:
1. **TMDB** original & spoken language metadata (`orig`, `spoken`, `tmdb`, `imdb`) across all languages worldwide.
2. **MediaFusion** stream-available language catalogs (`mf`) across all configured languages.

The dataset stores **pure source facts only** (no country- or language-specific dub flags). Any consumer app can compute dub availability for any ISO 639-1 language in one line:

```js
const isDubbed = (entry, lang) =>
  Array.isArray(entry?.mf) && entry.mf.includes(lang) && entry.orig !== lang;
```

## Sharded Lookup Formula

- **By IMDb ID** (`tt10919420` -> numeric `10919420`):
  - `shard = String(Math.floor(10919420 / 100000)).padStart(4, "0")` -> `data/imdb/0109.json`
- **By TMDB ID** (`movie` `599975`):
  - `shard = String(Math.floor(599975 / 10000)).padStart(4, "0")` -> `data/tmdb/movie/0059.json`
- **Per-language MediaFusion IMDb lists**:
  - `data/mediafusion/langs/{iso}.json` (e.g., `hi.json`, `en.json`, `es.json`, `ta.json`)

### Entry Schema (`data/imdb/{shard}.json`)

```json
{
  "tt10919420": { "tmdb": 93405, "type": "tv", "orig": "ko", "spoken": ["ko"], "mf": ["en", "hi", "ta", "te"] }
}
```

## Setup

1. Add **`TMDB_ACCESS_TOKEN`** (or **`TMDB_API_KEY`**) under **Settings -> Secrets and variables -> Actions -> Secrets**.
2. *(Recommended for full 50+ language coverage)* Generate a **keyless (no-debrid)** MediaFusion manifest URL with all language catalogs enabled, and either:
   - Put it in **`config.json`** (`mediafusion.manifestUrls`), or
   - Set it as an Actions Repository Variable named **`MEDIAFUSION_MANIFEST_URL`**.
3. Go to **Actions -> Seed Historical Back-Catalog -> Run workflow** to start populating historical shards in safe batches.
4. Daily TMDB updates (`update-tmdb.yml`) and 8-hourly MediaFusion updates (`update-mediafusion.yml`) run automatically and commit only when changes exist.
