# drtvnu

Generates video podcast RSS feeds for a small selection of DRTV shows and
publishes them as a static site on <https://drtvnu.github.io>.

The generator logs into DR with the account credentials in `DR_EMAIL` and
`DR_PASSWORD`, pulls catalog metadata and full-episode HLS stream URLs from
`api.drtv-platform.dr.dk`, and writes one RSS feed per show plus an index page.
Feeds link directly to DR's own `.m3u8` HLS manifests; nothing is transcoded
or re-hosted.

## Local usage

Create `.env` with:

```
DR_EMAIL=...
DR_PASSWORD=...
```

Then run:

```bash
python3 drtvnu_poc.py out
```

The first run drives a headless browser login (`agent-browser`) and saves the
session tokens in `.auth/tokens.json` (both `.env` and `.auth/` are gitignored).
Later runs refresh/ reuse those tokens automatically.

The generated index page lists the shows, lets you open a show to see its
episodes, and links each episode to a dedicated `watch.html` player page that
plays HLS streams directly in the browser via hls.js (with native HLS fallback
on Safari). RSS item links point to that player page too. The page shows the
last-updated time and lets you star shows as favorites (stored in a cookie) to
pin them to the top.

Show and episode requests run concurrently (4 workers each). Existing episodes
are reused from the previously published feeds on `drtvnu.github.io`; only new
episodes or changed seasons trigger requests to DR. Pass `--full-refresh` to
ignore that cache and re-fetch everything, or `--verify-streams` to add an extra
HEAD check on every HLS manifest (slower; off by default).

## Deployment

`.github/workflows/pages.yml` builds the site into `_site` and deploys it with
GitHub Pages Actions on every push to `main`, on a twice-daily schedule around
07:00 and 19:00 Danish time (with a small random delay), and on manual
dispatch.

Add these repository secrets under **Settings → Secrets and variables → Actions**:

- `DR_EMAIL`
- `DR_PASSWORD`

## Current shows

The workflow runs with `--recent 50 --recent-days 30 --index-batch 100`: it
picks all unique shows currently present in DRTV's 50-item "Netop tilføjet"
list, all shows whose latest episode is within the last 30 days (using the
persistent `shows_index.json`, refreshed 100 shows per run in a round-robin;
the full DR catalog itself is only re-listed weekly),
plus every show in the built-in `SHOWS` list (all 18 are pinned via
`PINNED_SLUGS`, including Frank & Kastaniegaarden, TVA, Horisont, Kommissionen
and Bluey). All seasons are included by default (`--latest-seasons 0`). For a
fixed list without recent discovery, edit `SHOWS` in `drtvnu_poc.py` and run
without `--recent`/`--recent-days`.

The root `index.html` is a short warning landing page; the show list lives at
`shows.html`.
