# AGENTS.md

## Project overview

`drtvnu` generates video podcast RSS feeds for a small set of DRTV shows and
publishes them as a static site at <https://drtvnu.github.io> via GitHub
Actions and GitHub Pages.

- The generator logs into DR (`DR_EMAIL` / `DR_PASSWORD`), reads catalog and
  stream data from `api.drtv-platform.dr.dk`, and writes one RSS feed per show
  plus `index.html`.
- Feeds contain direct DR HLS `.m3u8` URLs as enclosures. No transcoding and no
  re-hosting.
- Current scope: the workflow uses `--recent 50 --recent-days 30 --index-batch 100`
  to pick all unique shows currently present in DRTV's 50-item "Netop tilføjet"
  list (`RECENT_LIST_ID` in `drtvnu_poc.py`), all shows whose latest episode is
  within 30 days (from persistent `shows_index.json`, refreshed 100 shows per
  run; the full catalog is refreshed weekly), plus every show in the built-in
  `SHOWS` list (18 shows, all pinned via
  `PINNED_SLUGS`, including Frank & Kastaniegaarden, TVA, Horisont, Kommissionen
  and Bluey). The built-in `SHOWS` list is also the fallback when running
  without `--recent`/`--recent-days`. All seasons are included by default
  (`--latest-seasons 0`). Root `index.html` is the warning landing page; the
  show list is `shows.html`.

## Privacy and anonymity rules

The public repository is owned by the `drtvnu` GitHub account and must stay
anonymous. Never put the maintainer's real name, personal email, personal
GitHub handle, local username, or home-directory path into anything that is
committed, pushed, uploaded, or posted.

- Always commit with the repo-local identity:
  - `user.name = drtvnu`
  - `user.email = 372039065+drtvnu@users.noreply.github.com`
- Repo-local git config is already set to this identity. Do not replace it
  with the machine's global identity. In a fresh clone, set local config
  before committing.
- Never modify global git config for this project.
- Never commit `.env`, `.auth/`, `tokens.json`, cookies, credentials, SSH
  keys, private paths, or any file containing personal identifiers. These are
  gitignored; keep them that way.
- Do not hardcode machine-specific or home-directory paths in tracked files.
  Use `PATH` lookups (for example, `shutil.which("agent-browser")`).
- Before committing or pushing, verify the identity and tracked contents:
  - `git log -1 --format='%an <%ae> | %cn <%ce>'`
  - `git status --short` (no secrets or ignored files staged)
  - scan the diff for personal names, emails, handles, and `/home/...` paths.
- If a personal identifier ever reaches GitHub, a force-push is not enough:
  GitHub keeps the old commit reachable by SHA. Either delete and recreate the
  repository or have GitHub Support purge it; then verify the old SHA returns
  `422 No commit found` and that the contributors API only lists `drtvnu`.

## Repository layout

- `drtvnu_poc.py` — authentication, catalog fetching, stream lookup, RSS
  generation, and static index generation.
- `.github/workflows/pages.yml` — builds `_site` on push/schedule/manual
  dispatch and deploys it with GitHub Pages Actions.
- `README.md` — usage and deployment notes.
- `.gitignore` — excludes `.env`, `.auth/`, `__pycache__/`, `out/`, `_site/`.

## Authentication and secrets

- Local credentials live in `.env` (`DR_EMAIL`, `DR_PASSWORD`); tokens live in
  `.auth/tokens.json`. Both are local-only and must never be committed.
- GitHub Actions uses repository secrets `DR_EMAIL` and `DR_PASSWORD`.
- CI logs in headlessly with `agent-browser` on every run. OIDC refresh tokens
  rotate and invalidate the previous token, so do not rely on a fixed refresh
  token secret for recurring CI runs.
- Tokens/session data are only sent to DR endpoints (`login.dr.dk`,
  `api.drtv-platform.dr.dk`) or handled by the local browser login helper.

## Development notes

- Local run: `python3 drtvnu_poc.py out` (requires `agent-browser` on `PATH`).
  Use `--recent N` for the newest shows from "Netop tilføjet";
  `--verify-streams` adds slow manifest HEAD checks (off by default);
  `--full-refresh` ignores the published-feed cache and re-fetches everything.
  Known episodes are reused from `drtvnu.github.io/<slug>/feed.xml` and only new
  episodes/changed seasons hit DR. Shows and episodes are fetched concurrently
  via thread pools.
- `write_index()` assumes the site is served from `https://drtvnu.github.io/`.
  It writes `index.html` (warning landing), `shows.html` (show list),
  `watch.html` (standalone HLS player); RSS item `<link>` URLs point at
  `watch.html?show=<slug>&episode=<guid>` and channel links at
  `shows.html#<slug>`.
- `shows_index.json` is tracked and updated by the workflow each run (100 shows
  refreshed round-robin; active shows are refreshed for free while building
  their feeds); keep its commit identity anonymous.
- When changing shows or episodes, keep feed generation resilient: skip items
  without an available offer or a working manifest instead of failing the
  whole run.
- Keep the workflow free of steps that commit generated files; the site is
  deployed as a Pages artifact from `_site`.
