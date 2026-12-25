#!/usr/bin/env python3
"""Proof of concept: generate video podcast RSS feeds from DRTV.

Authenticates with the DR account from .env, pulls catalog metadata and
full-episode HLS stream URLs from api.drtv-platform.dr.dk, and writes RSS 2.0
feeds whose enclosures point directly at DR's m3u8 manifests.

No transcoding and no re-hosting: only XML feeds are written.
"""

import argparse
import base64
import gzip
import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime, parsedate_to_datetime
from html import unescape
from pathlib import Path
from xml.sax.saxutils import escape
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

ROOT = Path(__file__).resolve().parent
AUTH_FILE = ROOT / ".auth" / "tokens.json"
ENV_FILE = ROOT / ".env"
SHOWS_INDEX_FILE = ROOT / "shows_index.json"

SITE_BASE = "https://drtvnu.github.io"
API_BASE = "https://api.drtv-platform.dr.dk/api"
OIDC_BASE = "https://login.dr.dk/oidc"
OIDC_CLIENT_ID = "283ba39a2cf31d3b81e922b8"
OIDC_SCOPES = "openid profile tracking roles offline_access"
RECENT_LIST_ID = "d6282908-3b08-8557-ac0f-1b610760547c"  # DRTV "Netop tilføjet"
RECENT_LIST_SIZE = 50
SHOW_WORKERS = 4
EPISODE_WORKERS = 4
INDEX_BATCH_WORKERS = 4
CATALOG_REFRESH_DAYS = 7

SHOWS = [
    {"slug": "de-naeste", "path": "/serie/de-naeste_634934"},
    {"slug": "frank-and-kastaniegaarden", "path": "/serie/frank-and-kastaniegaarden_6954"},
    {"slug": "spise-med-price", "path": "/serie/spise-med-price_43537"},
    {"slug": "titanic-sinks-tonight", "path": "/serie/titanic-sinks-tonight_599031"},
    {"slug": "a-tale-of-two-cities", "path": "/serie/a-tale-of-two-cities_632494"},
    {"slug": "japanimation", "path": "/serie/japanimation_621015"},
    {"slug": "stor-mand", "path": "/serie/stor-mand-_-sandheder-fra-barbershoppen_631637"},
    {"slug": "den-store-julefortaelling", "path": "/serie/den-store-julefortaelling_636348"},
    {"slug": "dragehjerter", "path": "/serie/dragehjerter-_-dating-i-nye-roller_629365"},
    {"slug": "boernenes-julekalender", "path": "/serie/boernenes-julekalender_624944"},
    {"slug": "pippi-langstroempe", "path": "/serie/pippi-langstroempe_152187"},
    {"slug": "deadline", "path": "/serie/deadline_7111"},
    {"slug": "tv-avisen", "path": "/serie/tva_358871"},
    {"slug": "horisont", "path": "/serie/horisont_7181"},
    {"slug": "kommissionen", "path": "/serie/kommissionen_589959"},
    {"slug": "bluey", "path": "/serie/bluey_227278"},
    {"slug": "bamses-julerejse", "path": "/serie/bamses-julerejse_626570"},
    {"slug": "nak-and-aed", "path": "/serie/nak-and-aed_7134"},
]

# Every show in the built-in SHOWS list is also pinned when running --recent.
PINNED_SLUGS = {show["slug"] for show in SHOWS}

LIVE_LIST_ID = "77589cbe-69d7-8dc6-88f8-40efaf8a49a3"  # DRTV "Se live tv"

SHOW_GROUPS = [
    ("recent", "Netop tilføjet"),
    ("active", "Senest opdateret"),
    ("pinned", "Faste serier"),
    ("live", "Live"),
]


# --------------------------------------------------------------------------
# Auth: one-time browser login (if needed) -> OIDC refresh -> API token exchange
# --------------------------------------------------------------------------

def load_env():
    env = {}
    if ENV_FILE.exists():
        for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip()
    for key in ("DR_EMAIL", "DR_PASSWORD"):
        if os.environ.get(key):
            env[key] = os.environ[key]
    return env


def save_tokens(oidc, session):
    AUTH_FILE.parent.mkdir(parents=True, exist_ok=True)
    try:
        AUTH_FILE.parent.chmod(0o700)
    except OSError:
        pass
    tmp = AUTH_FILE.with_suffix(".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump({"oidc": oidc, "session": session}, f, indent=2)
    tmp.replace(AUTH_FILE)


def load_tokens():
    if not AUTH_FILE.exists():
        return None, None
    data = json.loads(AUTH_FILE.read_text(encoding="utf-8"))
    return data.get("oidc"), data.get("session")


def jwt_exp(jwt):
    try:
        payload = jwt.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return int(json.loads(base64.urlsafe_b64decode(payload)).get("exp", 0))
    except Exception:
        return 0


def http_json(url, data=None, headers=None, form=False, timeout=20):
    hdrs = {
        "User-Agent": "Mozilla/5.0",
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
    }
    if headers:
        hdrs.update(headers)
    body = None
    if data is not None:
        if form:
            body = urllib.parse.urlencode(data).encode()
            hdrs["Content-Type"] = "application/x-www-form-urlencoded"
        else:
            body = json.dumps(data).encode()
            hdrs["Content-Type"] = "application/json"
    req = urllib.request.Request(
        url, data=body, headers=hdrs, method="POST" if data is not None else "GET"
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if "gzip" in (resp.headers.get("Content-Encoding") or "").lower():
            return json.loads(gzip.decompress(resp.read()))
        return json.load(resp)


def agent(*args, check=True):
    exe = shutil.which("agent-browser") or "agent-browser"
    cmd = [exe, *args]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    if check and res.returncode != 0:
        raise RuntimeError(f"agent-browser failed: {res.stderr.strip()[:300]}")
    return res.stdout


def login_with_browser():
    """Drive login.dr.dk with the credentials from env/.env, retrying once on
    failure and logging redacted page diagnostics if the form is missing."""
    env = load_env()
    email = env.get("DR_EMAIL")
    password = env.get("DR_PASSWORD")
    if not email or not password:
        raise RuntimeError("No saved tokens and DR_EMAIL/DR_PASSWORD missing from .env")

    def make_url():
        verifier = secrets.token_urlsafe(48)
        challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
            .rstrip(b"=")
            .decode()
        )
        state = secrets.token_hex(8)
        query = urllib.parse.urlencode(
            {
                "client_id": OIDC_CLIENT_ID,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
                "redirect_uri": "https://www.dr.dk/drtv/callback",
                "state": state,
                "response_type": "code",
                "scope": "openid profile tracking roles offline_access",
                "nonce": secrets.token_hex(8),
            }
        )
        return f"{OIDC_BASE}/authorize?{query}"

    def ref_for(pattern, snap):
        m = re.search(pattern + r"[^\n]*ref=(e\d+)\]", snap)
        if not m:
            raise RuntimeError(f"Login form element not found: {pattern}")
        return m.group(1)

    def redact(text):
        return text.replace(email, "***").replace(password, "***")

    def log_diagnostic(session, stage):
        try:
            cur = agent("--session", session, "get", "url", check=False).strip()
        except Exception:
            cur = "(unknown)"
        try:
            snap = agent("--session", session, "snapshot", "-i", check=False)
        except Exception as e:
            snap = f"(snapshot failed: {e})"
        safe_cur = cur.split("?", 1)[0]
        print(f"login debug [{stage}]: url={redact(safe_cur)}", file=sys.stderr)
        print(f"login debug [{stage}] snapshot:\n{redact(snap)[:1600]}", file=sys.stderr)

    def login_once():
        url = make_url()
        session = "drtvnu-login-" + secrets.token_hex(4)
        stage = "open"
        try:
            agent("--session", session, "open", url)
            stage = "email-form"
            snap = ""
            for _ in range(20):
                snap = agent("--session", session, "snapshot", "-i")
                if 'textbox "E-mail"' in snap:
                    break
                time.sleep(0.5)
            if 'textbox "E-mail"' not in snap:
                raise RuntimeError("Email form did not appear (stage: email-form)")
            email_ref = ref_for(r'textbox "E-mail"', snap)
            agent("--session", session, "fill", "@" + email_ref, email)
            next_ref = ref_for(r'button "NÆSTE"', snap)
            agent("--session", session, "click", "@" + next_ref)
            stage = "password-form"
            snap = ""
            for _ in range(30):
                time.sleep(0.5)
                snap = agent("--session", session, "snapshot", "-i")
                if 'textbox "Kodeord"' in snap:
                    break
            if 'textbox "Kodeord"' not in snap:
                raise RuntimeError("Password step did not appear (MitID or other challenge?)")
            pass_ref = ref_for(r'textbox "Kodeord"', snap)
            agent("--session", session, "fill", "@" + pass_ref, password)
            login_ref = ref_for(r'button "LOG IND"', snap)
            agent("--session", session, "click", "@" + login_ref)
            stage = "after-login"
            cur = ""
            for _ in range(40):
                time.sleep(0.5)
                cur = agent("--session", session, "get", "url").strip()
                if "dr.dk/drtv" in cur and "login.dr.dk" not in cur:
                    break
            if "dr.dk/drtv" not in cur or "login.dr.dk" in cur:
                raise RuntimeError(
                    f"Login did not return to DRTV (url: {redact(cur.split('?', 1)[0])})"
                )
            stage = "token-storage"
            raw_oidc = ""
            raw_sess = ""
            for _ in range(30):
                time.sleep(0.5)
                raw_oidc = agent(
                    "--session", session, "eval", "localStorage.getItem('oidc.tokens')"
                ).strip()
                raw_sess = agent(
                    "--session", session, "eval", "localStorage.getItem('session.tokens')"
                ).strip()
                if raw_oidc and raw_oidc not in ("null", "undefined") and "refreshToken" in raw_oidc:
                    break
            if not raw_oidc or raw_oidc in ("null", "undefined") or "refreshToken" not in raw_oidc:
                raise RuntimeError("OIDC tokens did not appear in localStorage after login")
            return raw_oidc, raw_sess
        except Exception:
            log_diagnostic(session, stage)
            raise
        finally:
            agent("--session", session, "close", check=False)

    def decode(raw):
        try:
            value = json.loads(raw)
            if isinstance(value, str):
                value = json.loads(value)
            return value
        except Exception:
            return None

    last_error = None
    for attempt in (1, 2):
        try:
            raw_oidc, raw_sess = login_once()
            oidc = decode(raw_oidc)
            session_tokens = decode(raw_sess)
            if not oidc or not oidc.get("refreshToken"):
                raise RuntimeError("Login did not produce OIDC tokens")
            if not isinstance(session_tokens, list):
                session_tokens = []
            save_tokens(oidc, session_tokens)
            return oidc, session_tokens
        except Exception as e:
            last_error = e
            print(f"login attempt {attempt} failed: {e}", file=sys.stderr)
            if attempt == 1:
                time.sleep(2)
    raise RuntimeError(f"Browser login failed after 2 attempts: {last_error}")


def refresh_oidc(oidc):
    res = http_json(
        f"{OIDC_BASE}/token",
        {
            "grant_type": "refresh_token",
            "refresh_token": oidc["refreshToken"],
            "client_id": OIDC_CLIENT_ID,
        },
        form=True,
    )
    return {
        "accessToken": res["access_token"],
        "identityToken": res["id_token"],
        "refreshToken": res.get("refresh_token", oidc["refreshToken"]),
    }


def exchange_session(oidc):
    res = http_json(
        f"{API_BASE}/authorization/exchange?{urllib.parse.urlencode({'lang': 'da', 'ff': 'idp,ldp,rpt'})}",
        {
            "accessToken": oidc["accessToken"],
            "identityToken": oidc["identityToken"],
            "scopes": ["Catalog"],
        },
        headers={"Origin": "https://www.dr.dk", "Referer": "https://www.dr.dk/"},
    )
    return [
        {
            "type": item.get("TokenType"),
            "value": item.get("Token"),
            "expirationDate": item.get("Expires"),
            "refreshable": item.get("IsRefreshable"),
        }
        for item in res
    ]


def get_session_token():
    oidc, session = load_tokens()
    if not oidc or not oidc.get("refreshToken"):
        oidc, session = login_with_browser()

    now = int(time.time())
    if jwt_exp(oidc.get("accessToken", "")) < now + 120:
        try:
            oidc = refresh_oidc(oidc)
            session = []
            save_tokens(oidc, session)
        except Exception as e:
            print(f"refresh failed ({e}); doing browser login", file=sys.stderr)
            oidc, session = login_with_browser()

    session_exp = 0
    token = None
    for item in session or []:
        if item.get("type") in ("UserProfile", "UserAccount") and item.get("value"):
            token = item["value"]
            session_exp = max(session_exp, jwt_exp(item["value"]))
    if not token or session_exp < now + 60:
        session = exchange_session(oidc)
        token = None
        for item in session:
            if item.get("type") in ("UserProfile", "UserAccount") and item.get("value"):
                token = item["value"]
        save_tokens(oidc, session)
    if not token:
        raise RuntimeError("No session token available after exchange")
    return token


# --------------------------------------------------------------------------
# Catalog and streams
# --------------------------------------------------------------------------

def api_headers(token):
    return {
        "User-Agent": "Mozilla/5.0",
        "Accept": "application/json",
        "Origin": "https://www.dr.dk",
        "Referer": "https://www.dr.dk/",
        "authorization": "Bearer " + token,
    }


def common_query():
    return {
        "device": "web_browser",
        "lang": "da",
        "sub": "registered",
        "ff": "idp,ldp,rpt",
        "geoLocation": "dk",
        "isDeviceAbroad": "false",
        "segments": "drtv,optedin",
    }


def fetch_page(token, path):
    query = common_query()
    query.update(
        {
            "path": path,
            "item_detail_expand": "all",
            "max_list_prefetch": "3",
            "list_page_size": "24",
            "text_entry_format": "html",
        }
    )
    return http_json(
        f"{API_BASE}/page?{urllib.parse.urlencode(query)}",
        headers=api_headers(token),
    )


def fetch_item(token, item_id):
    return http_json(
        f"{API_BASE}/items/{item_id}?{urllib.parse.urlencode(common_query())}",
        headers=api_headers(token),
    )


def collect_episode_dicts(obj, acc):
    if isinstance(obj, dict):
        if obj.get("type") == "episode" and obj.get("id"):
            acc.setdefault(obj["id"], obj)
        for value in obj.values():
            collect_episode_dicts(value, acc)
    elif isinstance(obj, list):
        for value in obj:
            collect_episode_dicts(value, acc)
    return acc


def slug_from_show_path(path):
    segment = path.rstrip("/").split("/")[-1]
    match = re.match(r"^(.*)_\d+$", segment)
    return match.group(1) if match else segment


def discover_live_channels(token):
    query = common_query()
    query.update({"page": "1", "page_size": "50", "order": "Desc"})
    res = http_json(
        f"{API_BASE}/lists/{LIVE_LIST_ID}?{urllib.parse.urlencode(query)}",
        headers=api_headers(token),
    )
    channels = []
    seen_slugs = set()
    for item in res.get("items") or []:
        path = item.get("path") or ""
        if not path.startswith("/kanal/"):
            continue
        path_id = path.strip("/").split("/")[-1]
        channel_id = item.get("id") or path_id
        slug = slug_from_show_path(path)
        if not channel_id or not slug or slug in seen_slugs:
            continue
        custom = item.get("customFields") or {}
        stream_url = (
            custom.get("hlsURL")
            or custom.get("hlsWithSubtitlesURL")
            or custom.get("hlsURLEu")
        )
        if not isinstance(stream_url, str) or ".m3u8" not in stream_url:
            continue
        title = (
            custom.get("BrandingChannelDisplayName")
            or item.get("title")
            or item.get("name")
            or slug
        )
        description = (
            item.get("shortDescription")
            or item.get("description")
            or ""
        )
        if not description or description.strip().lower() == "ingen beskrivelse":
            description = f"Direkte TV fra {title}."
        images = item.get("images") or {}
        image = images.get("tile") or images.get("wallpaper") or ""
        seen_slugs.add(slug)
        channels.append(
            {
                "slug": slug,
                "title": title,
                "channel_id": channel_id,
                "stream_url": stream_url,
                "description": description,
                "image": image,
            }
        )
    return channels


def discover_recent_shows(token, limit, show_path_by_id=None):
    """Pick the newest unique shows from DRTV's 'Netop tilføjet' list."""
    query = common_query()
    query.update({"page": "1", "page_size": str(RECENT_LIST_SIZE), "order": "Desc"})
    res = http_json(
        f"{API_BASE}/lists/{RECENT_LIST_ID}?{urllib.parse.urlencode(query)}",
        headers=api_headers(token),
    )
    items = res.get("items") or []
    shows = []
    seen_paths = set()
    seen_slugs = set()
    show_path_by_id = dict(show_path_by_id or {})
    for item in items:
        if len(shows) >= limit:
            break
        item_type = item.get("type")
        path = None
        if item_type == "show":
            path = item.get("path")
        elif item_type == "episode":
            show_id = item.get("showId")
            if not show_id:
                try:
                    full = fetch_item(token, item["id"])
                    show_id = full.get("showId")
                except Exception as e:
                    print(f"  recent: skip episode {item.get('id')}: {e}", file=sys.stderr)
                    continue
            if not show_id:
                continue
            path = show_path_by_id.get(show_id)
            if not path:
                try:
                    show = fetch_item(token, show_id)
                    path = show.get("path")
                    if path:
                        show_path_by_id[show_id] = path
                except Exception as e:
                    print(f"  recent: skip show {show_id}: {e}", file=sys.stderr)
                    continue
        else:
            continue
        if not path or not path.startswith("/serie/"):
            continue
        if path in seen_paths:
            continue
        slug = slug_from_show_path(path)
        if not slug or slug in seen_slugs:
            continue
        seen_paths.add(path)
        seen_slugs.add(slug)
        shows.append({"slug": slug, "path": path, "recent": True})
    return shows


def load_shows_index():
    default = {"batch_offset": 0, "updated_at": None, "catalog_updated_at": None, "shows": {}}
    if not SHOWS_INDEX_FILE.exists():
        return default
    try:
        data = json.loads(SHOWS_INDEX_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or not isinstance(data.get("shows"), dict):
            return default
        data.setdefault("batch_offset", 0)
        data.setdefault("updated_at", None)
        data.setdefault("catalog_updated_at", None)
        return data
    except Exception as e:
        print(f"shows_index: could not read index: {e}", file=sys.stderr)
        return default


def save_shows_index(index):
    index["updated_at"] = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    index["shows"] = {path: index["shows"][path] for path in sorted(index["shows"])}
    SHOWS_INDEX_FILE.write_text(json.dumps(index, ensure_ascii=False, indent=2, sort_keys=False) + "\n", encoding="utf-8")


def fetch_all_show_paths(token):
    query = common_query()
    query.update({
        "path": "/kategorier/a-aa",
        "item_detail_expand": "all",
        "max_list_prefetch": "3",
        "list_page_size": "24",
        "text_entry_format": "html",
    })
    data = http_json(
        f"{API_BASE}/page?{urllib.parse.urlencode(query)}",
        headers=api_headers(token),
    )
    paths = {}
    for entry in data.get("entries") or []:
        lst = entry.get("list")
        if not lst:
            continue
        title = entry.get("title") or lst.get("title") or ""
        item_types = lst.get("itemTypes") or []
        if title in ("A - Å | Kategorier", "Flere kategorier") or item_types == ["link"]:
            continue
        list_id = lst.get("id")
        if not list_id:
            continue
        page = 1
        while True:
            q = common_query()
            q.update({"page": str(page), "page_size": "200", "order": "Desc"})
            res = http_json(
                f"{API_BASE}/lists/{list_id}?{urllib.parse.urlencode(q)}",
                headers=api_headers(token),
            )
            items = res.get("items") or []
            for item in items:
                if item.get("type") == "show":
                    path = item.get("path") or ""
                    if path.startswith("/serie/"):
                        paths[path] = {
                            "title": item.get("title") or "",
                            "id": item.get("id") or item.get("showId") or "",
                        }
            paging = res.get("paging") or {}
            if paging.get("next") and items:
                page += 1
            else:
                break
    return paths


def latest_episode_from_page(data):
    found = {}
    collect_episode_dicts(data, found)
    latest = None
    latest_title = None
    for ep in found.values():
        dt = parse_date((ep.get("customFields") or {}).get("AvailableFrom"))
        if dt and (latest is None or dt > latest):
            latest = dt
            latest_title = ep.get("title")
    return (latest.isoformat() if latest else None), latest_title


def scan_show_latest(token, path):
    try:
        data = fetch_page(token, path)
        return latest_episode_from_page(data)
    except Exception as e:
        print(f"shows_index: skip {path}: {e}", file=sys.stderr)
        return None, None


def show_id_path_map(index):
    return {
        info["id"]: path
        for path, info in (index or {}).get("shows", {}).items()
        if isinstance(info, dict) and info.get("id")
    }


def catalog_is_fresh(index):
    synced = parse_date(index.get("catalog_updated_at"))
    if not synced:
        return False
    return datetime.now(timezone.utc) - synced < timedelta(days=CATALOG_REFRESH_DAYS)


def refresh_shows_index(token, batch_size):
    index = load_shows_index()
    shows = index["shows"]
    if not catalog_is_fresh(index):
        try:
            catalog = fetch_all_show_paths(token)
        except Exception as e:
            print(f"shows_index: could not refresh catalog: {e}", file=sys.stderr)
        else:
            index["catalog_updated_at"] = datetime.now(timezone.utc).replace(
                microsecond=0
            ).isoformat().replace("+00:00", "Z")
            for path, info in catalog.items():
                if isinstance(info, dict):
                    title = info.get("title") or ""
                    show_id = info.get("id") or ""
                else:
                    title = info or ""
                    show_id = ""
                if path not in shows:
                    entry = {"title": title, "latest": None, "latest_title": None}
                    shows[path] = entry
                else:
                    entry = shows[path]
                if title and not entry.get("title"):
                    entry["title"] = title
                if show_id and entry.get("id") != show_id:
                    entry["id"] = show_id
    else:
        print("shows_index: catalog is fresh, skipping catalog refresh", flush=True)
    paths = sorted(shows)
    if not paths:
        save_shows_index(index)
        return index
    batch_size = max(1, batch_size)
    offset = int(index.get("batch_offset") or 0) % len(paths)
    count = min(batch_size, len(paths))
    batch_paths = [paths[(offset + i) % len(paths)] for i in range(count)]
    print(f"shows_index: refreshing {count} of {len(paths)} shows from offset {offset}", flush=True)
    with ThreadPoolExecutor(max_workers=INDEX_BATCH_WORKERS) as pool:
        futures = {pool.submit(scan_show_latest, token, path): path for path in batch_paths}
        for future in as_completed(futures):
            path = futures[future]
            try:
                latest, latest_title = future.result()
            except Exception as e:
                print(f"shows_index: skip {path}: {e}", file=sys.stderr)
                continue
            entry = shows.setdefault(path, {"title": "", "latest": None, "latest_title": None})
            entry["latest"] = latest
            entry["latest_title"] = latest_title
    index["batch_offset"] = (offset + count) % len(paths)
    save_shows_index(index)
    return index


def find_recent_day_shows(token, recent_days, batch_size):
    index = refresh_shows_index(token, batch_size)
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(days=recent_days)
    max_allowed = now + timedelta(days=1)
    selected = []
    for path, info in index["shows"].items():
        latest = parse_date(info.get("latest"))
        if not latest or latest < cutoff or latest > max_allowed:
            continue
        slug = slug_from_show_path(path)
        if not slug:
            continue
        selected.append({
            "slug": slug,
            "path": path,
            "latest": latest,
            "recent": False,
        })
    selected.sort(key=lambda show: show["latest"], reverse=True)
    return [
        {"slug": show["slug"], "path": show["path"], "recent": False, "group": "active"}
        for show in selected
    ]


def manifest_ok(url):
    try:
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status == 200
    except Exception:
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": "Mozilla/5.0", "Range": "bytes=0-255"}
            )
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.status in (200, 206)
        except Exception:
            return False


def fetch_stream(token, item_id, verify=False):
    query = common_query()
    query.update({"delivery": "stream", "resolution": "HD-1080", "formats": "hls"})
    streams = http_json(
        f"{API_BASE}/account/items/{item_id}/videos?{urllib.parse.urlencode(query)}",
        headers=api_headers(token),
    )
    if not isinstance(streams, list):
        return None
    streams = [s for s in streams if s.get("url")]
    streams.sort(key=lambda s: 0 if s.get("accessService") == "StandardVideo" else 1)
    for stream in streams:
        if not verify or manifest_ok(stream["url"]):
            return stream
    return None


# --------------------------------------------------------------------------
# Feed generation
# --------------------------------------------------------------------------

def parse_date(value):
    if not value:
        return None
    try:
        cleaned = re.sub(r"\.\d+", "", str(value))
        dt = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def format_duration(seconds):
    if not seconds:
        return ""
    seconds = int(seconds)
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def parse_feed_pubdate(text):
    if not text:
        return datetime(1970, 1, 1, tzinfo=timezone.utc)
    try:
        dt = parsedate_to_datetime(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return datetime(1970, 1, 1, tzinfo=timezone.utc)


def load_cached_items(slug):
    """Read previously published feed items from the live site as a cache."""
    url = f"{SITE_BASE}/{slug}/feed.xml"
    try:
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0", "Cache-Control": "no-cache"},
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            xml_text = resp.read().decode("utf-8")
    except Exception as e:
        print(f"  cache: no live feed for {slug}: {e}", file=sys.stderr)
        return {}
    items = {}
    for match in re.finditer(r"<item>.*?</item>", xml_text, re.S):
        block = match.group(0)
        guid_match = re.search(r"<guid[^>]*>(.*?)</guid>", block, re.S)
        if not guid_match:
            continue
        guid = guid_match.group(1).strip()
        season_match = re.search(r"<itunes:season>(\d+)</itunes:season>", block)
        season = int(season_match.group(1)) if season_match else None
        pub_match = re.search(r"<pubDate>(.*?)</pubDate>", block, re.S)
        pub = parse_feed_pubdate(pub_match.group(1).strip() if pub_match else "")
        items[guid] = {
            "guid": guid,
            "season": season,
            "pub": pub,
            "xml": "    " + block,
        }
    return items


def render_item_block(entry, slug):
    item = entry["item"]
    stream = entry["stream"]
    title = item.get("title") or ""
    ep_title = item.get("contextualTitle") or item.get("episodeName") or ""
    description = item.get("description") or item.get("shortDescription") or ""
    season_num = entry["seasonNumber"]
    ep_num = item.get("episodeNumber")
    duration = item.get("duration")
    pub = parse_date((item.get("customFields") or {}).get("AvailableFrom"))
    guid = item.get("customId") or str(item.get("id"))
    link = (
        f"{SITE_BASE}/watch.html?show={urllib.parse.quote(slug)}"
        f"&episode={urllib.parse.quote(guid)}"
    )
    item_image = (item.get("images") or {}).get("tile") or (item.get("images") or {}).get("wallpaper") or ""
    lines = [
        "    <item>",
        f"      <title>{escape(title)}</title>",
        f"      <guid isPermaLink=\"false\">{escape(guid)}</guid>",
        f"      <link>{escape(link)}</link>",
        f"      <description>{escape(description)}</description>",
        f'      <enclosure url="{escape(stream["url"])}" type="application/vnd.apple.mpegurl" length="0"/>',
        f'      <media:content url="{escape(stream["url"])}" type="video/hls" medium="video"/>',
    ]
    for sub in stream.get("subtitles") or []:
        sub_url = sub.get("link") or sub.get("url")
        if sub_url:
            lang = sub.get("language") or "da"
            lines.append(
                f'      <media:subTitle href="{escape(sub_url)}" lang="{escape(lang)}"/>'
            )
    if pub:
        lines.append(f"      <pubDate>{format_datetime(pub)}</pubDate>")
    if duration:
        lines.append(f"      <itunes:duration>{escape(format_duration(duration))}</itunes:duration>")
    if season_num is not None:
        try:
            lines.append(f"      <itunes:season>{int(season_num)}</itunes:season>")
        except (TypeError, ValueError):
            pass
    if ep_num is not None:
        try:
            lines.append(f"      <itunes:episode>{int(ep_num)}</itunes:episode>")
            lines.append("      <itunes:episodeType>full</itunes:episodeType>")
        except (TypeError, ValueError):
            pass
    if ep_title:
        lines.append(f"      <itunes:subtitle>{escape(ep_title)}</itunes:subtitle>")
    if item_image:
        lines.append(f'      <itunes:image href="{escape(item_image)}"/>')
    lines.append("    </item>")
    return "\n".join(lines), pub or datetime(1970, 1, 1, tzinfo=timezone.utc)


def build_feed(show, token, latest_seasons, output_dir, verify_streams=False, full_refresh=False):
    slug = show["slug"]
    series = fetch_page(token, show["path"])
    latest, latest_title = latest_episode_from_page(series)
    series_item = series.get("item") or {}
    show_info = series_item.get("show") or series_item
    seasons = ((show_info.get("seasons") or {}).get("items")) or [series_item]
    if latest_seasons:
        seasons = seasons[:latest_seasons]

    cached_items = {} if full_refresh else load_cached_items(slug)
    cached_by_season = {}
    for cached in cached_items.values():
        cached_by_season.setdefault(cached["season"], []).append(cached)

    season_num_by_id = {}
    final_items = {}
    reused = 0
    new_count = 0
    season_fetches = 0

    def process_episode(eid, ep):
        item = fetch_item(token, eid)
        offers = item.get("offers") or []
        if not any(o.get("availability") == "Available" for o in offers):
            return None
        stream = fetch_stream(token, eid, verify=verify_streams)
        if not stream:
            print(f"  no playable stream for {eid} ({item.get('title')})", file=sys.stderr)
            return None
        return {
            "item": item,
            "stream": stream,
            "seasonNumber": item.get("seasonNumber")
            or season_num_by_id.get(item.get("seasonId"))
            or ep.get("seasonNumber"),
        }

    for season in seasons:
        season_num = season.get("seasonNumber")
        season_num_by_id[season.get("id")] = season_num
        cached_for_season = cached_by_season.get(season_num, []) if season_num is not None else []
        available_count = season.get("availableEpisodeCount")
        if available_count is None:
            available_count = season.get("episodeCount")
        try:
            available_count = int(available_count) if available_count is not None else None
        except (TypeError, ValueError):
            available_count = None

        if cached_for_season and available_count is not None and len(cached_for_season) == available_count:
            for cached in cached_for_season:
                final_items[cached["guid"]] = {"xml": cached["xml"], "pub": cached["pub"]}
            reused += len(cached_for_season)
            continue

        try:
            data = fetch_page(token, season["path"])
            season_fetches += 1
        except Exception as e:
            print(f"  skip season {season.get('id')}: {e}", file=sys.stderr)
            continue
        found = {}
        collect_episode_dicts(data, found)
        page_episodes = {}
        for eid, ep in found.items():
            guid = ep.get("customId")
            if not guid:
                continue
            offers = ep.get("offers") or []
            if offers and not any(o.get("availability") == "Available" for o in offers):
                continue
            page_episodes[guid] = (eid, ep)

        new_candidates = []
        for guid, (eid, ep) in page_episodes.items():
            cached = cached_items.get(guid)
            if cached:
                final_items[guid] = {"xml": cached["xml"], "pub": cached["pub"]}
                reused += 1
            else:
                new_candidates.append((guid, eid, ep))

        if new_candidates:
            with ThreadPoolExecutor(max_workers=EPISODE_WORKERS) as pool:
                futures = {
                    pool.submit(process_episode, eid, ep): (guid, eid)
                    for guid, eid, ep in new_candidates
                }
                for future in as_completed(futures):
                    guid, eid = futures[future]
                    try:
                        entry = future.result()
                        if not entry:
                            continue
                        block, pub = render_item_block(entry, slug)
                        block_guid = entry["item"].get("customId") or str(entry["item"].get("id"))
                        final_items[block_guid] = {"xml": block, "pub": pub}
                        new_count += 1
                    except Exception as e:
                        print(f"  skip episode {eid}: {e}", file=sys.stderr)

    sorted_items = sorted(
        final_items.values(),
        key=lambda item: item["pub"] or datetime(1970, 1, 1, tzinfo=timezone.utc),
        reverse=True,
    )

    channel_title = show_info.get("title") or slug
    channel_desc = show_info.get("description") or ""
    channel_link = f"{SITE_BASE}/shows.html#{urllib.parse.quote(slug)}"
    images = show_info.get("images") or {}
    channel_image = images.get("wallpaper") or images.get("tile") or ""

    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd" '
        'xmlns:media="http://search.yahoo.com/mrss/" '
        'xmlns:atom="http://www.w3.org/2005/Atom">',
        "  <channel>",
        f"    <title>{escape(channel_title)}</title>",
        f"    <link>{escape(channel_link)}</link>",
        f"    <description>{escape(channel_desc)}</description>",
        "    <language>da</language>",
        "    <itunes:author>DR</itunes:author>",
        "    <itunes:explicit>false</itunes:explicit>",
        '    <itunes:category text="TV &amp; Film"/>',
    ]
    if channel_image:
        lines += [
            f'    <itunes:image href="{escape(channel_image)}"/>',
            f"    <image><url>{escape(channel_image)}</url><title>{escape(channel_title)}</title><link>{escape(channel_link)}</link></image>",
        ]
    for item in sorted_items:
        lines.append(item["xml"])

    lines += ["  </channel>", "</rss>", ""]
    feed_dir = output_dir / slug
    feed_dir.mkdir(parents=True, exist_ok=True)
    (feed_dir / "feed.xml").write_text("\n".join(lines), encoding="utf-8")
    print(
        f"{slug}: {len(sorted_items)} episodes "
        f"({reused} cached, {new_count} new, {season_fetches} season fetches) -> {feed_dir / 'feed.xml'}"
    )
    return {
        "slug": slug,
        "title": channel_title,
        "description": channel_desc,
        "count": len(sorted_items),
        "image": channel_image,
        "recent": bool(show.get("recent")),
        "group": show.get("group") or ("recent" if show.get("recent") else "pinned"),
        "latest": latest,
        "latest_title": latest_title,
    }


def build_live_feed(channel, token, output_dir, verify_streams=False):
    slug = channel["slug"]
    title = channel["title"]
    stream_url = channel.get("stream_url") or ""
    if not stream_url:
        raise RuntimeError(f"no live stream for {title}")
    if verify_streams and not manifest_ok(stream_url):
        raise RuntimeError(f"live stream is not available for {title}")
    description = channel.get("description") or f"Direkte TV fra {title}."
    channel_image = channel.get("image") or ""
    guid = f"{slug}-live"
    item_title = f"{title}: Live"
    link = (
        f"{SITE_BASE}/watch.html?show={urllib.parse.quote(slug)}"
        f"&episode={urllib.parse.quote(guid)}"
    )
    channel_link = f"{SITE_BASE}/shows.html#{urllib.parse.quote(slug)}"
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd" '
        'xmlns:media="http://search.yahoo.com/mrss/" '
        'xmlns:atom="http://www.w3.org/2005/Atom">',
        "  <channel>",
        f"    <title>{escape(title)}</title>",
        f"    <link>{escape(channel_link)}</link>",
        f"    <description>{escape(description)}</description>",
        "    <language>da</language>",
        "    <itunes:author>DR</itunes:author>",
        "    <itunes:explicit>false</itunes:explicit>",
        '    <itunes:category text="TV &amp; Film"/>',
    ]
    if channel_image:
        lines += [
            f'    <itunes:image href="{escape(channel_image)}"/>',
            f"    <image><url>{escape(channel_image)}</url><title>{escape(title)}</title><link>{escape(channel_link)}</link></image>",
        ]
    lines += [
        "    <item>",
        f"      <title>{escape(item_title)}</title>",
        f'      <guid isPermaLink="false">{escape(guid)}</guid>',
        f"      <link>{escape(link)}</link>",
        f"      <description>{escape(description)}</description>",
        f'      <enclosure url="{escape(stream_url)}" type="application/vnd.apple.mpegurl" length="0"/>',
        f'      <media:content url="{escape(stream_url)}" type="video/hls" medium="video"/>',
        "    </item>",
        "  </channel>",
        "</rss>",
        "",
    ]
    feed_dir = output_dir / slug
    feed_dir.mkdir(parents=True, exist_ok=True)
    (feed_dir / "feed.xml").write_text("\n".join(lines), encoding="utf-8")
    print(f"{slug}: live stream -> {feed_dir / 'feed.xml'}")
    return {
        "slug": slug,
        "title": title,
        "description": description,
        "count": 1,
        "count_label": "Live",
        "image": channel_image,
        "recent": False,
        "group": "live",
        "latest": None,
        "latest_title": None,
    }


def write_index(feeds, output_dir):
    now = datetime.now(timezone.utc)
    try:
        local = now.astimezone(ZoneInfo("Europe/Copenhagen"))
        tz_note = "dansk tid"
    except ZoneInfoNotFoundError:
        local = now
        tz_note = "UTC"
    months = [
        "januar", "februar", "marts", "april", "maj", "juni",
        "juli", "august", "september", "oktober", "november", "december",
    ]
    updated_label = (
        f"{local.day}. {months[local.month - 1]} {local.year} "
        f"kl. {local.strftime('%H:%M')} ({tz_note})"
    )

    group_rows = {key: [] for key, _ in SHOW_GROUPS}
    for f in feeds:
        slug = escape(f["slug"])
        title = escape(f["title"])
        title_attr = escape(f["title"], {'"': "&quot;"})
        desc = escape(f.get("description") or "")
        image = escape(f.get("image") or "")
        feed_url = f"{SITE_BASE}/{slug}/feed.xml"
        cover = (
            f'<img class="cover" src="{image}" alt="" loading="lazy">'
            if image
            else '<div class="cover placeholder"></div>'
        )
        group = f.get("group") or ("recent" if f.get("recent") else "pinned")
        if group not in group_rows:
            group = "pinned"
        count_label = f.get("count_label") or f'{f["count"]} afsnit'
        group_rows[group].append(
            f"""      <tr>
        <td class="cover-cell">{cover}</td>
        <td class="name"><div class="name-line"><button class="fav" type="button" data-slug="{slug}" aria-pressed="false" aria-label="Favorit" title="Favorit">☆</button><a class="show-link" href="#{slug}" data-slug="{slug}" data-title="{title_attr}">{title}</a></div><div class="desc">{desc}</div></td>
        <td class="count">{escape(count_label)}</td>
        <td class="actions"><button class="copy" data-url="{escape(feed_url)}">Kopiér feed-URL</button> <a class="button" href="{slug}/feed.xml">RSS</a></td>
      </tr>"""
        )

    groups = [
        (key, label, group_rows[key])
        for key, label in SHOW_GROUPS
        if group_rows[key]
    ]
    html = render_shows_page(groups, updated_label)
    (output_dir / "shows.html").write_text(html, encoding="utf-8")
    write_watch_page(output_dir)
    write_landing_page(output_dir)


def render_shows_page(groups, updated_label):
    template = """<!doctype html>
<html lang="da">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>DRTV som podcasts</title>
  <meta name="description" content="Genudgivelse af DRTV som videopodcasts via RSS, uden forsinkelser.">
  <style>
    :root { color-scheme: light dark; --bg: #f6f7f9; --fg: #1b1f24; --muted: #5b6470; --card: #fff; --line: #e3e7ec; --accent: #b01e24; --soft: #f0f2f5; }
    @media (prefers-color-scheme: dark) { :root { --bg: #121417; --fg: #e8ecf1; --muted: #9aa4b2; --card: #1b1e23; --line: #2a2f36; --accent: #ff6b72; --soft: #20242b; } }
    * { box-sizing: border-box; }
    [hidden] { display: none !important; }
    body { margin: 0; background: var(--bg); color: var(--fg); font: 16px/1.5 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
    main { max-width: 960px; margin: 0 auto; padding: 2.5rem 1.25rem 4rem; }
    h1 { margin: 0 0 .25rem; font-size: 2rem; letter-spacing: -.02em; }
    h2 { margin: 0 0 .35rem; font-size: 1.6rem; letter-spacing: -.01em; }
    .lead { color: var(--muted); margin: 0 0 2rem; max-width: 60ch; }
    .updated { color: var(--muted); font-size: .82rem; margin: -1.25rem 0 1.5rem; }
    .filter-bar { margin: 0 0 1rem; }
    #show-filter { width: 100%; font: inherit; font-size: .95rem; padding: .55rem .8rem; border: 1px solid var(--line); border-radius: 8px; background: var(--card); color: var(--fg); }
    #show-filter::placeholder { color: var(--muted); }
    #show-filter:focus { outline: 2px solid var(--accent); outline-offset: 1px; }
    .filter-empty { color: var(--muted); font-size: .85rem; margin: -.4rem 0 1rem; }
    .panel { background: var(--card); border: 1px solid var(--line); border-radius: 12px; overflow: hidden; }
    table { width: 100%; border-collapse: collapse; }
    td { padding: .9rem 1rem; border-top: 1px solid var(--line); vertical-align: middle; }
    #list-view tbody tr:not(.group-row) { cursor: pointer; }
    #list-view tbody tr:not(.group-row):hover { background: var(--soft); }
    tr:first-child td { border-top: 0; }
    .group-row th { padding: .7rem 1rem .55rem; text-align: left; font-size: .78rem; font-weight: 700; letter-spacing: .05em; text-transform: uppercase; color: var(--muted); background: var(--soft); border-top: 1px solid var(--line); }
    .group-row:first-child th { border-top: 0; }
    .group-row + tr td { border-top: 0; }
    .cover { width: 72px; height: 40px; object-fit: cover; border-radius: 6px; background: var(--line); display: block; }
    .cover.placeholder { display: inline-block; }
    td.cover-cell { width: 72px; padding-right: 0; }
    .name-line { display: flex; align-items: center; flex-wrap: wrap; gap: .3rem; min-width: 0; }
    .badge { display: inline-block; font-size: .68rem; font-weight: 650; line-height: 1.4; padding: .1rem .5rem; border-radius: 999px; white-space: nowrap; background: rgba(176, 30, 36, .12); color: var(--accent); }
    @media (prefers-color-scheme: dark) { .badge-unseen { background: rgba(255, 107, 114, .16); } }
    .ep-title .badge { margin-left: .35rem; vertical-align: middle; }
    .name a { color: inherit; font-weight: 650; text-decoration: none; }
    .name a:hover { color: var(--accent); }
    .fav { border: 0; background: transparent; padding: 0 .15rem; margin: 0; font-size: 1.15rem; line-height: 1; color: var(--muted); cursor: pointer; border-radius: 4px; flex: 0 0 auto; }
    .fav:hover { color: #e0a100; border-color: transparent; }
    .fav.is-fav { color: #e0a100; }
    .detail-title-row { display: flex; align-items: center; gap: .35rem; }
    .detail-title-row .fav { font-size: 1.4rem; }
    .desc { color: var(--muted); font-size: .85rem; margin-top: .15rem; display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; }
    .count { white-space: nowrap; color: var(--muted); font-size: .85rem; text-align: right; }
    .actions { white-space: nowrap; text-align: right; }
    .button, button { font: inherit; font-size: .8rem; border: 1px solid var(--line); background: var(--card); color: var(--fg); border-radius: 7px; padding: .35rem .65rem; cursor: pointer; text-decoration: none; display: inline-block; }
    .button:hover, button:hover { border-color: var(--accent); color: var(--accent); }
    .button:focus-visible, button:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
    .show-header { display: flex; gap: 1rem; align-items: flex-start; margin-bottom: 1.25rem; flex-wrap: wrap; }
    .show-header .button { flex: 0 0 auto; }
    .show-heading { flex: 1; min-width: 240px; }
    .show-heading .lead { margin-bottom: 0; }
    .status { color: var(--muted); padding: 1.25rem; }
    .season-header { padding: .65rem 1rem .5rem; font-size: .78rem; font-weight: 700; letter-spacing: .05em; text-transform: uppercase; color: var(--muted); background: var(--soft); border-top: 1px solid var(--line); }
    .season-header:first-child { border-top: 0; }
    .episode { display: flex; width: 100%; gap: 1rem; align-items: center; text-align: left; border: 0; border-top: 1px solid var(--line); border-radius: 0; background: transparent; color: inherit; text-decoration: none; padding: .9rem 1rem; cursor: pointer; }
    .season-header + .episode { border-top: 0; }
    .episode:hover { background: var(--soft); color: inherit; }
    .ep-thumb { width: 112px; height: 63px; flex: 0 0 auto; border-radius: 6px; object-fit: cover; background: var(--line); display: block; }
    .ep-thumb.placeholder { display: flex; align-items: center; justify-content: center; color: var(--muted); font-size: 1.5rem; }
    .ep-body { flex: 1; min-width: 0; }
    .ep-title { font-weight: 650; }
    .ep-meta { color: var(--muted); font-size: .8rem; margin-top: .1rem; }
    .ep-desc { color: var(--muted); font-size: .85rem; margin-top: .2rem; display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; }
    .ep-play { color: var(--accent); font-size: 1.35rem; flex: 0 0 auto; padding-left: .25rem; }
    footer { margin-top: 1.5rem; color: var(--muted); font-size: .85rem; }
    footer details { margin-top: .75rem; }
    footer summary { cursor: pointer; font-size: .8rem; opacity: .8; }
    footer details p { margin-top: .35rem; }
    footer code { background: var(--card); border: 1px solid var(--line); border-radius: 5px; padding: .1rem .35rem; }
    footer a { color: var(--accent); }
    @media (max-width: 640px) {
      .count { display: none; }
      td { padding: .75rem .65rem; }
      .actions { white-space: normal; }
      .name .desc { -webkit-line-clamp: 3; }
      .ep-thumb { width: 84px; height: 47px; }
      .episode { gap: .7rem; padding: .8rem .65rem; }
      .ep-desc { -webkit-line-clamp: 3; }
    }
  </style>
</head>
<body>
<main>
  <header id="list-view">
    <h1>DRTV som podcasts</h1>
    <p class="lead">Genudgivelse af udvalgte DRTV-serier som videopodcasts via RSS, uden forsinkelser. Feeds indeholder direkte HLS-links (<code>.m3u8</code>) til DR's egen CDN – intet transkodning eller genhosting.</p>
    <p class="updated">Sidst opdateret: __UPDATED__</p>
    <div class="filter-bar">
      <input id="show-filter" type="search" placeholder="Filtrér serier…" aria-label="Filtrér serier" autocomplete="off">
    </div>
    <p id="filter-empty" class="filter-empty" hidden>Ingen serier matcher.</p>
    <div class="panel">
      <table>
        <tbody id="favorites-group" hidden>
          <tr class="group-row"><th colspan="4">Favoritter</th></tr>
        </tbody>
__GROUPS__
      </table>
    </div>
  </header>

  <section id="show-view" hidden>
    <div class="show-header">
      <button id="back-button" class="button" type="button">← Alle serier</button>
      <div class="show-heading">
        <div class="detail-title-row">
          <h2 id="show-title"></h2>
          <button id="show-fav" class="fav" type="button" data-slug="" aria-pressed="false" aria-label="Favorit" title="Favorit">☆</button>
        </div>
        <p id="show-desc" class="lead"></p>
      </div>
    </div>
    <div id="episodes-status" class="status">Indlæser afsnit…</div>
    <div id="episode-list" class="panel episodes"></div>
  </section>

  <footer>
    <p>Kopiér en feed-URL og indsæt den i din podcast-app. Videoafspilning kræver en klient med HLS-understøttelse (fx RSS Guard, VLC, mpv eller Kodi).</p>
    <p>Streamene er kodekeret som <strong>H.264 (AVC) video og AAC-lyd</strong> i en HLS-container (<code>.m3u8</code>), så afspilleren skal understøtte H.264/AAC over HLS. På Arch/Linux kræver VLC fx pakken <code>vlc-plugin-ffmpeg</code> for at kunne afspille H.264.</p>
    <details>
      <summary>Tastaturgenveje</summary>
      <p>Genveje i afspilleren: <code>mellemrum</code>/<code>k</code> afspil/pause, <code>m</code> lyd fra/til, <code>f</code> fuldskærm, <code>j</code>/<code>l</code> −/+ 10 sek., <code>←</code>/<code>→</code> −/+ 5 sek., <code>↑</code>/<code>↓</code> lydstyrke, <code>0</code>–<code>9</code> hop til procent, <code>Home</code>/<code>End</code> start/slut.</p>
    </details>
    <p>Kildekode og feeds: <a href="https://github.com/drtvnu/drtvnu.github.io">github.com/drtvnu/drtvnu.github.io</a></p>
  </footer>
</main>

<script>
(function () {
  var listView = document.getElementById('list-view');
  var showView = document.getElementById('show-view');
  var showTitle = document.getElementById('show-title');
  var showDesc = document.getElementById('show-desc');
  var statusEl = document.getElementById('episodes-status');
  var episodeList = document.getElementById('episode-list');
  var showFavBtn = document.getElementById('show-fav');
  var feedCache = {};
  var FAV_COOKIE = 'drtvnu_favorites';
  var favorites = loadFavorites();

  function loadFavorites() {
    var match = document.cookie.match(/(?:^|; )drtvnu_favorites=([^;]*)/);
    if (!match) return [];
    try {
      var list = JSON.parse(decodeURIComponent(match[1]));
      if (!Array.isArray(list)) return [];
      return list.filter(function (x) { return typeof x === 'string'; });
    } catch (err) {
      return [];
    }
  }

  function saveFavorites(list) {
    document.cookie = FAV_COOKIE + '=' + encodeURIComponent(JSON.stringify(list)) +
      '; path=/; max-age=31536000; SameSite=Lax';
  }

  function isFavorite(slug) {
    return favorites.indexOf(slug) !== -1;
  }

  var LAST_PLAYED_KEY = 'drtvnu_last_played';
  var unseenCounts = {};
  var unseenLoading = {};

  function loadLastPlayed() {
    try {
      var raw = localStorage.getItem(LAST_PLAYED_KEY);
      var data = raw ? JSON.parse(raw) : {};
      return data && typeof data === 'object' ? data : {};
    } catch (err) {
      return {};
    }
  }

  function countEpisodesSince(xmlText, since) {
    var doc = new DOMParser().parseFromString(xmlText, 'application/xml');
    if (doc.getElementsByTagName('parsererror').length) return 0;
    var items = doc.getElementsByTagName('item');
    var count = 0;
    for (var i = 0; i < items.length; i++) {
      var pubNode = items[i].getElementsByTagName('pubDate')[0];
      var pubTime = pubNode ? Date.parse(pubNode.textContent.trim()) : NaN;
      if (!isNaN(pubTime) && pubTime > since) count++;
    }
    return count;
  }

  function setRowUnseen(row, count) {
    var nameLine = row.querySelector('.name-line');
    if (!nameLine) return;
    var badge = row.querySelector('.badge-unseen');
    if (count > 0) {
      if (!badge) {
        badge = document.createElement('span');
        badge.className = 'badge badge-unseen';
        nameLine.appendChild(badge);
      }
      badge.textContent = count === 1 ? 'Nyt afsnit' : count + ' nye afsnit';
    } else if (badge) {
      badge.remove();
    }
  }

  function updateUnseenBadgesForSlug(slug) {
    var info = unseenCounts[slug];
    document.querySelectorAll('#list-view .show-link').forEach(function (link) {
      if (link.dataset.slug !== slug) return;
      var row = link.closest('tr');
      if (!row) return;
      var badge = row.querySelector('.badge-unseen');
      if (isFavorite(slug) && !isLiveRow(row) && info && info.since) {
        setRowUnseen(row, info.count);
      } else if (badge) {
        badge.remove();
      }
    });
  }

  function updateUnseenIndicators() {
    var lastPlayed = loadLastPlayed();
    document.querySelectorAll('#list-view .show-link').forEach(function (link) {
      var slug = link.dataset.slug;
      var row = link.closest('tr');
      if (!row) return;
      var badge = row.querySelector('.badge-unseen');
      var since = Number(lastPlayed[slug] || 0);
      if (!isFavorite(slug) || isLiveRow(row) || !since) {
        if (badge) badge.remove();
        return;
      }
      if (unseenCounts[slug] && unseenCounts[slug].since === since) {
        setRowUnseen(row, unseenCounts[slug].count);
        return;
      }
      if (unseenLoading[slug] === since) return;
      unseenLoading[slug] = since;
      var xmlPromise = feedCache[slug]
        ? Promise.resolve(feedCache[slug])
        : fetch(encodeURIComponent(slug) + '/feed.xml').then(function (res) {
            if (!res.ok) throw new Error('HTTP ' + res.status);
            return res.text();
          }).then(function (xmlText) {
            feedCache[slug] = xmlText;
            return xmlText;
          });
      xmlPromise.then(function (xmlText) {
        unseenCounts[slug] = { since: since, count: countEpisodesSince(xmlText, since) };
        unseenLoading[slug] = null;
        updateUnseenBadgesForSlug(slug);
      }).catch(function () {
        unseenLoading[slug] = null;
      });
    });
  }

  function updateFavButton(btn) {
    var slug = btn.dataset.slug;
    var fav = !!slug && isFavorite(slug);
    btn.textContent = fav ? '★' : '☆';
    btn.classList.toggle('is-fav', fav);
    btn.setAttribute('aria-pressed', fav ? 'true' : 'false');
    btn.title = fav ? 'Fjern favorit' : 'Favorit';
  }

  function sortShows() {
    var table = document.querySelector('#list-view table');
    var favTbody = document.getElementById('favorites-group');
    if (!table || !favTbody) return;
    table.querySelectorAll('tbody').forEach(function (tbody) {
      if (tbody === favTbody) return;
      var groupKey = tbody.dataset.group || 'pinned';
      var rows = Array.prototype.slice.call(tbody.querySelectorAll('tr:not(.group-row)'));
      rows.forEach(function (row, idx) {
        if (!row.dataset.order) row.dataset.order = String(idx);
        if (!row.dataset.homeGroup) row.dataset.homeGroup = groupKey;
      });
    });
    var allRows = Array.prototype.slice.call(
      table.querySelectorAll('tbody tr:not(.group-row)')
    );
    favorites.forEach(function (slug) {
      for (var i = 0; i < allRows.length; i++) {
        var fav = allRows[i].querySelector('.fav');
        if (fav && fav.dataset.slug === slug) {
          favTbody.appendChild(allRows[i]);
          break;
        }
      }
    });
    var homeGroups = {};
    allRows.forEach(function (row) {
      var fav = row.querySelector('.fav');
      var slug = fav ? fav.dataset.slug : '';
      if (slug && favorites.indexOf(slug) !== -1) return;
      var home = row.dataset.homeGroup;
      if (!home) return;
      if (!homeGroups[home]) homeGroups[home] = [];
      homeGroups[home].push(row);
    });
    Object.keys(homeGroups).forEach(function (home) {
      var tbody = table.querySelector('tbody[data-group="' + home + '"]');
      if (!tbody) return;
      homeGroups[home].sort(function (a, b) {
        return Number(a.dataset.order) - Number(b.dataset.order);
      });
      homeGroups[home].forEach(function (row) { tbody.appendChild(row); });
    });
  }

  function toggleFavorite(slug) {
    var idx = favorites.indexOf(slug);
    if (idx === -1) {
      favorites.unshift(slug);
    } else {
      favorites.splice(idx, 1);
    }
    saveFavorites(favorites);
    document.querySelectorAll('.fav').forEach(updateFavButton);
    sortShows();
    applyFilter();
    updateUnseenIndicators();
  }

  var filterInput = document.getElementById('show-filter');
  var filterEmpty = document.getElementById('filter-empty');

  function applyFilter() {
    var query = (filterInput.value || '').trim().toLowerCase();
    var anyMatch = false;
    document.querySelectorAll('#list-view tbody').forEach(function (tbody) {
      var visible = 0;
      tbody.querySelectorAll('tr:not(.group-row)').forEach(function (row) {
        var link = row.querySelector('.show-link');
        var desc = row.querySelector('.desc');
        var text = (
          (link ? link.textContent : '') + ' ' + (desc ? desc.textContent : '')
        ).toLowerCase();
        var match = !query || text.indexOf(query) !== -1;
        row.hidden = !match;
        if (match) visible++;
      });
      tbody.hidden = visible === 0;
      if (visible) anyMatch = true;
    });
    filterEmpty.hidden = anyMatch;
  }

  filterInput.addEventListener('input', applyFilter);
  filterInput.addEventListener('keydown', function (event) {
    if (event.key === 'Escape') {
      filterInput.value = '';
      applyFilter();
    }
  });

  function tagText(el, names) {
    for (var i = 0; i < names.length; i++) {
      var nodes = el.getElementsByTagName(names[i]);
      if (nodes.length) return (nodes[0].textContent || '').trim();
    }
    return '';
  }

  function showList() {
    showView.hidden = true;
    listView.hidden = false;
    document.title = 'DRTV som podcasts';
    window.scrollTo(0, 0);
  }

  function formatDate(value) {
    if (!value) return '';
    var d = new Date(value);
    if (isNaN(d.getTime())) return value;
    return d.toLocaleDateString('da-DK', { day: 'numeric', month: 'short', year: 'numeric' });
  }

  function renderEpisodes(slug, title, xmlText) {
    var doc = new DOMParser().parseFromString(xmlText, 'application/xml');
    if (doc.getElementsByTagName('parsererror').length) throw new Error('Kunne ikke læse feedet');
    var channel = doc.getElementsByTagName('channel')[0];
    if (!channel) throw new Error('Feedet har ingen kanal');
    var channelDesc = channel.getElementsByTagName('description')[0];
    showDesc.textContent = channelDesc ? channelDesc.textContent.trim() : '';
    var lastPlayed = loadLastPlayed();
    var since = Number(lastPlayed[slug] || 0);
    var items = Array.prototype.slice.call(channel.getElementsByTagName('item'));
    if (!items.length) throw new Error('Ingen afsnit fundet i feedet');
    var episodes = [];
    items.forEach(function (item) {
      var enc = item.getElementsByTagName('enclosure')[0];
      var url = enc ? enc.getAttribute('url') : '';
      if (!url) return;
      var guid = tagText(item, ['guid']);
      var season = tagText(item, ['itunes:season', 'season']);
      var episode = tagText(item, ['itunes:episode', 'episode']);
      var pubRaw = tagText(item, ['pubDate']);
      var pub = formatDate(pubRaw);
      var duration = tagText(item, ['itunes:duration', 'duration']);
      var seasonNum = season !== '' && !isNaN(Number(season)) ? Number(season) : null;
      var episodeNum = episode !== '' && !isNaN(Number(episode)) ? Number(episode) : null;
      var pubTime = Date.parse(pubRaw);
      if (isNaN(pubTime)) pubTime = 0;
      var metaParts = [];
      if (episode) metaParts.push('Afsnit ' + episode);
      if (pub) metaParts.push(pub);
      if (duration) metaParts.push(duration);
      var imgEl = item.getElementsByTagName('itunes:image')[0];
      episodes.push({
        guid: guid,
        title: tagText(item, ['title']),
        desc: tagText(item, ['description']),
        meta: metaParts.join(' · '),
        season: season,
        seasonNum: seasonNum,
        episodeNum: episodeNum,
        pubTime: pubTime,
        isNew: since > 0 && pubTime > since,
        thumbUrl: imgEl ? imgEl.getAttribute('href') : ''
      });
    });
    if (!episodes.length) throw new Error('Ingen afsnit fundet i feedet');

    var groups = {};
    episodes.forEach(function (ep) {
      var key = ep.season !== '' ? ep.season : '__none__';
      if (!groups[key]) groups[key] = [];
      groups[key].push(ep);
    });
    var keys = Object.keys(groups);
    keys.sort(function (a, b) {
      if (a === '__none__') return 1;
      if (b === '__none__') return -1;
      var na = Number(a);
      var nb = Number(b);
      if (!isNaN(na) && !isNaN(nb)) return nb - na;
      return b.localeCompare(a, 'da');
    });

    episodeList.innerHTML = '';
    keys.forEach(function (key) {
      var list = groups[key];
      list.sort(function (a, b) {
        if (a.episodeNum !== null && b.episodeNum !== null) return b.episodeNum - a.episodeNum;
        if (a.episodeNum !== null) return -1;
        if (b.episodeNum !== null) return 1;
        return b.pubTime - a.pubTime;
      });

      var header = document.createElement('div');
      header.className = 'season-header';
      header.textContent = key === '__none__' ? 'Øvrige afsnit' : 'Sæson ' + key;
      episodeList.appendChild(header);

      list.forEach(function (ep) {
        var row = document.createElement('a');
        row.className = 'episode';
        row.href = 'watch.html?show=' + encodeURIComponent(slug) + '&episode=' + encodeURIComponent(ep.guid);
        if (ep.thumbUrl) {
          var img = document.createElement('img');
          img.className = 'ep-thumb';
          img.src = ep.thumbUrl;
          img.alt = '';
          img.loading = 'lazy';
          row.appendChild(img);
        } else {
          var ph = document.createElement('span');
          ph.className = 'ep-thumb placeholder';
          ph.textContent = '▶';
          row.appendChild(ph);
        }
        var body = document.createElement('span');
        body.className = 'ep-body';
        var t = document.createElement('span');
        t.className = 'ep-title';
        t.style.display = 'block';
        t.textContent = ep.title;
        if (ep.isNew) {
          var newBadge = document.createElement('span');
          newBadge.className = 'badge badge-unseen';
          newBadge.textContent = 'Ny';
          t.appendChild(newBadge);
        }
        body.appendChild(t);
        if (ep.meta) {
          var m = document.createElement('span');
          m.className = 'ep-meta';
          m.style.display = 'block';
          m.textContent = ep.meta;
          body.appendChild(m);
        }
        if (ep.desc) {
          var d = document.createElement('span');
          d.className = 'ep-desc';
          d.style.display = '-webkit-box';
          d.textContent = ep.desc;
          body.appendChild(d);
        }
        row.appendChild(body);
        var play = document.createElement('span');
        play.className = 'ep-play';
        play.textContent = '▶';
        row.appendChild(play);
        episodeList.appendChild(row);
      });
    });
  }

  async function openShow(slug, title) {
    listView.hidden = true;
    showView.hidden = false;
    showTitle.textContent = title;
    showFavBtn.dataset.slug = slug;
    updateFavButton(showFavBtn);
    showDesc.textContent = '';
    episodeList.innerHTML = '';
    statusEl.hidden = false;
    statusEl.textContent = 'Indlæser afsnit…';
    document.title = title + ' – DRTV som podcasts';
    window.scrollTo(0, 0);
    try {
      var xmlText = feedCache[slug];
      if (!xmlText) {
        var res = await fetch(slug + '/feed.xml');
        if (!res.ok) throw new Error('HTTP ' + res.status);
        xmlText = await res.text();
        feedCache[slug] = xmlText;
      }
      renderEpisodes(slug, title, xmlText);
      statusEl.hidden = true;
    } catch (err) {
      console.error(err);
      statusEl.hidden = false;
      statusEl.textContent = 'Kunne ikke indlæse afsnittene. Prøv igen senere.';
    }
  }

  function isLiveRow(row) {
    if (!row) return false;
    if (row.dataset.homeGroup === 'live') return true;
    var tbody = row.closest ? row.closest('tbody') : null;
    return !!(tbody && tbody.dataset.group === 'live');
  }

  function openLivePlayer(slug) {
    location.href = 'watch.html?show=' + encodeURIComponent(slug) +
      '&episode=' + encodeURIComponent(slug + '-live');
  }

  function showFromHash() {
    var slug = location.hash.replace(/^#/, '');
    if (!slug) {
      showList();
      return;
    }
    var links = document.querySelectorAll('.show-link');
    for (var i = 0; i < links.length; i++) {
      if (links[i].dataset.slug === slug) {
        var row = links[i].closest ? links[i].closest('tr') : null;
        if (isLiveRow(row)) {
          openLivePlayer(slug);
          return;
        }
        openShow(slug, links[i].dataset.title);
        return;
      }
    }
    showList();
  }

  document.getElementById('back-button').addEventListener('click', function () {
    history.replaceState(null, '', location.pathname + location.search);
    showList();
  });

  document.querySelectorAll('.fav').forEach(function (btn) {
    updateFavButton(btn);
    btn.addEventListener('click', function (event) {
      event.preventDefault();
      event.stopPropagation();
      if (btn.dataset.slug) toggleFavorite(btn.dataset.slug);
    });
  });
  document.querySelectorAll('#list-view tbody tr:not(.group-row)').forEach(function (row) {
    row.addEventListener('click', function (event) {
      if (event.target.closest && event.target.closest('a, button')) return;
      if (window.getSelection && window.getSelection().toString()) return;
      var link = row.querySelector('.show-link');
      if (!link) return;
      if (isLiveRow(row)) {
        openLivePlayer(link.dataset.slug);
      } else {
        location.hash = link.dataset.slug;
      }
    });
  });
  sortShows();
  applyFilter();
  updateUnseenIndicators();
  window.addEventListener('pageshow', function (event) {
    if (!event.persisted) return;
    unseenCounts = {};
    unseenLoading = {};
    updateUnseenIndicators();
  });
  window.addEventListener('hashchange', showFromHash);
  showFromHash();

  document.querySelectorAll('button.copy').forEach(function (btn) {
    btn.addEventListener('click', function () {
      var text = btn.dataset.url;
      if (navigator.clipboard) navigator.clipboard.writeText(text);
      var old = btn.textContent;
      btn.textContent = 'Kopieret!';
      setTimeout(function () { btn.textContent = old; }, 1200);
    });
  });
})();
</script>
</body>
</html>
"""
    blocks = []
    for key, label, rows in groups:
        rows_html = "\n".join(rows)
        blocks.append(
            f'      <tbody data-group="{escape(key)}">\n'
            f'        <tr class="group-row"><th colspan="4">{escape(label)}</th></tr>\n'
            f"{rows_html}\n"
            "      </tbody>"
        )
    return (
        template.replace("__GROUPS__", "\n".join(blocks))
        .replace("__UPDATED__", escape(updated_label))
    )


def parse_published_groups(existing_shows):
    labels = dict(SHOW_GROUPS)
    grouped = {key: [] for key, _ in SHOW_GROUPS}
    if "<tbody data-group=" in existing_shows:
        for match in re.finditer(
            r'<tbody data-group="([^"]+)">(.*?)</tbody>', existing_shows, re.S
        ):
            key = unescape(match.group(1))
            inner = re.sub(
                r'<tr class="group-row">.*?</tr>', "", match.group(2), count=1, flags=re.S
            ).strip()
            if key not in grouped or not inner:
                continue
            grouped[key].append(inner)
    else:
        rows_match = re.search(r"<tbody>(.*?)</tbody>", existing_shows, re.S)
        if not rows_match:
            raise RuntimeError("Could not parse the published shows.html")
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(days=30)
        max_allowed = now + timedelta(days=1)
        active_latest = {}
        for path, info in load_shows_index().get("shows", {}).items():
            latest = parse_date((info or {}).get("latest"))
            if latest and cutoff <= latest <= max_allowed:
                active_latest[slug_from_show_path(path)] = latest
        active_rows = []
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        for order, block in enumerate(
            re.findall(r"<tr>.*?</tr>", rows_match.group(1), re.S)
        ):
            slug_match = re.search(r'data-slug="([^"]+)"', block)
            slug = unescape(slug_match.group(1)) if slug_match else ""
            if "badge-recent" in block:
                grouped["recent"].append(block)
            elif slug in active_latest:
                active_rows.append((active_latest[slug], -order, block))
            else:
                grouped["pinned"].append(block)
        active_rows.sort(key=lambda item: (item[0], item[1]), reverse=True)
        grouped["active"] = [block for _, _, block in active_rows]
    recent_badge = re.compile(
        r'\s*<span class="badge badge-recent">Netop tilføjet</span>'
    )
    grouped = {
        key: [recent_badge.sub("", item) for item in items]
        for key, items in grouped.items()
    }
    return [
        (key, labels[key], grouped[key])
        for key, _ in SHOW_GROUPS
        if grouped[key]
    ]


def rebuild_static_site(output_dir):
    base = SITE_BASE.rstrip("/")
    output_dir.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(f"{base}/shows.html", timeout=30) as res:
        existing_shows = res.read().decode("utf-8")
    updated_match = re.search(
        r'<p class="updated">Sidst opdateret: (.*?)</p>', existing_shows, re.S
    )
    if not updated_match:
        raise RuntimeError("Could not parse the published shows.html")
    updated_html = updated_match.group(1)
    groups = parse_published_groups(existing_shows)
    feed_paths = sorted(set(re.findall(r'href="([^"]+/feed\.xml)"', existing_shows)))

    def download_feed(path):
        dest = output_dir / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(f"{base}/{path}", timeout=60) as res:
            dest.write_bytes(res.read())

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(download_feed, feed_paths))
    try:
        with urllib.request.urlopen(f"{base}/live_channels.json", timeout=30) as res:
            (output_dir / "live_channels.json").write_bytes(res.read())
    except Exception:
        pass

    html = render_shows_page(groups, unescape(updated_html))
    (output_dir / "shows.html").write_text(html, encoding="utf-8")
    write_watch_page(output_dir)
    write_landing_page(output_dir)


def write_landing_page(output_dir):
    template = """<!doctype html>
<html lang="da">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="robots" content="noindex">
  <title>Advarsel – DRTV som podcasts</title>
  <script>
    if (/(?:^|; )drtvnu_warning_ack=1(?:;|$)/.test(document.cookie)) {
      location.replace('shows.html');
    }
  </script>
  <style>
    :root { color-scheme: light dark; --bg: #f6f7f9; --fg: #1b1f24; --muted: #5b6470; --card: #fff; --line: #e3e7ec; --accent: #b01e24; }
    @media (prefers-color-scheme: dark) { :root { --bg: #121417; --fg: #e8ecf1; --muted: #9aa4b2; --card: #1b1e23; --line: #2a2f36; --accent: #ff6b72; } }
    * { box-sizing: border-box; }
    body { margin: 0; background: var(--bg); color: var(--fg); font: 16px/1.6 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
    main { max-width: 620px; margin: 0 auto; padding: 4rem 1.25rem; }
    h1 { margin: 0 0 1rem; font-size: 1.9rem; letter-spacing: -.02em; }
    p { margin: 0 0 1rem; }
    .muted { color: var(--muted); font-size: .9rem; }
    .panel { background: var(--card); border: 1px solid var(--line); border-radius: 12px; padding: 1.5rem; margin-top: 1.5rem; }
    .button { display: inline-block; font-size: .9rem; border: 1px solid var(--line); background: var(--card); color: var(--fg); border-radius: 7px; padding: .5rem .85rem; cursor: pointer; text-decoration: none; }
    .button:hover { border-color: var(--accent); color: var(--accent); }
    a { color: var(--accent); }
  </style>
</head>
<body>
<main>
  <h1>Dette er ikke DR's officielle tjeneste</h1>
  <p>Denne side er et uofficielt eksperiment, der genbruger DR's metadata og afspiller DR's videostreams uden om DR's egen afspiller.</p>
  <p>Det kan være i strid med DR's vilkår og ophavsrettigheder, og siden kan blive lukket eller ændre sig uden varsel.</p>
  <p>Vil du se DR's programmer, så brug venligst <a href="https://www.dr.dk/drtv">DRTV</a> eller DR's egne apps, hvor indholdet er tilgængeligt på DR's vilkår.</p>
  <div class="panel">
    <p>Hvis du alligevel vil fortsætte på eget ansvar:</p>
    <a class="button" href="shows.html" id="continue-link">Fortsæt til oversigten →</a>
  </div>
  <p class="muted">Kildekode: <a href="https://github.com/drtvnu/drtvnu.github.io">github.com/drtvnu/drtvnu.github.io</a></p>
</main>
<script>
  document.getElementById('continue-link').addEventListener('click', function () {
    document.cookie = 'drtvnu_warning_ack=1; path=/; max-age=31536000; SameSite=Lax';
  });
</script>
</body>
</html>
"""
    (output_dir / "index.html").write_text(template, encoding="utf-8")


def write_watch_page(output_dir):
    template = """<!doctype html>
<html lang="da">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Afspiller – DRTV som podcasts</title>
  <style>
    :root { color-scheme: light dark; --bg: #f6f7f9; --fg: #1b1f24; --muted: #5b6470; --card: #fff; --line: #e3e7ec; --accent: #b01e24; --soft: #f0f2f5; }
    @media (prefers-color-scheme: dark) { :root { --bg: #121417; --fg: #e8ecf1; --muted: #9aa4b2; --card: #1b1e23; --line: #2a2f36; --accent: #ff6b72; --soft: #20242b; } }
    * { box-sizing: border-box; }
    [hidden] { display: none !important; }
    body { margin: 0; background: var(--bg); color: var(--fg); font: 16px/1.5 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
    main { max-width: 960px; margin: 0 auto; padding: 1.5rem 1.25rem 3rem; }
    .topbar { display: flex; justify-content: space-between; align-items: center; gap: 1rem; margin-bottom: 1.25rem; flex-wrap: wrap; }
    .episode-nav { display: flex; gap: .5rem; flex-wrap: wrap; }
    .episode-nav button:disabled { opacity: .45; cursor: default; }
    .episode-nav button:disabled:hover { border-color: var(--line); color: var(--fg); }
    #cast-button { display: inline-flex; align-items: center; gap: .35rem; }
    #cast-button svg { width: 1rem; height: 1rem; }
    #cast-button.is-active { background: var(--accent); border-color: var(--accent); color: #fff; }
    .heading h1 { margin: 0 0 .25rem; font-size: 1.55rem; letter-spacing: -.01em; }
    .meta { color: var(--muted); font-size: .85rem; margin: 0 0 1rem; }
    .video-wrap { background: #000; border-radius: 10px; overflow: hidden; box-shadow: 0 1px 2px rgba(0, 0, 0, .08); }
    .video-wrap video { display: block; width: 100%; max-height: 75vh; aspect-ratio: 16 / 9; background: #000; }
    .video-wrap video:focus { outline: none; }
    .live-guide { margin-top: 1rem; padding: .8rem 1rem; border: 1px solid var(--line); border-radius: 10px; background: var(--card); }
    .live-row { display: flex; align-items: baseline; gap: .6rem; flex-wrap: wrap; }
    .live-row + .live-row { margin-top: .4rem; padding-top: .4rem; border-top: 1px solid var(--line); }
    .live-label { font-size: .72rem; font-weight: 700; letter-spacing: .05em; text-transform: uppercase; color: var(--muted); }
    .live-now-label { color: var(--accent); }
    .live-title { font-weight: 650; }
    .live-time { color: var(--muted); font-size: .82rem; white-space: nowrap; }
    .live-desc { color: var(--muted); font-size: .85rem; line-height: 1.45; margin: .35rem 0 0; white-space: pre-line; }
    .live-progress-row { display: flex; align-items: center; gap: .6rem; margin-top: .45rem; }
    .live-progress { flex: 1; height: 4px; background: var(--soft); border-radius: 999px; overflow: hidden; pointer-events: none; }
    .live-progress-fill { height: 100%; width: 0; background: var(--accent); border-radius: inherit; }
    .live-progress-text { color: var(--muted); font-size: .78rem; white-space: nowrap; }
    .button, button { font: inherit; font-size: .85rem; border: 1px solid var(--line); background: var(--card); color: var(--fg); border-radius: 7px; padding: .42rem .75rem; cursor: pointer; text-decoration: none; display: inline-block; }
    .button:hover, button:hover { border-color: var(--accent); color: var(--accent); }
    .button:focus-visible, button:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
    .desc { color: var(--muted); font-size: .92rem; white-space: pre-line; margin-top: 1rem; }
    .error { color: var(--accent); margin-top: 1rem; }
    .shortcuts { color: var(--muted); font-size: .82rem; margin-top: 2rem; }
    .shortcuts summary { cursor: pointer; font-size: .8rem; opacity: .8; }
    .shortcuts[open] summary { margin-bottom: .35rem; }
    .shortcuts p { margin: 0; }
    .shortcuts code { background: var(--card); border: 1px solid var(--line); border-radius: 5px; padding: .1rem .35rem; }
    .status { color: var(--muted); padding: 1.5rem 0; }
    @media (max-width: 640px) {
      main { padding: 1rem .75rem 2rem; }
      .heading h1 { font-size: 1.25rem; }
    }
  </style>
</head>
<body>
<main>
  <header class="topbar">
    <a id="back-link" class="button" href="shows.html">← Alle serier</a>
    <div class="episode-nav">
      <button id="cast-button" type="button" hidden aria-label="Send til Chromecast" title="Send til Chromecast">
        <svg viewBox="0 0 24 24" aria-hidden="true"><path d="M1 18v3h3c0-1.66-1.34-3-3-3zm0-4v2c2.76 0 5 2.24 5 5h2c0-3.87-3.13-7-7-7zm0-4v2c4.97 0 9 4.03 9 9h2c0-6.08-4.92-11-11-11zm20-7H3c-1.1 0-2 .9-2 2v3h2V5h18v14h-7v2h7c1.1 0 2-.9 2-2V5c0-1.1-.9-2-2-2z" fill="currentColor"/></svg>
        Cast
      </button>
      <button id="prev-episode" type="button" disabled aria-label="Forrige afsnit">← Forrige</button>
      <button id="next-episode" type="button" disabled aria-label="Næste afsnit">Næste →</button>
    </div>
  </header>
  <div id="loading" class="status">Indlæser afsnit…</div>
  <article id="watch" hidden>
    <div class="heading">
      <h1 id="title"></h1>
      <p id="meta" class="meta"></p>
    </div>
    <div class="video-wrap"><video id="player" controls playsinline preload="metadata" tabindex="-1"></video></div>
    <div id="live-guide" class="live-guide" hidden>
      <div class="live-row">
        <span class="live-label live-now-label">Nu</span>
        <span class="live-title" id="live-now-title"></span>
        <span class="live-time" id="live-now-time"></span>
      </div>
      <p class="live-desc" id="live-now-desc" hidden></p>
      <div class="live-progress-row" id="live-progress-row">
        <div class="live-progress" id="live-progress" role="progressbar" aria-label="Programfremskridt" aria-valuemin="0" aria-valuemax="100" aria-valuenow="0">
          <div class="live-progress-fill" id="live-progress-fill"></div>
        </div>
        <span class="live-progress-text" id="live-progress-text"></span>
      </div>
      <div class="live-row" id="live-next-row">
        <span class="live-label">Næste</span>
        <span class="live-title" id="live-next-title"></span>
        <span class="live-time" id="live-next-time"></span>
      </div>
    </div>
    <p id="desc" class="desc"></p>
    <p id="error" class="error" hidden></p>
  </article>
  <footer class="shortcuts">
    <details>
      <summary>Tastaturgenveje</summary>
      <p>Genveje: <code>mellemrum</code>/<code>k</code> afspil/pause, <code>m</code> lyd fra/til, <code>f</code> fuldskærm, <code>j</code>/<code>l</code> −/+ 10 sek., <code>←</code>/<code>→</code> −/+ 5 sek., <code>↑</code>/<code>↓</code> lydstyrke, <code>0</code>–<code>9</code> hop til procent, <code>Home</code>/<code>End</code> start/slut.</p>
    </details>
  </footer>
</main>
<script src="https://cdn.jsdelivr.net/npm/hls.js@1/dist/hls.min.js"></script>
<script>
(function () {
  var params = new URLSearchParams(location.search);
  var showSlug = params.get('show') || '';
  var episodeGuid = params.get('episode') || '';
  var backLink = document.getElementById('back-link');
  var castButton = document.getElementById('cast-button');
  var prevBtn = document.getElementById('prev-episode');
  var nextBtn = document.getElementById('next-episode');
  var loadingEl = document.getElementById('loading');
  var watchEl = document.getElementById('watch');
  var titleEl = document.getElementById('title');
  var metaEl = document.getElementById('meta');
  var descEl = document.getElementById('desc');
  var errorEl = document.getElementById('error');
  var liveGuide = document.getElementById('live-guide');
  var liveNowTitle = document.getElementById('live-now-title');
  var liveNowTime = document.getElementById('live-now-time');
  var liveNowDesc = document.getElementById('live-now-desc');
  var liveProgressRow = document.getElementById('live-progress-row');
  var liveProgress = document.getElementById('live-progress');
  var liveProgressFill = document.getElementById('live-progress-fill');
  var liveProgressText = document.getElementById('live-progress-text');
  var liveNextRow = document.getElementById('live-next-row');
  var liveNextTitle = document.getElementById('live-next-title');
  var liveNextTime = document.getElementById('live-next-time');
  var video = document.getElementById('player');
  var currentHls = null;
  var castContext = null;
  var channelTitle = '';
  var episodes = [];
  var currentIndex = -1;
  var liveChannelId = '';
  var liveSchedule = [];
  var liveScheduleFetchedAt = 0;
  var liveTimer = null;
  var lastPlayedRecorded = false;
  var lastPlayPauseToggle = 0;

  function markShowPlayed() {
    if (!showSlug || /-live$/.test(episodeGuid)) return;
    try {
      var key = 'drtvnu_last_played';
      var data = {};
      try {
        data = JSON.parse(localStorage.getItem(key) || '{}') || {};
      } catch (err) {}
      if (!data || typeof data !== 'object') data = {};
      data[showSlug] = Date.now();
      localStorage.setItem(key, JSON.stringify(data));
    } catch (err) {}
  }

  function showError(message) {
    errorEl.textContent = message;
    errorEl.hidden = false;
  }

  function tagText(el, names) {
    for (var i = 0; i < names.length; i++) {
      var nodes = el.getElementsByTagName(names[i]);
      if (nodes.length) return (nodes[0].textContent || '').trim();
    }
    return '';
  }

  function formatDate(value) {
    if (!value) return '';
    var d = new Date(value);
    if (isNaN(d.getTime())) return value;
    return d.toLocaleDateString('da-DK', { day: 'numeric', month: 'short', year: 'numeric' });
  }

  function toggleMute() {
    video.muted = !video.muted;
  }

  function togglePlayPause() {
    var now = Date.now();
    if (now - lastPlayPauseToggle < 200) return;
    lastPlayPauseToggle = now;
    if (video.paused || video.ended) {
      video.play().catch(function () {});
    } else {
      video.pause();
    }
  }

  function toggleFullscreen() {
    if (document.fullscreenElement || document.webkitFullscreenElement) {
      if (document.exitFullscreen) document.exitFullscreen().catch(function () {});
      else if (document.webkitExitFullscreen) document.webkitExitFullscreen();
      return;
    }
    if (video.requestFullscreen) {
      video.requestFullscreen().catch(function () {});
    } else if (video.webkitEnterFullscreen) {
      video.webkitEnterFullscreen();
    } else if (video.webkitRequestFullscreen) {
      video.webkitRequestFullscreen();
    }
  }

  function seekBy(delta) {
    if (!isFinite(video.duration)) return;
    video.currentTime = Math.max(0, Math.min(video.duration, video.currentTime + delta));
  }

  function seekToFraction(fraction) {
    if (!isFinite(video.duration)) return;
    video.currentTime = Math.max(0, Math.min(video.duration, video.duration * fraction));
  }

  function adjustVolume(delta) {
    var next = Math.max(0, Math.min(1, video.volume + delta));
    if (delta > 0 && video.muted) video.muted = false;
    video.volume = next;
  }

  function startPlayback(url) {
    if (currentHls) {
      currentHls.destroy();
      currentHls = null;
    }
    video.pause();
    errorEl.hidden = true;
    errorEl.textContent = '';
    if (window.Hls && Hls.isSupported()) {
      var hls = new Hls({ enableWorker: true });
      currentHls = hls;
      hls.on(Hls.Events.MANIFEST_PARSED, function () {
        video.play().catch(function () {});
      });
      hls.on(Hls.Events.ERROR, function (evt, data) {
        if (data && data.fatal && currentHls === hls) {
          console.error('HLS playback error', data);
          showError('Kunne ikke afspille streamen. Den kan være geoblokeret uden for Danmark, eller der kan være et netværksproblem.');
        }
      });
      hls.loadSource(url);
      hls.attachMedia(video);
    } else if (video.canPlayType('application/vnd.apple.mpegurl')) {
      video.src = url;
      video.play().catch(function () {});
    } else {
      showError('Browseren understøtter ikke HLS-afspilning.');
    }
  }

  function episodeFromItem(item) {
    var guidNode = item.getElementsByTagName('guid')[0];
    var enc = item.getElementsByTagName('enclosure')[0];
    var streamUrl = enc ? enc.getAttribute('url') : '';
    if (!guidNode || !streamUrl) return null;
    var season = tagText(item, ['itunes:season', 'season']);
    var episode = tagText(item, ['itunes:episode', 'episode']);
    var pubRaw = tagText(item, ['pubDate']);
    var pubTime = Date.parse(pubRaw);
    if (isNaN(pubTime)) pubTime = 0;
    return {
      guid: guidNode.textContent.trim(),
      title: tagText(item, ['title']),
      desc: tagText(item, ['description']),
      pub: formatDate(pubRaw),
      duration: tagText(item, ['itunes:duration', 'duration']),
      season: season,
      episode: episode,
      seasonNum: season !== '' && !isNaN(Number(season)) ? Number(season) : null,
      episodeNum: episode !== '' && !isNaN(Number(episode)) ? Number(episode) : null,
      pubTime: pubTime,
      streamUrl: streamUrl
    };
  }

  function sortEpisodes(list) {
    list.sort(function (a, b) {
      var as = a.seasonNum === null ? -1 : a.seasonNum;
      var bs = b.seasonNum === null ? -1 : b.seasonNum;
      if (as !== bs) return as - bs;
      if (a.episodeNum !== null && b.episodeNum !== null && a.episodeNum !== b.episodeNum) {
        return a.episodeNum - b.episodeNum;
      }
      if (a.episodeNum !== null && b.episodeNum === null) return -1;
      if (a.episodeNum === null && b.episodeNum !== null) return 1;
      return a.pubTime - b.pubTime;
    });
  }

  function updateEpisodeNav() {
    var prev = currentIndex > 0 ? episodes[currentIndex - 1] : null;
    var next = currentIndex >= 0 && currentIndex < episodes.length - 1 ? episodes[currentIndex + 1] : null;
    prevBtn.disabled = !prev;
    nextBtn.disabled = !next;
    prevBtn.title = prev ? prev.title : '';
    nextBtn.title = next ? next.title : '';
  }

  function castCurrentEpisode() {
    if (!castContext) return Promise.reject(new Error('Cast er ikke tilgængelig'));
    var session = castContext.getCurrentSession();
    var ep = currentIndex >= 0 ? episodes[currentIndex] : null;
    if (!session || !ep) return Promise.reject(new Error('Ingen aktiv Cast-session eller video'));
    var mediaInfo = new chrome.cast.media.MediaInfo(ep.streamUrl, 'application/x-mpegurl');
    mediaInfo.metadata = new chrome.cast.media.GenericMediaMetadata();
    mediaInfo.metadata.title = ep.title;
    mediaInfo.metadata.subtitle = channelTitle;
    var request = new chrome.cast.media.LoadRequest(mediaInfo);
    request.currentTime = video.currentTime || 0;
    request.autoplay = true;
    return session.loadMedia(request).then(function () {
      video.pause();
    });
  }

  function updateCastButton(active) {
    castButton.classList.toggle('is-active', !!active);
    castButton.title = active ? 'Afslut Cast' : 'Send til Chromecast';
  }

  castButton.addEventListener('click', function () {
    if (!castContext) return;
    var session = castContext.getCurrentSession();
    if (session) {
      castCurrentEpisode().catch(function (err) {
        console.warn('Cast failed', err);
      });
      return;
    }
    castContext.requestSession().then(function () {
      return castCurrentEpisode();
    }).catch(function (err) {
      if (err && err.code !== 'cancel') console.warn('Cast failed', err);
    });
  });

  window.__onGCastApiAvailable = function (isAvailable) {
    if (!isAvailable || !window.cast || !cast.framework) return;
    castContext = cast.framework.CastContext.getInstance();
    castContext.setOptions({
      receiverApplicationId: 'CC1AD845',
      autoJoinPolicy: chrome.cast.AutoJoinPolicy.ORIGIN_SCOPED
    });
    castButton.hidden = false;
    castContext.addEventListener(cast.framework.CastContextEventType.SESSION_STATE_CHANGED, function (event) {
      var state = event.sessionState;
      updateCastButton(
        state === cast.framework.SessionState.SESSION_STARTED ||
        state === cast.framework.SessionState.SESSION_RESUMED
      );
    });
  };

  function formatLiveClock(value) {
    var d = new Date(value);
    if (isNaN(d.getTime())) return '';
    return d.toLocaleTimeString('da-DK', {
      timeZone: 'Europe/Copenhagen',
      hour: '2-digit',
      minute: '2-digit'
    });
  }

  function formatLiveRange(item) {
    return formatLiveClock(item.startDate) + '–' + formatLiveClock(item.endDate);
  }

  function renderLiveGuide() {
    if (!liveChannelId || !liveSchedule.length) {
      liveGuide.hidden = true;
      return;
    }
    var now = Date.now();
    var sorted = liveSchedule.slice().sort(function (a, b) {
      return Date.parse(a.startDate) - Date.parse(b.startDate);
    });
    var currentIndex = -1;
    for (var i = 0; i < sorted.length; i++) {
      var start = Date.parse(sorted[i].startDate);
      var end = Date.parse(sorted[i].endDate);
      if (start <= now && now < end) {
        currentIndex = i;
        break;
      }
    }
    var current = currentIndex >= 0 ? sorted[currentIndex] : null;
    var next = null;
    if (currentIndex >= 0) {
      for (var j = currentIndex + 1; j < sorted.length; j++) {
        if (Date.parse(sorted[j].endDate) > now) {
          next = sorted[j];
          break;
        }
      }
    } else {
      for (var k = 0; k < sorted.length; k++) {
        if (Date.parse(sorted[k].startDate) > now) {
          next = sorted[k];
          break;
        }
      }
    }
    liveGuide.hidden = false;
    if (current && current.item && current.item.title) {
      liveNowTitle.textContent = current.item.title;
      liveNowTime.textContent = formatLiveRange(current);
      var descText = current.item.description || current.item.shortDescription || '';
      descText = descText.trim();
      if (descText && descText.toLowerCase() !== 'ingen beskrivelse') {
        liveNowDesc.textContent = descText;
        liveNowDesc.hidden = false;
      } else {
        liveNowDesc.hidden = true;
      }
      var startMs = Date.parse(current.startDate);
      var endMs = Date.parse(current.endDate);
      var total = endMs - startMs;
      var elapsed = Math.max(0, Math.min(total, now - startMs));
      var percent = total > 0 ? Math.round((elapsed / total) * 100) : 0;
      liveProgressRow.hidden = false;
      liveProgressFill.style.width = percent + '%';
      liveProgress.setAttribute('aria-valuenow', String(percent));
      var remaining = Math.max(0, Math.ceil((endMs - now) / 60000));
      if (remaining <= 0) {
        liveProgressText.textContent = 'Slutter nu';
      } else if (remaining >= 60) {
        liveProgressText.textContent =
          Math.floor(remaining / 60) + ' t ' + (remaining % 60) + ' min tilbage';
      } else {
        liveProgressText.textContent = remaining + ' min tilbage';
      }
    } else {
      liveNowTitle.textContent = 'Programinformation mangler';
      liveNowTime.textContent = '';
      liveNowDesc.hidden = true;
      liveProgressRow.hidden = true;
    }
    if (next && next.item && next.item.title) {
      liveNextRow.hidden = false;
      liveNextTitle.textContent = next.item.title;
      liveNextTime.textContent = formatLiveClock(next.startDate);
    } else {
      liveNextRow.hidden = true;
    }
  }

  async function refreshLiveSchedule() {
    if (!liveChannelId) return;
    var query = new URLSearchParams({
      device: 'web_browser',
      lang: 'da',
      sub: 'registered',
      ff: 'idp,ldp,rpt',
      geoLocation: 'dk',
      isDeviceAbroad: 'false',
      segments: 'drtv,optedin',
      channels: liveChannelId,
      date: new Date().toISOString().slice(0, 10),
      hour: '0',
      duration: '48'
    });
    try {
      var res = await fetch('https://api.drtv-platform.dr.dk/api/schedules?' + query.toString());
      if (!res.ok) throw new Error('HTTP ' + res.status);
      var data = await res.json();
      var group = null;
      if (Array.isArray(data)) {
        for (var i = 0; i < data.length; i++) {
          if (data[i] && data[i].channelId === liveChannelId) {
            group = data[i];
            break;
          }
        }
        if (!group && data.length) group = data[0];
      }
      liveSchedule = group && Array.isArray(group.schedules) ? group.schedules : [];
      liveScheduleFetchedAt = Date.now();
      renderLiveGuide();
    } catch (err) {
      console.warn('Live schedule failed', err);
      liveGuide.hidden = true;
    }
  }

  function startLiveGuide() {
    if (liveTimer) {
      clearInterval(liveTimer);
      liveTimer = null;
    }
    if (!liveChannelId) {
      liveGuide.hidden = true;
      return;
    }
    refreshLiveSchedule();
    liveTimer = setInterval(function () {
      if (Date.now() - liveScheduleFetchedAt > 5 * 60 * 1000) {
        refreshLiveSchedule();
      } else {
        renderLiveGuide();
      }
    }, 30000);
  }

  function showEpisode(ep) {
    var previousIndex = currentIndex;
    currentIndex = episodes.indexOf(ep);
    episodeGuid = ep.guid;
    lastPlayedRecorded = false;
    try {
      var nextUrl = new URL(location.href);
      nextUrl.searchParams.set('show', showSlug);
      nextUrl.searchParams.set('episode', ep.guid);
      history.replaceState(null, '', nextUrl.pathname + nextUrl.search);
    } catch (err) {}
    var metaParts = [channelTitle];
    if (ep.season) metaParts.push('Sæson ' + ep.season);
    if (ep.episode) metaParts.push('Afsnit ' + ep.episode);
    if (ep.pub) metaParts.push(ep.pub);
    if (ep.duration) metaParts.push(ep.duration);
    titleEl.textContent = ep.title;
    metaEl.textContent = metaParts.join(' · ');
    descEl.textContent = ep.desc;
    document.title = ep.title + ' – ' + channelTitle;
    updateEpisodeNav();
    startPlayback(ep.streamUrl);
    startLiveGuide();
    if (previousIndex !== -1 && castContext && castContext.getCurrentSession()) {
      castCurrentEpisode().catch(function (err) {
        console.warn('Cast update failed', err);
      });
    }
  }

  prevBtn.addEventListener('click', function () {
    if (currentIndex > 0) showEpisode(episodes[currentIndex - 1]);
  });
  nextBtn.addEventListener('click', function () {
    if (currentIndex >= 0 && currentIndex < episodes.length - 1) showEpisode(episodes[currentIndex + 1]);
  });

  async function load() {
    if (!showSlug || !episodeGuid) {
      loadingEl.hidden = true;
      watchEl.hidden = false;
      showError('Mangler show- eller afsnits-id i linket.');
      return;
    }
    try {
      var res = await fetch(encodeURIComponent(showSlug) + '/feed.xml');
      if (!res.ok) throw new Error('HTTP ' + res.status);
      var xmlText = await res.text();
      var doc = new DOMParser().parseFromString(xmlText, 'application/xml');
      if (doc.getElementsByTagName('parsererror').length) throw new Error('Kunne ikke læse feedet');
      var channel = doc.getElementsByTagName('channel')[0];
      if (!channel) throw new Error('Feedet har ingen kanal');
      channelTitle = tagText(channel, ['title']) || showSlug;
      backLink.href = 'shows.html#' + encodeURIComponent(showSlug);
      backLink.textContent = '← ' + channelTitle;
      backLink.title = 'Tilbage til afsnitslisten for ' + channelTitle;
      if (/-live$/.test(episodeGuid)) {
        backLink.href = 'shows.html';
        backLink.textContent = '← Alle serier';
        backLink.title = 'Tilbage til oversigten';
        try {
          var liveRes = await fetch('live_channels.json');
          if (liveRes.ok) {
            var liveMap = await liveRes.json();
            var liveInfo = liveMap && liveMap[showSlug];
            if (liveInfo && liveInfo.channel_id) liveChannelId = liveInfo.channel_id;
          }
        } catch (err) {}
      }
      var items = channel.getElementsByTagName('item');
      episodes = [];
      for (var i = 0; i < items.length; i++) {
        var ep = episodeFromItem(items[i]);
        if (ep) episodes.push(ep);
      }
      sortEpisodes(episodes);
      var requestedIndex = -1;
      for (var j = 0; j < episodes.length; j++) {
        if (episodes[j].guid === episodeGuid) {
          requestedIndex = j;
          break;
        }
      }
      if (requestedIndex === -1) throw new Error('Afsnittet findes ikke i feedet');
      loadingEl.hidden = true;
      watchEl.hidden = false;
      showEpisode(episodes[requestedIndex]);
    } catch (err) {
      console.error(err);
      loadingEl.hidden = true;
      watchEl.hidden = false;
      showError('Kunne ikke indlæse afsnittet: ' + err.message);
    }
  }

  video.addEventListener('play', function () {
    if (!lastPlayedRecorded) {
      lastPlayedRecorded = true;
      markShowPlayed();
    }
  });

  video.addEventListener('pointerup', function () {
    setTimeout(function () {
      if (document.activeElement === video) video.blur();
    }, 0);
  });

  window.addEventListener('keydown', function (event) {
    if (watchEl.hidden || event.ctrlKey || event.metaKey || event.altKey) return;
    var tag = (event.target && event.target.tagName || '').toLowerCase();
    if (tag === 'input' || tag === 'textarea') return;
    var key = event.key.length === 1 ? event.key.toLowerCase() : event.key;
    if (key === 'Tab' && (document.activeElement === video || event.target === video)) {
      event.preventDefault();
      video.blur();
      backLink.focus();
      return;
    }
    var isSpace = key === ' ' || key === 'Spacebar' || event.code === 'Space';
    if (isSpace) {
      event.preventDefault();
      event.stopPropagation();
      if (!event.repeat) togglePlayPause();
      return;
    }
    if (key === 'k') {
      event.preventDefault();
      event.stopPropagation();
      if (!event.repeat) togglePlayPause();
      return;
    }
    if (event.repeat && (key === 'm' || key === 'f')) {
      event.preventDefault();
      event.stopPropagation();
      return;
    }
    if (key === 'm') {
      toggleMute();
    } else if (key === 'f') {
      toggleFullscreen();
    } else if (key === 'l') {
      seekBy(10);
    } else if (key === 'j') {
      seekBy(-10);
    } else if (key === 'ArrowUp') {
      adjustVolume(0.1);
    } else if (key === 'ArrowDown') {
      adjustVolume(-0.1);
    } else if (key === 'ArrowLeft') {
      seekBy(-5);
    } else if (key === 'ArrowRight') {
      seekBy(5);
    } else if (key >= '0' && key <= '9') {
      seekToFraction(Number(key) / 10);
    } else if (key === 'Home') {
      seekToFraction(0);
    } else if (key === 'End') {
      seekToFraction(1);
    } else {
      return;
    }
    event.preventDefault();
    event.stopPropagation();
  }, true);
  load();
})();
</script>
<script src="https://www.gstatic.com/cv/js/sender/v1/cast_sender.js?loadCastFramework=1"></script>
</body>
</html>
"""
    (output_dir / "watch.html").write_text(template, encoding="utf-8")
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output_dir", type=Path)
    parser.add_argument(
        "--latest-seasons",
        type=int,
        default=0,
        help="number of newest seasons per show (0 = all seasons)",
    )
    parser.add_argument(
        "--recent",
        type=int,
        metavar="N",
        help="use the N newest shows from DRTV's 'Netop tilføjet' list instead of SHOWS",
    )
    parser.add_argument(
        "--recent-days",
        type=int,
        metavar="DAYS",
        help="also include shows whose latest episode is within DAYS days",
    )
    parser.add_argument(
        "--index-batch",
        type=int,
        default=100,
        metavar="N",
        help="refresh N shows in shows_index.json per run (default: 100)",
    )
    parser.add_argument(
        "--verify-streams",
        action="store_true",
        help="check each HLS manifest with a HEAD request (slower)",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="ignore previously published feeds and re-fetch every episode",
    )
    parser.add_argument(
        "--static-only",
        action="store_true",
        help="reuse published feeds and rebuild only the site pages",
    )
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    if args.static_only:
        rebuild_static_site(args.output_dir)
        return
    token = get_session_token()
    shows = []
    if args.recent:
        shows = discover_recent_shows(
            token, args.recent, show_id_path_map(load_shows_index())
        )
    if args.recent_days:
        day_shows = find_recent_day_shows(token, args.recent_days, args.index_batch)
        seen_paths = {show["path"] for show in shows}
        seen_slugs = {show["slug"] for show in shows}
        added = 0
        for show in day_shows:
            if show["path"] in seen_paths or show["slug"] in seen_slugs:
                continue
            shows.append(show)
            seen_paths.add(show["path"])
            seen_slugs.add(show["slug"])
            added += 1
        print(f"recent-days {args.recent_days}: {len(day_shows)} shows in window, {added} added")
    if args.recent or args.recent_days:
        seen_paths = {show["path"] for show in shows}
        seen_slugs = {show["slug"] for show in shows}
        for pinned in SHOWS:
            if pinned["slug"] not in PINNED_SLUGS:
                continue
            path = pinned["path"]
            slug = pinned["slug"]
            if path in seen_paths:
                # Same show discovered as recent: keep its recent flag, but use
                # the pinned slug so feed URLs stay stable.
                for show in shows:
                    if show["path"] == path:
                        if show["slug"] != slug and slug not in seen_slugs:
                            seen_slugs.discard(show["slug"])
                            show["slug"] = slug
                            seen_slugs.add(slug)
                        break
                continue
            if slug in seen_slugs:
                continue
            shows.append(dict(pinned))
            seen_paths.add(path)
            seen_slugs.add(slug)
        print(f"Using {len(shows)} shows (recent + pinned):")
        for show in shows:
            print(f"  {show['slug']} ({show['path']})")
    else:
        shows = SHOWS
    feeds_by_slug = {}
    updated_index = {}
    with ThreadPoolExecutor(max_workers=SHOW_WORKERS) as pool:
        futures = {
            pool.submit(
                build_feed,
                show,
                token,
                args.latest_seasons,
                args.output_dir,
                args.verify_streams,
                args.full_refresh,
            ): show
            for show in shows
        }
        for future in as_completed(futures):
            show = futures[future]
            try:
                feed = future.result()
                feeds_by_slug[show["slug"]] = feed
                if feed.get("latest") is not None:
                    updated_index[show["path"]] = (
                        feed["latest"],
                        feed.get("latest_title"),
                    )
            except Exception as e:
                print(f"FAILED {show['slug']}: {e}", file=sys.stderr)
    if updated_index:
        index = load_shows_index()
        for path, (latest, latest_title) in updated_index.items():
            entry = index["shows"].setdefault(
                path, {"title": "", "latest": None, "latest_title": None}
            )
            entry["latest"] = latest
            entry["latest_title"] = latest_title
        save_shows_index(index)
    live_channels = []
    try:
        live_channels = discover_live_channels(token)
    except Exception as e:
        print(f"FAILED live discovery: {e}", file=sys.stderr)
    live_feeds_by_slug = {}
    with ThreadPoolExecutor(max_workers=SHOW_WORKERS) as pool:
        futures = {
            pool.submit(
                build_live_feed,
                channel,
                token,
                args.output_dir,
                args.verify_streams,
            ): channel
            for channel in live_channels
        }
        for future in as_completed(futures):
            channel = futures[future]
            try:
                live_feeds_by_slug[channel["slug"]] = future.result()
            except Exception as e:
                print(f"FAILED live {channel['slug']}: {e}", file=sys.stderr)
    feeds = [feeds_by_slug[s["slug"]] for s in shows if s["slug"] in feeds_by_slug]
    feeds += [
        live_feeds_by_slug[channel["slug"]]
        for channel in live_channels
        if channel["slug"] in live_feeds_by_slug
    ]
    live_map = {
        channel["slug"]: {
            "channel_id": channel["channel_id"],
            "title": channel["title"],
        }
        for channel in live_channels
        if channel["slug"] in live_feeds_by_slug
    }
    if live_map:
        (args.output_dir / "live_channels.json").write_text(
            json.dumps(live_map, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    write_index(feeds, args.output_dir)


if __name__ == "__main__":
    main()
