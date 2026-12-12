"""
DownTube Server — Flask + yt-dlp download API.

Endpoints:
  GET /api/health
  GET /api/pot[?video_id=<id>]
  GET /api/info?url=<video url>
  GET /api/download?url=<video url>&height=720&merge=1
  GET /api/download?url=<video url>&type=audio&audio_format=mp3&bitrate=192

YouTube bot-check resilience:
  - PO tokens are minted server-side by the bgutil-ytdlp-pot-provider
    (Node HTTP server on POT_BASE_URL, default http://127.0.0.1:4416).
    yt-dlp picks the tokens up through the bgutil plugin automatically.
  - If the token path still hits a bot check, alternative player
    clients are tried in order.
  - Optional cookies: set env YT_COOKIES_B64 (base64 of a Netscape
    cookies.txt). When present they are passed to yt-dlp. Cookies can
    put the account at risk of a ban — use only if you accept that.

Optional auth: set env API_KEY; when set, /api/info and /api/download
require header  X-API-Key: <value>.  /api/health stays open.
"""

import base64
import os
import re
import shutil
import tempfile
import threading
import time
import urllib.error
import urllib.request

from flask import Flask, jsonify, request, send_file

import yt_dlp

app = Flask(__name__)

API_KEY = os.environ.get("API_KEY", "").strip()
POT_BASE_URL = os.environ.get("POT_BASE_URL", "http://127.0.0.1:4416").rstrip("/")
MAX_CONCURRENT_DOWNLOADS = int(os.environ.get("MAX_CONCURRENT_DOWNLOADS", "2"))
INFO_CACHE_TTL = int(os.environ.get("INFO_CACHE_TTL", "600"))
DOWNLOAD_TIMEOUT = int(os.environ.get("DOWNLOAD_TIMEOUT", "600"))

_download_semaphore = threading.Semaphore(MAX_CONCURRENT_DOWNLOADS)
_info_cache = {}
_info_cache_lock = threading.Lock()

_COOKIE_FILE = None


def _cookie_file():
    """Decode YT_COOKIES_B64 once into a temp cookies.txt (or None)."""
    global _COOKIE_FILE
    if _COOKIE_FILE is not None:
        return _COOKIE_FILE or None
    b64 = os.environ.get("YT_COOKIES_B64", "").strip()
    if not b64:
        _COOKIE_FILE = ""
        return None
    try:
        raw = base64.b64decode(b64)
        fd, path = tempfile.mkstemp(prefix="yt-cookies-", suffix=".txt")
        with os.fdopen(fd, "wb") as fh:
            fh.write(raw)
        _COOKIE_FILE = path
    except Exception:
        _COOKIE_FILE = ""
    return _COOKIE_FILE or None


def _is_youtube(url):
    return bool(re.search(r"(youtube\.com|youtu\.be|youtube-nocookie\.com)", url or "", re.I))


# Player-client attempts for YouTube, ordered for datacenter IPs (Render):
# web first (PO token + cookies when configured), then the TV/mobile-web
# clients that most often survive IP-based blocking. PO tokens apply to
# web, tv, tv_simply, mweb, web_safari/web_creator and web_embedded
# (bgutil WebPo clients); cookies, when configured, ride along on every
# attempt. Client names verified against yt-dlp master INNERTUBE_CLIENTS
# (tv_embedded no longer exists; tv_simply is its successor). Any failure
# on one client falls through to the next (bot checks, withheld formats
# and extractor bugs all occur in the wild); the final error is
# classified only after every attempt fails. Each attempt gets a short
# socket timeout and the whole info extraction is time-boxed, so a
# blocked IP fails fast with a classified error instead of hanging.
_YT_CLIENT_ATTEMPTS = [
    ("web", ["web"]),
    ("tv", ["tv"]),
    ("tv_simply", ["tv_simply"]),
    ("mweb", ["mweb"]),
    ("ios", ["ios"]),
    ("android_vr", ["android_vr"]),
    ("web_safari,web_creator", ["web_safari", "web_creator"]),
    ("web_embedded", ["web_embedded"]),
    ("android", ["android"]),
]

INFO_BUDGET_SECONDS = int(os.environ.get("INFO_BUDGET_SECONDS", "60"))
ATTEMPT_SOCKET_TIMEOUT = 10

_BOT_MARKERS = (
    "sign in to confirm", "not a bot", "confirm you’re not a bot",
    "confirm you're not a bot",
    # Empty/blocked player responses are how YouTube answers datacenter
    # IPs it does not trust — same bot wall, different wording.
    "failed to extract any player response",
    "failed to extract any player",
    "http error 403", "403 forbidden",
    "please sign in", "login required",
)
# Formats withheld (SABR): extraction answers, but YouTube refuses to
# hand over downloadable formats. Distinct from the bot wall — another
# client often still gets formats, so the chain continues.
_WITHHELD_MARKERS = (
    "no video formats found",
    "requested format is not available",
    "only images are available",
    "formats may be missing",
    "sabr streaming",
    "sabr-only",
)
_AGE_MARKERS = ("age-restricted", "age restricted", "confirm your age",
                "inappropriate for some users")


def _looks_like_bot_check(message):
    m = (message or "").lower()
    return any(marker in m for marker in _BOT_MARKERS)


def _looks_like_age_gate(message):
    m = (message or "").lower()
    return any(marker in m for marker in _AGE_MARKERS)


def _looks_like_formats_withheld(message):
    m = (message or "").lower()
    return any(marker in m for marker in _WITHHELD_MARKERS)


def _clean_error(message):
    text = re.sub(r"\x1b\[[0-9;]*m", "", str(message or ""))
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    err_lines = [ln for ln in lines if "ERROR" in ln]
    chosen = err_lines[0] if err_lines else (lines[0] if lines else "Unknown error")
    chosen = re.sub(r"^ERROR:\s*", "", chosen)
    return chosen[:400]


def _base_opts():
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "socket_timeout": ATTEMPT_SOCKET_TIMEOUT,
        "retries": 3,
        "fragment_retries": 5,
        "file_access_retries": 3,
        # The bgutil PO-token plugin reads its provider URL from here.
        # Keep this in sync with POT_BASE_URL / the provider's port.
        "extractor_args": {
            "youtubepot-bgutilhttp": {"base_url": [POT_BASE_URL]},
        },
    }
    cookie = _cookie_file()
    if cookie:
        opts["cookiefile"] = cookie
    return opts


def _opts_for_attempt(url, clients, for_info=False):
    opts = _base_opts()
    if for_info:
        # Info must fail fast: no retries — the next client in the chain
        # is the retry, and the per-attempt cap does the rest.
        opts["retries"] = 0
        opts["fragment_retries"] = 0
    if _is_youtube(url) and clients:
        # Compose, never clobber: the youtube player_client selection
        # sits alongside the bgutil provider args from _base_opts, so
        # every WebPo client (web/tv/tv_simply/mweb/...) carries a PO
        # token, and cookiefile (when configured) rides along too.
        opts["extractor_args"]["youtube"] = {"player_client": clients}
        opts["extractor_args"]["youtubepot-bgutilhttp"] = {
            "base_url": [POT_BASE_URL]}
    return opts


def _extract_once(url, clients, timeout):
    """One extraction attempt, hard-capped at `timeout` seconds.

    yt-dlp can block well past its socket timeout (PO-token minting,
    internal retries), so the attempt runs in a daemon thread and is
    abandoned when the cap passes. Returns (info, error); exactly one
    is set. A timeout yields error=None with info=None and the caller
    records a "timeout" attempt.
    """
    box = {}

    def _run():
        try:
            with yt_dlp.YoutubeDL(_opts_for_attempt(url, clients, for_info=True)) as ydl:
                box["info"] = ydl.extract_info(url, download=False)
        except Exception as exc:  # noqa: BLE001 - classified by caller
            box["error"] = exc

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        return None, None
    return box.get("info"), box.get("error")


def _attempts_for(url):
    """(label, clients) attempts. The web client always carries a PO
    token; with cookies configured it is the signed-in web client
    (web+cookies+pot) — the strongest path past the bot wall. Cookies
    also ride along on tv/tv_simply/mweb (cookiefile is global), which
    the labels make visible in diagnostics."""
    if not _is_youtube(url):
        return [("default", None)]
    cookies = bool(_cookie_file())
    attempts = []
    for label, clients in _YT_CLIENT_ATTEMPTS:
        if label == "web":
            label = "web+cookies+pot" if cookies else "web+pot"
        elif cookies and label in ("tv", "tv_simply", "mweb"):
            label = label + "+cookies"
        attempts.append((label, clients))
    return attempts


def _classify_code(text):
    """Short machine-readable class for one attempt's failure."""
    t = (text or "").lower()
    if _looks_like_formats_withheld(text):
        return "formats_withheld"
    if _looks_like_bot_check(text):
        return "bot_check"
    if _looks_like_age_gate(text):
        return "age_gate"
    if "po token" in t or "bgutil" in t or "pot provider" in t:
        return "pot_error"
    if "unsupported url" in t or "is not a valid url" in t:
        return "invalid_url"
    if "video unavailable" in t or "private video" in t or "http error 404" in t:
        return "not_found"
    if "timed out" in t or "timeout" in t:
        return "timeout"
    return "server"


class ExtractionFailed(Exception):
    """All attempts failed; carries the per-attempt summary."""

    def __init__(self, last_error, attempts):
        super().__init__(str(last_error))
        self.last_error = last_error
        self.attempts = attempts


def _extract_info(url):
    """extract_info with YouTube client fallback, time-boxed.

    Returns (info, attempts). Raises ExtractionFailed with the attempt
    summary when every client fails, so callers can report exactly what
    was tried. PO-token mint failures never abort the chain — the next
    client is tried.
    """
    attempts = []
    last_error = None
    deadline = time.time() + INFO_BUDGET_SECONDS
    for label, clients in _attempts_for(url):
        remaining = deadline - time.time()
        if attempts and remaining < 6:
            attempts.append({"client": label, "result": "skipped_time_budget"})
            continue
        # Cap each attempt so one hanging client (e.g. a slow PO-token
        # mint) cannot eat the whole budget: first attempt 20s, the
        # rest 12s each, never beyond the overall deadline.
        cap = 20.0 if not attempts else 12.0
        info, exc = _extract_once(url, clients, timeout=min(remaining, cap))
        if info is not None and _is_youtube(url) and not info.get("formats"):
            # Extraction answered but YouTube withheld the formats
            # (SABR). Not a success — try the next client.
            last_error = RuntimeError(
                "No video formats found (formats withheld by YouTube)")
            attempts.append({"client": label, "result": "formats_withheld"})
            continue
        if info is not None:
            attempts.append({"client": label, "result": "ok"})
            return info, attempts
        if exc is None:
            last_error = TimeoutError(f"{label} attempt timed out")
            attempts.append({"client": label, "result": "timeout"})
        else:
            last_error = exc
            attempts.append({"client": label, "result": _classify_code(str(exc))})
        if not _is_youtube(url):
            raise ExtractionFailed(last_error, attempts)
    raise ExtractionFailed(last_error, attempts)


def _approx_size(fmt, duration):
    size = fmt.get("filesize") or fmt.get("filesize_approx")
    if size:
        return int(size)
    tbr = fmt.get("tbr")
    if tbr and duration:
        return int(tbr * 1000 / 8 * duration)
    return None


def _build_info_payload(info):
    duration = info.get("duration")
    formats = info.get("formats") or []

    # Video: one entry per height, prefer mp4 (avc1) for clean merging.
    by_height = {}
    for fmt in formats:
        height = fmt.get("height")
        if not height:
            # Some extractors only fill the "resolution" string (e.g. 640x360).
            m = re.match(r"^\d+x(\d+)$", str(fmt.get("resolution") or ""))
            height = int(m.group(1)) if m else None
        # vcodec None means "unknown" on some extractors (e.g. archive.org
        # progressive files) — only an explicit "none" means audio-only.
        if not height or fmt.get("vcodec") == "none":
            continue
        size = _approx_size(fmt, duration)
        entry = {
            "height": int(height),
            "ext": fmt.get("ext") or "mp4",
            "format_id": fmt.get("format_id"),
            "filesize_approx": size,
            "fps": fmt.get("fps"),
            "has_audio": fmt.get("acodec") not in (None, "none"),
        }
        current = by_height.get(int(height))
        if current is None:
            by_height[int(height)] = entry
        else:
            # Prefer mp4/avc1, then larger (better) size estimate.
            cur_mp4 = current["ext"] == "mp4"
            new_mp4 = entry["ext"] == "mp4"
            if new_mp4 and not cur_mp4:
                by_height[int(height)] = entry
            elif new_mp4 == cur_mp4 and (entry["filesize_approx"] or 0) > (current["filesize_approx"] or 0):
                by_height[int(height)] = entry

    video_formats = [by_height[h] for h in sorted(by_height, reverse=True)]

    # Audio: best m4a stream + standard MP3 bitrates with size estimates.
    audio_formats = []
    best_m4a = None
    for fmt in formats:
        if fmt.get("vcodec") not in (None, "none"):
            continue
        if fmt.get("acodec") in (None, "none"):
            continue
        if (fmt.get("ext") or "") == "m4a":
            abr = fmt.get("abr") or 0
            if best_m4a is None or abr > (best_m4a.get("abr") or 0):
                best_m4a = fmt
    if best_m4a is not None:
        audio_formats.append({
            "kind": "m4a",
            "label": "Fast (M4A)",
            "format_id": best_m4a.get("format_id"),
            "abr": best_m4a.get("abr"),
            "filesize_approx": _approx_size(best_m4a, duration),
        })
    for bitrate in (320, 192, 128):
        size = int(bitrate * 1000 / 8 * duration) if duration else None
        audio_formats.append({
            "kind": "mp3",
            "label": f"MP3 {bitrate} kbps",
            "bitrate": bitrate,
            "filesize_approx": size,
        })

    return {
        "ok": True,
        "id": info.get("id"),
        "title": info.get("title"),
        "thumbnail": info.get("thumbnail"),
        "duration": duration,
        "platform": info.get("extractor_key") or info.get("extractor"),
        "webpage_url": info.get("webpage_url"),
        "is_live": bool(info.get("is_live")),
        "formats": video_formats,
        "audio": audio_formats,
    }


def _error_response(message, status=502, code="server", attempts=None):
    body = {"ok": False, "error": _clean_error(message), "code": code}
    if attempts is not None:
        body["attempts"] = attempts
    return jsonify(body), status


def _classify_error(exc, attempts=None):
    text = str(exc)
    results = [a.get("result") for a in (attempts or [])]
    # If any client hit the bot wall, that is the story — even when the
    # last attempt failed differently (e.g. a timeout afterwards).
    if "bot_check" in results or _looks_like_bot_check(text):
        return _error_response(
            "YouTube is asking to confirm the request is not a bot. "
            "Try again in a moment, or set YT_COOKIES_B64 on the server.",
            status=502, code="bot_check", attempts=attempts)
    if "formats_withheld" in results or _looks_like_formats_withheld(text):
        return _error_response(
            "YouTube answered but withheld downloadable formats for "
            "this video. Try again in a moment.",
            status=502, code="formats_withheld", attempts=attempts)
    if "age_gate" in results or _looks_like_age_gate(text):
        return _error_response(
            "This video is age-restricted and needs a signed-in account.",
            status=403, code="age_gate", attempts=attempts)
    if "Unsupported URL" in text or "is not a valid URL" in text:
        return _error_response("This link is not supported.", status=400,
                               code="invalid_url", attempts=attempts)
    if "Video unavailable" in text or "Private video" in text or "HTTP Error 404" in text:
        return _error_response("This video is unavailable or private.", status=404,
                               code="not_found", attempts=attempts)
    if "timed out" in text.lower() or "timeout" in text.lower():
        return _error_response("The request timed out. Try again.", status=504,
                               code="timeout", attempts=attempts)
    return _error_response(text, status=502, code="server", attempts=attempts)


def _require_api_key():
    if not API_KEY:
        return None
    if request.headers.get("X-API-Key", "") != API_KEY:
        return jsonify({"ok": False, "error": "Missing or wrong API key.", "code": "unauthorized"}), 401
    return None


def _valid_url(url):
    return bool(url) and re.match(r"^https?://[^\s]+$", url.strip()) is not None


@app.after_request
def _cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, X-API-Key"
    resp.headers["Access-Control-Allow-Methods"] = "GET, OPTIONS"
    return resp


# --- PO-token mint diagnostics -------------------------------------------
# /ping only proves the provider process is alive. pot_mint proves it can
# actually mint a token from this server's network (BotGuard reachable).
# The token itself is never returned — only success/failure + class.
# Results are cached for 5 minutes and refreshed in a background thread,
# because Render calls /api/health often and minting is not free.
_POT_MINT_CACHE = {"value": None, "error": None, "at": 0.0}
_POT_MINT_LOCK = threading.Lock()
_POT_MINT_REFRESHING = False
POT_MINT_CACHE_TTL = 300


def _try_pot_mint(timeout=20):
    """Attempt one real token mint. Returns (True/False/None, error_class).

    None means the provider could not be reached at all (mint not
    attempted); False means the mint ran and failed.
    """
    import json as _json

    body = _json.dumps({}).encode("utf-8")
    req = urllib.request.Request(
        POT_BASE_URL + "/get_pot", data=body, method="POST",
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status != 200:
                return False, f"http_{resp.status}"
            data = _json.loads(resp.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as exc:
        return False, f"http_{exc.code}"
    except urllib.error.URLError:
        return None, "provider_unreachable"
    except TimeoutError:
        return False, "timeout"
    except Exception:
        return False, "network"
    # Provider returns session data incl. a token field; check presence
    # only — never surface the value.
    token = data.get("poToken") or data.get("po_token") or data.get("token")
    if token:
        return True, None
    return False, "no_token_in_response"


def _refresh_pot_mint():
    global _POT_MINT_REFRESHING
    try:
        value, error = _try_pot_mint()
        with _POT_MINT_LOCK:
            _POT_MINT_CACHE["value"] = value
            _POT_MINT_CACHE["error"] = error
            _POT_MINT_CACHE["at"] = time.time()
    finally:
        with _POT_MINT_LOCK:
            _POT_MINT_REFRESHING = False


def _pot_mint_status(force=False):
    global _POT_MINT_REFRESHING
    if force:
        _refresh_pot_mint()
    with _POT_MINT_LOCK:
        age = time.time() - _POT_MINT_CACHE["at"]
        value = _POT_MINT_CACHE["value"]
        error = _POT_MINT_CACHE["error"]
        stale = age > POT_MINT_CACHE_TTL
        refreshing = _POT_MINT_REFRESHING
        if stale and not refreshing:
            _POT_MINT_REFRESHING = True
            refreshing = True
    if stale and refreshing and not force:
        threading.Thread(target=_refresh_pot_mint, daemon=True).start()
    return value, error


def _cookies_valid():
    path = _cookie_file()
    if not path:
        return False
    try:
        with open(path, "rb") as fh:
            data = fh.read(65536)
        return bool(data.strip()) and b"youtube" in data.lower()
    except OSError:
        return False


@app.route("/api/health", methods=["GET"])
def health():
    pot_ok = False
    try:
        req = urllib.request.Request(POT_BASE_URL + "/ping", method="GET")
        with urllib.request.urlopen(req, timeout=2) as resp:
            pot_ok = resp.status == 200
    except Exception:
        pot_ok = False
    # ?deep=1 forces a synchronous mint attempt (manual diagnosis);
    # plain health checks use the cached background result.
    pot_mint, pot_mint_error = _pot_mint_status(
        force=(request.args.get("deep") == "1"))
    return jsonify({
        "ok": True,
        "service": "DownTube Server",
        "yt-dlp": yt_dlp.version.__version__,
        "pot_provider": pot_ok,
        "pot_mint": pot_mint,
        "pot_mint_error": pot_mint_error,
        "cookies_configured": bool(_cookie_file()),
        "cookies_valid": _cookies_valid(),
    })


# --- PO-token minting for phones ----------------------------------------
# Architecture: the server mints PO tokens; phones download on-device
# with those tokens (residential IP + valid token beats the bot wall),
# while /api/download stays as the fallback. bgutil 2.0.2 API:
# POST /get_pot {} -> session token bound to a generated visitorData;
# POST /get_pot {"content_binding": "<video_id>"} -> player token bound
# to that video. Both return {"poToken", "contentBinding", "expiresAt"}.
# Session tokens are cached ~30 min; minting is single-flight.
POT_TOKEN_CACHE_TTL = int(os.environ.get("POT_TOKEN_CACHE_TTL", "1800"))
_POT_SESSION_CACHE = {"data": None, "at": 0.0}
_POT_VIDEO_CACHE = {}
_POT_MINT_GUARD = threading.Lock()


def _mint_pot(content_binding=None, timeout=30):
    """One provider mint. Returns dict or raises RuntimeError."""
    import json as _json

    payload = {}
    if content_binding:
        payload["content_binding"] = content_binding
    body = _json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        POT_BASE_URL + "/get_pot", data=body, method="POST",
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status != 200:
                raise RuntimeError(f"http_{resp.status}")
            data = _json.loads(resp.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"http_{exc.code}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError("provider_unreachable") from exc
    except TimeoutError as exc:
        raise RuntimeError("timeout") from exc
    except RuntimeError:
        raise
    except Exception as exc:
        raise RuntimeError("network") from exc
    token = data.get("poToken") or data.get("po_token") or data.get("token")
    if not token:
        raise RuntimeError("no_token_in_response")
    return {
        "po_token": token,
        "content_binding": data.get("contentBinding") or content_binding,
        "expires_at": data.get("expiresAt"),
    }


def _pot_session_token():
    """Cached session token (bound to its visitorData), single-flight."""
    now = time.time()
    with _POT_MINT_GUARD:
        cached = _POT_SESSION_CACHE["data"]
        if cached and now - _POT_SESSION_CACHE["at"] < POT_TOKEN_CACHE_TTL:
            return cached
        minted = _mint_pot()
        _POT_SESSION_CACHE["data"] = minted
        _POT_SESSION_CACHE["at"] = time.time()
        return minted


def _pot_video_token(video_id):
    """Cached per-video player token, single-flight, bounded cache."""
    now = time.time()
    with _POT_MINT_GUARD:
        cached = _POT_VIDEO_CACHE.get(video_id)
        if cached and now - cached[0] < POT_TOKEN_CACHE_TTL:
            return cached[1]
        minted = _mint_pot(content_binding=video_id)
        if len(_POT_VIDEO_CACHE) >= 64:
            _POT_VIDEO_CACHE.clear()
        _POT_VIDEO_CACHE[video_id] = (time.time(), minted)
        return minted


@app.route("/api/pot", methods=["GET", "OPTIONS"])
def pot():
    if request.method == "OPTIONS":
        return ("", 204)
    denied = _require_api_key()
    if denied:
        return denied
    video_id = (request.args.get("video_id") or "").strip()
    if video_id and not re.match(r"^[A-Za-z0-9_-]{6,20}$", video_id):
        return _error_response("Invalid video_id.", status=400, code="invalid_url")
    try:
        session = _pot_session_token()
        payload = {
            "ok": True,
            "po_token": session["po_token"],
            "visitor_data": session["content_binding"],
            "expires_in": POT_TOKEN_CACHE_TTL,
        }
        if video_id:
            player = _pot_video_token(video_id)
            payload["po_token_player"] = player["po_token"]
            payload["video_id"] = video_id
        return jsonify(payload)
    except RuntimeError as exc:
        return _error_response(
            f"PO token minting failed ({exc}). Try again in a moment.",
            status=502, code="pot_error")


@app.route("/api/info", methods=["GET", "OPTIONS"])
def info():
    if request.method == "OPTIONS":
        return ("", 204)
    denied = _require_api_key()
    if denied:
        return denied
    url = (request.args.get("url") or "").strip()
    if not _valid_url(url):
        return _error_response("A valid http(s) url parameter is required.", status=400, code="invalid_url")

    now = time.time()
    with _info_cache_lock:
        cached = _info_cache.get(url)
        if cached and now - cached[0] < INFO_CACHE_TTL:
            return jsonify(cached[1])

    try:
        raw, _attempts = _extract_info(url)
    except ExtractionFailed as exc:
        return _classify_error(exc.last_error, attempts=exc.attempts)
    except Exception as exc:  # pragma: no cover - defensive
        return _error_response(str(exc), status=502, code="server")

    if raw.get("is_live"):
        return _error_response("Live streams cannot be downloaded.", status=400, code="live")

    payload = _build_info_payload(raw)
    with _info_cache_lock:
        _info_cache[url] = (now, payload)
    return jsonify(payload)


def _sanitize_filename(title, fallback="downtube-download"):
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f]', " ", title or "").strip()
    name = re.sub(r"\s+", " ", name)
    return (name[:120].strip() or fallback)


def _download_plan(args):
    """Return (format_selector, postprocessors, merge_output_format, kind)."""
    req_type = (args.get("type") or "").lower()
    fmt_param = (args.get("format") or "").lower()
    merge = (args.get("merge") or "1") not in ("0", "false", "no")

    height = None
    height_raw = args.get("height") or ""
    m = re.match(r"^(\d{3,4})p?$", height_raw.strip())
    if m:
        height = int(m.group(1))
    if height is None:
        m = re.match(r"^(\d{3,4})p?$", fmt_param)
        if m:
            height = int(m.group(1))

    audio_format = (args.get("audio_format") or "").lower()
    if fmt_param in ("mp3", "m4a"):
        audio_format = fmt_param
        req_type = "audio"

    bitrate = 192
    try:
        bitrate = int(args.get("bitrate") or 192)
    except ValueError:
        bitrate = 192
    bitrate = max(64, min(320, bitrate))

    if req_type == "audio" or audio_format in ("mp3", "m4a"):
        if audio_format == "mp3":
            return (
                "bestaudio/best",
                [{"key": "FFmpegExtractAudio", "preferredcodec": "mp3",
                  "preferredquality": str(bitrate)}],
                None,
                "audio",
            )
        return ("bestaudio[ext=m4a]/bestaudio/best", [], None, "audio")

    # Raw yt-dlp format id passthrough (e.g. format=137+140 or format=18).
    if fmt_param and not re.match(r"^\d{3,4}p?$", fmt_param):
        return (args.get("format"), [], "mp4" if merge else None, "video")

    height = height or 720
    height = max(144, min(2160, height))
    if merge:
        selector = (
            f"bestvideo[height<={height}][ext=mp4]+bestaudio[ext=m4a]/"
            f"bestvideo[height<={height}]+bestaudio/"
            f"best[height<={height}]"
        )
        return (selector, [], "mp4", "video")
    selector = f"best[height<={height}][ext=mp4]/best[height<={height}]/best"
    return (selector, [], None, "video")


@app.route("/api/download", methods=["GET", "OPTIONS"])
def download():
    if request.method == "OPTIONS":
        return ("", 204)
    denied = _require_api_key()
    if denied:
        return denied
    url = (request.args.get("url") or "").strip()
    if not _valid_url(url):
        return _error_response("A valid http(s) url parameter is required.", status=400, code="invalid_url")

    selector, postprocessors, merge_fmt, _kind = _download_plan(request.args)

    if not _download_semaphore.acquire(timeout=30):
        return _error_response("Server is busy. Try again in a moment.", status=503, code="busy")

    # Probe first (time-boxed): find a client that can extract this URL
    # before committing to a long download. A blocked IP now fails in
    # ~60s with a classified error + attempts, instead of burning
    # minutes per client inside the download loop. The working client
    # goes first; the rest remain as fallbacks.
    probe_attempts = []
    download_attempts = _attempts_for(url)
    if _is_youtube(url):
        try:
            _probe_info, probe_attempts = _extract_info(url)
        except ExtractionFailed as exc:
            return _classify_error(exc.last_error, attempts=exc.attempts)
        working = [a["client"] for a in probe_attempts if a.get("result") == "ok"]
        if working:
            download_attempts = sorted(
                download_attempts,
                key=lambda lc: 0 if lc[0] == working[0] else 1)

    tmpdir = tempfile.mkdtemp(prefix="downtube-")
    attempts = list(probe_attempts)
    try:
        last_error = None
        downloaded = None
        deadline = time.time() + DOWNLOAD_TIMEOUT
        for label, clients in download_attempts:
            if last_error is not None and time.time() > deadline:
                attempts.append({"client": label, "result": "skipped_time_budget"})
                break
            opts = _opts_for_attempt(url, clients)
            opts.update({
                "format": selector,
                "outtmpl": os.path.join(tmpdir, "%(id)s.%(ext)s"),
                "postprocessors": postprocessors,
                "socket_timeout": ATTEMPT_SOCKET_TIMEOUT,
            })
            if merge_fmt:
                opts["merge_output_format"] = merge_fmt
            try:
                with yt_dlp.YoutubeDL(opts) as ydl:
                    info = ydl.extract_info(url, download=True)
                    downloaded = ydl.prepare_filename(info)
                attempts.append({"client": label, "result": "ok"})
                break
            except Exception as exc:
                # DownloadError and anything else: record and fall through
                # to the next client (a PO-token failure must not end the
                # chain). Non-YouTube URLs have a single attempt anyway.
                last_error = exc
                attempts.append({"client": label, "result": _classify_code(str(exc))})
                # Clean partials before the next attempt.
                for name in os.listdir(tmpdir):
                    try:
                        os.remove(os.path.join(tmpdir, name))
                    except OSError:
                        pass
                continue

        if downloaded is None:
            shutil.rmtree(tmpdir, ignore_errors=True)
            _download_semaphore.release()
            return _classify_error(last_error, attempts=attempts)

        # prepare_filename may not reflect postprocessor extension changes.
        if not os.path.exists(downloaded):
            files = [os.path.join(tmpdir, n) for n in os.listdir(tmpdir)]
            files = [f for f in files if os.path.isfile(f) and not f.endswith(".part")]
            if not files:
                return _error_response("Download produced no file.", status=502, code="server")
            downloaded = max(files, key=os.path.getsize)

        title = (info or {}).get("title") if isinstance(info, dict) else None
        ext = os.path.splitext(downloaded)[1] or ".mp4"
        download_name = _sanitize_filename(title) + ext

        response = send_file(
            downloaded,
            as_attachment=True,
            download_name=download_name,
            conditional=False,
        )

        @response.call_on_close
        def _cleanup():
            shutil.rmtree(tmpdir, ignore_errors=True)
            _download_semaphore.release()

        return response
    except yt_dlp.utils.DownloadError as exc:
        shutil.rmtree(tmpdir, ignore_errors=True)
        _download_semaphore.release()
        return _classify_error(exc, attempts=attempts)
    except Exception as exc:  # pragma: no cover - defensive
        shutil.rmtree(tmpdir, ignore_errors=True)
        _download_semaphore.release()
        return _error_response(str(exc), status=502, code="server", attempts=attempts)


@app.route("/", methods=["GET"])
def index():
    return jsonify({
        "ok": True,
        "service": "DownTube Server",
        "endpoints": ["/api/health", "/api/pot?video_id=", "/api/info?url=", "/api/download?url=&height=720&merge=1"],
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
