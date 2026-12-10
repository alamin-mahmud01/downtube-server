"""
DownTube Server — Flask + yt-dlp download API.

Endpoints:
  GET /api/health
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


# Player-client attempts for YouTube. The first uses the web client so the
# PO-token provider can mint tokens for it; the rest are fallbacks. Any
# failure on one client falls through to the next (bot checks, missing
# formats and extractor bugs all occur in the wild); the final error is
# classified only after every attempt fails.
_YT_CLIENT_ATTEMPTS = [
    ["web"],
    ["android_vr"],
    ["android"],
    ["ios"],
    ["tv"],
    ["web_safari", "web_creator"],
    ["web_embedded"],
]

_BOT_MARKERS = ("sign in to confirm", "not a bot", "confirm you’re not a bot",
                "confirm you're not a bot")
_AGE_MARKERS = ("age-restricted", "age restricted", "confirm your age",
                "inappropriate for some users")


def _looks_like_bot_check(message):
    m = (message or "").lower()
    return any(marker in m for marker in _BOT_MARKERS)


def _looks_like_age_gate(message):
    m = (message or "").lower()
    return any(marker in m for marker in _AGE_MARKERS)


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
        "socket_timeout": 30,
        "retries": 5,
        "fragment_retries": 10,
        "file_access_retries": 3,
        "extractor_args": {
            "youtubepot-bgutilhttp": {"base_url": [POT_BASE_URL]},
        },
    }
    cookie = _cookie_file()
    if cookie:
        opts["cookiefile"] = cookie
    return opts


def _opts_for_attempt(url, clients):
    opts = _base_opts()
    if _is_youtube(url) and clients:
        opts["extractor_args"]["youtube"] = {"player_client": clients}
    return opts


def _attempts_for(url):
    if _is_youtube(url):
        return _YT_CLIENT_ATTEMPTS
    return [None]


def _extract_info(url):
    """extract_info with YouTube client fallback on bot checks."""
    last_error = None
    for clients in _attempts_for(url):
        try:
            with yt_dlp.YoutubeDL(_opts_for_attempt(url, clients)) as ydl:
                return ydl.extract_info(url, download=False)
        except yt_dlp.utils.DownloadError as exc:
            last_error = exc
            if _is_youtube(url):
                continue
            raise
    raise last_error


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


def _error_response(message, status=502, code="server"):
    return jsonify({"ok": False, "error": _clean_error(message), "code": code}), status


def _classify_error(exc):
    text = str(exc)
    if _looks_like_bot_check(text):
        return _error_response(
            "YouTube is asking to confirm the request is not a bot. "
            "Try again in a moment, or set YT_COOKIES_B64 on the server.",
            status=502, code="bot_check")
    if _looks_like_age_gate(text):
        return _error_response(
            "This video is age-restricted and needs a signed-in account.",
            status=403, code="age_gate")
    if "Unsupported URL" in text or "is not a valid URL" in text:
        return _error_response("This link is not supported.", status=400, code="invalid_url")
    if "Video unavailable" in text or "Private video" in text or "HTTP Error 404" in text:
        return _error_response("This video is unavailable or private.", status=404, code="not_found")
    if "timed out" in text.lower() or "timeout" in text.lower():
        return _error_response("The request timed out. Try again.", status=504, code="timeout")
    return _error_response(text, status=502, code="server")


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


@app.route("/api/health", methods=["GET"])
def health():
    pot_ok = False
    try:
        req = urllib.request.Request(POT_BASE_URL + "/ping", method="GET")
        with urllib.request.urlopen(req, timeout=2) as resp:
            pot_ok = resp.status == 200
    except Exception:
        pot_ok = False
    return jsonify({
        "ok": True,
        "service": "DownTube Server",
        "yt-dlp": yt_dlp.version.__version__,
        "pot_provider": pot_ok,
        "cookies_configured": bool(_cookie_file()),
    })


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
        raw = _extract_info(url)
    except yt_dlp.utils.DownloadError as exc:
        return _classify_error(exc)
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

    tmpdir = tempfile.mkdtemp(prefix="downtube-")
    try:
        last_error = None
        downloaded = None
        deadline = time.time() + DOWNLOAD_TIMEOUT
        for clients in _attempts_for(url):
            if last_error is not None and time.time() > deadline:
                break
            opts = _opts_for_attempt(url, clients)
            opts.update({
                "format": selector,
                "outtmpl": os.path.join(tmpdir, "%(id)s.%(ext)s"),
                "postprocessors": postprocessors,
                "socket_timeout": 30,
            })
            if merge_fmt:
                opts["merge_output_format"] = merge_fmt
            try:
                with yt_dlp.YoutubeDL(opts) as ydl:
                    info = ydl.extract_info(url, download=True)
                    downloaded = ydl.prepare_filename(info)
                break
            except yt_dlp.utils.DownloadError as exc:
                last_error = exc
                # Clean partials before the next attempt.
                for name in os.listdir(tmpdir):
                    try:
                        os.remove(os.path.join(tmpdir, name))
                    except OSError:
                        pass
                if _is_youtube(url):
                    continue
                raise

        if downloaded is None:
            raise last_error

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
        return _classify_error(exc)
    except Exception as exc:  # pragma: no cover - defensive
        shutil.rmtree(tmpdir, ignore_errors=True)
        _download_semaphore.release()
        return _error_response(str(exc), status=502, code="server")


@app.route("/", methods=["GET"])
def index():
    return jsonify({
        "ok": True,
        "service": "DownTube Server",
        "endpoints": ["/api/health", "/api/info?url=", "/api/download?url=&height=720&merge=1"],
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
