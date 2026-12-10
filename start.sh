#!/bin/sh
set -e

# Keep yt-dlp fresh across deploys/restarts (YouTube changes often).
# Set UPDATE_YTDLP=0 to skip.
if [ "${UPDATE_YTDLP:-1}" = "1" ]; then
  # Master branch until the stable web-client crash is fixed (see
  # requirements.txt). Keep the plugin pinned to the provider version.
  pip install -q -U "yt-dlp[default] @ https://github.com/yt-dlp/yt-dlp/archive/refs/heads/master.zip" "bgutil-ytdlp-pot-provider==2.0.2" || true
fi

# PO-token provider (background, same container — one Render service).
node /opt/bgutil/server/build/main.js --port 4416 &
POT_PID=$!

# Wait briefly for the provider to answer; continue even if slow.
i=0
while [ $i -lt 20 ]; do
  if python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:4416/ping', timeout=2)" 2>/dev/null; then
    echo "PO-token provider is up"
    break
  fi
  i=$((i + 1))
  sleep 1
done

# If the provider dies, take the container down so Render restarts it.
( while kill -0 "$POT_PID" 2>/dev/null; do sleep 5; done; echo "PO-token provider exited"; kill -TERM 1 ) &

# Worker timeout must exceed DOWNLOAD_TIMEOUT plus file-transfer time,
# otherwise gunicorn kills the worker mid-download.
exec gunicorn -w 1 --threads 4 --timeout 900 --graceful-timeout 30 \
  -b "0.0.0.0:${PORT:-10000}" app:app
