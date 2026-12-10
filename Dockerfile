# DownTube Server — Flask + yt-dlp + bgutil PO-token provider, one container.
FROM node:22-slim AS nodebin

FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    POT_BASE_URL=http://127.0.0.1:4416 \
    PORT=10000

# ffmpeg (merge/convert), git+curl (provider build), ca-certificates,
# build tools + cairo libs so the provider's canvas dependency can build
# from source if no prebuilt binary matches.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ffmpeg git curl ca-certificates unzip \
      python3 make g++ libcairo2-dev libpango1.0-dev libjpeg-dev libgif-dev librsvg2-dev \
 && rm -rf /var/lib/apt/lists/*

# Node.js runtime for the PO-token provider (copied from the node image)
COPY --from=nodebin /usr/local/bin/node /usr/local/bin/node
COPY --from=nodebin /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s /usr/local/lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
 && node --version && npm --version

# Deno — yt-dlp's default JavaScript runtime for YouTube challenges
RUN curl -fsSL https://deno.land/install.sh | DENO_INSTALL=/usr/local sh \
 && deno --version

# bgutil PO-token provider (HTTP server). Keep the branch in step with the
# bgutil-ytdlp-pot-provider pip plugin version in requirements.txt.
ARG POT_VERSION=2.0.2
RUN git clone --single-branch --branch ${POT_VERSION} \
      https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /opt/bgutil \
 && cd /opt/bgutil/server \
 && npm ci \
 && npx tsc \
 && npm prune --omit=dev \
 && ls build/main.js

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py start.sh ./
RUN chmod +x start.sh

EXPOSE 10000
HEALTHCHECK --interval=30s --timeout=10s --start-period=40s \
  CMD python -c "import urllib.request,os; urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('PORT','10000')+'/api/health', timeout=5)" || exit 1

CMD ["./start.sh"]
