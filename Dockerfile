# ---------- build web ----------
FROM node:22-alpine AS web-builder

WORKDIR /web

ARG NPM_REGISTRY=""
COPY web/package.json web/package-lock.json* ./
RUN if [ -n "$NPM_REGISTRY" ]; then npm config set registry "$NPM_REGISTRY"; fi \
    && (npm ci || npm install)

COPY web/index.html web/tsconfig.json web/tsconfig.app.json web/tsconfig.node.json web/vite.config.ts ./
COPY web/src/ ./src/
RUN npm run build

# ---------- build ----------
FROM python:3.12-slim AS builder

WORKDIR /app

ARG PIP_INDEX_URL=""
COPY pyproject.toml ./
RUN if [ -n "$PIP_INDEX_URL" ]; then \
        pip install --no-cache-dir -i "$PIP_INDEX_URL" ".[kafka]"; \
    else \
        pip install --no-cache-dir ".[kafka]"; \
    fi

COPY app/ app/
COPY alembic.ini ./
COPY alembic/ alembic/

# ---------- runtime ----------
FROM python:3.12-slim

ARG TZ=Asia/Shanghai
ENV TZ=${TZ}

WORKDIR /app

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends tzdata \
    && ln -snf "/usr/share/zoneinfo/${TZ}" /etc/localtime \
    && echo "${TZ}" > /etc/timezone \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd -r scheduler && useradd -r -g scheduler scheduler

COPY --from=builder /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages
COPY --from=builder /usr/local/bin /usr/local/bin
COPY --from=builder /app /app
COPY --from=web-builder /web/dist /app/web/dist

USER scheduler

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=3s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2)" || exit 1

# 默认启动 API + 内嵌 Scheduler
CMD ["uvicorn", "app.main:app", "--no-proxy-headers", "--host", "0.0.0.0", "--port", "8000"]
