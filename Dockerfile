# Production sidecar image for celery-manager.
#
# Build:
#   docker build -t celery-manager:latest .
#
# Run (all-in-one sidecar driven by CM_* environment variables):
#   docker run --rm -p 8000:8000 \
#     -e CM_BROKER_URL=redis://redis:6379/0 \
#     -e CM_DB_URL=sqlite:////data/celery_manager.db \
#     -e CM_SECRET_KEY="$(openssl rand -hex 32)" \
#     -e CM_ADMIN_USER=admin \
#     -e CM_ADMIN_PASSWORD=change-this-password \
#     -e CM_COOKIE_SECURE=false \
#     -v cm_data:/data \
#     celery-manager:latest

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md LICENSE CHANGELOG.md alembic.ini ./
COPY src ./src

RUN pip install --upgrade pip \
    && pip install ".[standalone,redis]" \
    && useradd --create-home --uid 10001 cm \
    && mkdir -p /data \
    && chown -R cm:cm /data /app

USER cm
EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/auth/options', timeout=3)" || exit 1

CMD ["celery-manager", "serve", "--host", "0.0.0.0", "--port", "8000", "--with-events", "--with-alerts"]
