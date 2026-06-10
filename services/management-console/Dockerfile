# Empadra management-console service — multi-stage build
FROM python:3.12-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl build-essential \
    && rm -rf /var/lib/apt/lists/*

# Copy source — context is repo root
COPY packages/core/           /build/packages/core/
COPY services/management-console/          /build/services/management-console/

# Install core first (makes empadra package available locally)
RUN pip install /build/packages/core/

# Install service package — no-deps because empadra-core is already installed above
RUN pip install --no-deps /build/services/management-console/

# ── Runtime stage ────────────────────────────────────────────────────────────
FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -r empadra \
    && useradd -r -g empadra -s /sbin/nologin empadra

# Copy installed packages from builder
COPY --from=builder /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages
COPY --from=builder /usr/local/bin /usr/local/bin

USER empadra
WORKDIR /app

EXPOSE 8001

HEALTHCHECK --interval=30s --timeout=10s --start-period=20s --retries=3 \
    CMD curl -sf http://localhost:8001/health || exit 1

CMD ["python", "-m", "empadra_management_console.app"]
