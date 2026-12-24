FROM golang:1.26.12 AS builder
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/accelerator ./cmd/accelerator
COPY internal/engine ./internal/engine
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/acceleratord ./cmd/accelerator

FROM builder AS kubo-builder
COPY cmd/ab-kubo ./cmd/ab-kubo
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/ab-kubo ./cmd/ab-kubo

FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14 AS runtime
LABEL org.opencontainers.image.version="0.4.0-rc.4"
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
WORKDIR /app
COPY deploy/field/requirements.lock deploy/field/logo.lock /tmp/
RUN command -v openssl && python -m pip install --no-cache-dir --only-binary=:all: --require-hashes -r /tmp/requirements.lock -r /tmp/logo.lock && mkdir -p /data /run/acc && chown 10001:10001 /data /run/acc
COPY --from=builder --chown=10001:10001 /out/acceleratord /app/
COPY --chown=10001:10001 deploy/field/unified.py deploy/field/logo.py deploy/field/ab.py deploy/field/bsc.py deploy/field/logo_feed.py deploy/field/service.py deploy/field/start.py deploy/field/settings.py deploy/field/telemetry.py deploy/field/ads.py deploy/field/ad_images.py deploy/field/health.py fetchd/src/fetchd*.py deploy/r128/watch.py deploy/r129/probe.py /app/
USER 10001:10001
ENTRYPOINT ["python","start.py"]

FROM runtime AS isolated
COPY --from=kubo-builder /out/ab-kubo /app/
COPY deploy/field/isolated.py /app/
ENTRYPOINT ["python","isolated.py"]

FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14 AS logo
LABEL org.opencontainers.image.version="0.4.0-rc.4"
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
WORKDIR /app
COPY deploy/field/logo.lock /tmp/
RUN python -m pip install --no-cache-dir --only-binary=:all: --require-hashes -r /tmp/logo.lock
COPY --chown=10001:10001 deploy/field/logo.py deploy/field/settings.py fetchd/src/fetchd*.py /app/
USER 10001:10001
ENTRYPOINT ["python","logo.py"]

FROM runtime AS release
