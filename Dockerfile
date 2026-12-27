FROM golang:1.26.12 AS builder
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/accelerator ./cmd/accelerator
COPY cmd/bsc-blockfeed ./cmd/bsc-blockfeed
COPY cmd/wantsniff ./cmd/wantsniff
COPY internal/engine ./internal/engine
COPY internal/chainfeed ./internal/chainfeed
COPY internal/pinning ./internal/pinning
COPY internal/retrieval ./internal/retrieval
# BSC chainfeed types pull BLS code that requires cgo; netgo+static keeps release binaries portable.
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/acceleratord ./cmd/accelerator \
    && CGO_ENABLED=1 GOTOOLCHAIN=local go build -tags netgo -mod=readonly -trimpath -ldflags="-s -w -linkmode external -extldflags=-static" -o /out/bsc-blockfeed ./cmd/bsc-blockfeed \
    && CGO_ENABLED=0 GOTOOLCHAIN=local go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/wantsniff ./cmd/wantsniff

FROM builder AS kubo-builder
COPY tests/tools/ab-kubo ./tests/tools/ab-kubo
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/ab-kubo ./tests/tools/ab-kubo

FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14 AS runtime
LABEL org.opencontainers.image.version="0.4.0-rc.6"
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
WORKDIR /app
COPY deploy/production/requirements.lock deploy/production/logo.lock /tmp/
RUN command -v openssl && python -m pip install --no-cache-dir --only-binary=:all: --require-hashes -r /tmp/requirements.lock -r /tmp/logo.lock && mkdir -p /data /run/acc && chown 10001:10001 /data /run/acc
COPY --from=builder --chown=10001:10001 /out/acceleratord /out/bsc-blockfeed /out/wantsniff /app/
COPY --chown=10001:10001 services/field/unified.py services/field/logo.py services/field/ab.py services/field/bsc.py services/field/logo_feed.py services/field/service.py services/field/start.py services/field/settings.py services/field/telemetry.py services/field/ads.py services/field/ad_images.py services/field/health.py services/fetchd/src/fetchd*.py services/fetchd/src/geyser_pb2.py services/fetchd/src/geyser_pb2_grpc.py services/fetchd/src/solana_storage_pb2.py services/field/watch.py services/field/probe.py services/field/ipni_store.py services/field/wantsniff.py /app/
USER 10001:10001
ENTRYPOINT ["python","start.py"]

FROM runtime AS isolated
COPY --from=kubo-builder /out/ab-kubo /app/
COPY services/field/isolated.py /app/
ENTRYPOINT ["python","isolated.py"]

FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14 AS logo
LABEL org.opencontainers.image.version="0.4.0-rc.6"
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
WORKDIR /app
COPY deploy/production/logo.lock /tmp/
RUN python -m pip install --no-cache-dir --only-binary=:all: --require-hashes -r /tmp/logo.lock
COPY --chown=10001:10001 services/field/logo.py services/field/settings.py services/fetchd/src/fetchd*.py /app/
USER 10001:10001
ENTRYPOINT ["python","logo.py"]

FROM runtime AS release
