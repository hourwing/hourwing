# syntax=docker/dockerfile:1.7
# Multi-stage build for the unified Hourwing distributed tablet binary.
# Build from the repository root:
#   docker build -f deploy/docker-compose/Dockerfile -t hourwing:local .

FROM rust:1.88-bookworm AS builder
WORKDIR /src

# Install native build deps needed by jemalloc / zstd-sys.
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config make g++ cmake perl \
    && rm -rf /var/lib/apt/lists/*

COPY engine /src/engine
WORKDIR /src/engine

RUN cargo build --release --locked -p hourwing --bin hourwing \
    && strip /src/engine/target/release/hourwing

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --shell /usr/sbin/nologin hourwing \
    && mkdir -p /var/lib/hourwing /etc/hourwing/tls \
    && chown -R hourwing:hourwing /var/lib/hourwing /etc/hourwing/tls \
    && chmod 0700 /etc/hourwing/tls

COPY --from=builder /src/engine/target/release/hourwing /usr/local/bin/hourwing
COPY deploy/docker-compose/entrypoint.sh /usr/local/bin/hourwing-entrypoint.sh
RUN chmod 0755 /usr/local/bin/hourwing /usr/local/bin/hourwing-entrypoint.sh

USER hourwing
VOLUME ["/var/lib/hourwing"]
EXPOSE 9201 9301

ENTRYPOINT ["/usr/local/bin/hourwing-entrypoint.sh"]
