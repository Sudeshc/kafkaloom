# Copyright (c) 2026 Sudesh
# SPDX-License-Identifier: MIT

FROM rust:1.86-slim-bookworm AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
COPY src ./src
COPY web ./web

RUN cargo build --release

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/kafkaloom /usr/local/bin/kafkaloom

ENV KAFKALOOM_HOST=0.0.0.0
ENV KAFKALOOM_PORT=8080
ENV KAFKALOOM_CONFIG=/data/clusters.json
ENV KAFKALOOM_USERS=/data/users.json
ENV KAFKALOOM_AUDIT_LOG=/data/audit.jsonl

VOLUME ["/data"]
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/kafkaloom"]
