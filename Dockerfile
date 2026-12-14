# The release image of calg: the page first, then the binary (`--features page`), then a small runtime.
# Built only by scripts/release.sh on a pushed version tag (see .forgejo/workflows/release.yml), never on a push.
# Node and the runtime base are pinned by digest; Rust follows current stable (the tag, not an exact compiler).

FROM docker.io/library/node:22-bookworm-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070 AS page
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

FROM docker.io/library/rust:1-bookworm AS build
# vstorage links the system SQLite for its status files
RUN apt-get update && apt-get install -y --no-install-recommends libsqlite3-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY src src
COPY migrations migrations
COPY --from=page /src/web/dist web/dist
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --features page \
    && cp target/release/calg /calg

# `buildah build --target binary --output ...` writes just the binary
FROM scratch AS binary
COPY --from=build /calg /calg

FROM docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends libsqlite3-0 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /nonexistent --shell /usr/sbin/nologin calg
COPY --from=build /calg /usr/local/bin/calg
USER 10001
EXPOSE 8480
ENTRYPOINT ["/usr/local/bin/calg", "serve"]
