# syntax=docker/dockerfile:1
#
# kaf as a container: a static musl binary on distroless, running as a non-root
# user, entrypoint `kaf`.
#
#   docker build -t kaf .                                   # from source, for the build host's architecture
#   docker buildx build --platform linux/amd64,linux/arm64 -t kaf .   # multi-arch from source (QEMU for the foreign one)
#   docker buildx build --target prebuilt ...               # release images: binaries from ./dist (see below)
#
#   docker run --rm -it --network host kaf topics            # localhost:9092 of the host
#   docker run --rm -v ~/.kaf:/home/nonroot/.kaf kaf topics  # with your config
#
# The `prebuilt` target packs the musl binaries the release workflow already
# built (dist/linux_amd64/kaf, dist/linux_arm64/kaf) instead of compiling again.

FROM rust:1-alpine AS build
# gcc: ring and mimalloc compile C; musl-dev: libc headers. Both are in the image already
# (kept explicit: the build breaks without them).
RUN apk add --no-cache gcc musl-dev
WORKDIR /src
# Only what the build reads: the workspace (vendor/krafka is [patch.crates-io]'d in).
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY vendor vendor
COPY LICENSE README.md ./
# Official musl targets link statically by default; strip at link time like release.yml does
# (the release profile's strip = true only removes debug info on musl). The cache mounts keep
# repeated local builds fast; nothing from them ends up in the image.
ENV CARGO_BUILD_BUILD_DIR=/cache/target CARGO_TARGET_DIR=/cache/target RUSTFLAGS="-C link-arg=-s"
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/cache/target \
    cargo build --release --locked -p kaf \
 && install -D /cache/target/release/kaf /out/kaf

# distroless/static: CA certificates, tzdata, /etc/passwd with "nonroot" (65532)
# and its home /home/nonroot (where kaf looks for ~/.kaf/config). No shell.
FROM gcr.io/distroless/static-debian12:nonroot AS base
ENTRYPOINT ["/usr/local/bin/kaf"]
LABEL org.opencontainers.image.title="kaf" \
      org.opencontainers.image.description="Kafka CLI, terminal UI and MCP server" \
      org.opencontainers.image.source="https://github.com/birdayz/kaf" \
      org.opencontainers.image.documentation="https://github.com/birdayz/kaf/blob/rust-rewrite/README.md" \
      org.opencontainers.image.licenses="Apache-2.0"

FROM base AS prebuilt
ARG TARGETARCH
COPY --chmod=0755 dist/linux_${TARGETARCH}/kaf /usr/local/bin/kaf

# The default target.
FROM base AS source
COPY --from=build --chmod=0755 /out/kaf /usr/local/bin/kaf
