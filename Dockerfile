# syntax=docker/dockerfile:1

FROM rust:1.94-bookworm AS flywheel-builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends clang cmake libclang-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/src/flywheel

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --locked --package flywheel

FROM rust:1.94-alpine AS static-builder

ARG TARGETARCH

RUN apk add --no-cache gcc musl-dev

WORKDIR /usr/src/flywheel

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN case "${TARGETARCH:-$(uname -m)}" in \
        amd64|x86_64) target="x86_64-unknown-linux-musl" ;; \
        arm64|aarch64) target="aarch64-unknown-linux-musl" ;; \
        *) echo "unsupported architecture: ${TARGETARCH:-$(uname -m)}" >&2; exit 1 ;; \
    esac \
    && RUSTFLAGS="-C target-feature=+crt-static" \
        cargo build --release --locked --package cacheprog --package flywheel-router --target "$target" \
    && for name in cacheprog flywheel-router; do \
        binary="target/$target/release/$name"; \
        if readelf -l "$binary" | grep -q 'INTERP'; then \
            echo "expected static $name binary, found dynamic interpreter" >&2; \
            exit 1; \
        fi; \
        if readelf -d "$binary" 2>/dev/null | grep -q 'NEEDED'; then \
            echo "expected static $name binary, found shared library dependencies" >&2; \
            exit 1; \
        fi; \
        install -m 0755 "$binary" "/usr/local/bin/$name"; \
    done

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o 65532 -g 65532 /var/lib/flywheel

COPY --from=flywheel-builder /usr/src/flywheel/target/release/flywheel /usr/local/bin/flywheel
COPY --from=static-builder /usr/local/bin/flywheel-router /usr/local/bin/flywheel-router
COPY --from=static-builder /usr/local/bin/cacheprog /usr/local/bin/cacheprog

USER 65532:65532
WORKDIR /var/lib/flywheel

ENTRYPOINT ["flywheel"]
CMD ["serve"]
