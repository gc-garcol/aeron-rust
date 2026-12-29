# Built from the repository root: the example uses the crates of the checkout.
FROM rust:1.100.1-slim-bookworm AS build
WORKDIR /src
COPY crates crates
COPY Cargo.toml rust-toolchain.toml ./
COPY examples/archive-multi-host examples/archive-multi-host
COPY examples/archive-replication examples/archive-replication
# The build keeps its downloads and objects between runs.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build \
    CARGO_TARGET_DIR=/build RUSTUP_TOOLCHAIN=1.100.1 cargo build --release --locked --bins \
      --manifest-path examples/archive-replication/Cargo.toml \
    && mkdir /out \
    && cp $(printf '/build/release/archive_%s ' host backup client) /out/

FROM debian:bookworm-slim
RUN useradd --uid 10001 aeron && install -d -o aeron /data
COPY --from=build /out/ /usr/local/bin/
USER aeron
ENV DATA=/data
