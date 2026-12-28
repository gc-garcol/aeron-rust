# Built from the repository root: the example uses the crates of the checkout.
FROM rust:1.100.1-slim-bookworm AS build
WORKDIR /src
COPY crates crates
COPY Cargo.toml rust-toolchain.toml ./
COPY examples/auction examples/auction
# The build keeps its downloads and objects between runs.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build \
    CARGO_TARGET_DIR=/build RUSTUP_TOOLCHAIN=1.100.1 cargo build --release --locked --bins \
      --manifest-path examples/auction/Cargo.toml \
    && mkdir /out \
    && cp $(printf '/build/release/auction_%s ' node gateway backup standby restore) /out/

FROM debian:bookworm-slim
RUN useradd --uid 10001 auction && install -d -o auction /data
COPY --from=build /out/ /usr/local/bin/
USER auction
