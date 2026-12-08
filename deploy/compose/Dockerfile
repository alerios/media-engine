# syntax=docker/dockerfile:1.7
# One image, two binaries (media-engine and echo-app). Build context is the repo root:
#   docker build -f deploy/compose/Dockerfile -t media-engine:dev .
# rust-toolchain.toml pins 1.100.1 (no such docker tag): rustup installs the exact version on first cargo call.
# digest: sha256:bb875b0f8ce726053e259034848c471840e96bfe591fd52556178ae9a05e6126
FROM rust:1.100-slim-bookworm@sha256:bb875b0f8ce726053e259034848c471840e96bfe591fd52556178ae9a05e6126 AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked \
      -p media-engine -p echo-app \
    && mkdir /out \
    && for b in media-engine echo-app; do \
         cp target/release/$b /out/; done

# SIPp for the e2e and for `SIPP=1 cargo test -p media-engine --test sipp -- --ignored` (not in Ubuntu 24.04 or Debian). Pcap playback needs CAP_NET_RAW, so the
# e2e runs it as a container (`--profile e2e`, cap NET_RAW). Build with `--target sipp`.
# digest: sha256:562111b88caa79c71391c0c4d3c2114a7d5c35915c20561fd893cb1e07929e6b
FROM ubuntu:24.04@sha256:562111b88caa79c71391c0c4d3c2114a7d5c35915c20561fd893cb1e07929e6b AS sipp
ARG SIPP_SHA256=e55b15f567760e9febeef366a1ab51a5239d197a132ce931b78c826d22d31e69
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential cmake ca-certificates curl \
       libncurses-dev libpcap-dev \
    && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL -o /tmp/sipp.tar.gz https://github.com/SIPp/sipp/releases/download/v3.7.7/sipp-3.7.7.tar.gz \
    && echo "${SIPP_SHA256}  /tmp/sipp.tar.gz" | sha256sum -c - \
    && tar xzf /tmp/sipp.tar.gz -C /opt && rm /tmp/sipp.tar.gz \
    && cd /opt/sipp-3.7.7 && cmake -DUSE_PCAP=1 . && make -j"$(nproc)" && install -m755 sipp /usr/local/bin/sipp \
    && rm -rf /opt/sipp-3.7.7
WORKDIR /work/tests/sipp
ENTRYPOINT ["sipp"]

# Silero VAD v5 ONNX model (MIT), fetched at build time and checked against the SHA-256 pinned in the script.
# Never downloaded at run time; the engine reads it from VAD_MODEL_PATH (compose sets /opt/models/silero_vad.onnx).
# digest: sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS model
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
COPY scripts/fetch_vad_model.sh /w/scripts/fetch_vad_model.sh
RUN /w/scripts/fetch_vad_model.sh /opt/models/silero_vad.onnx

# digest: sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home engine
COPY --from=build /out/ /usr/local/bin/
COPY --from=model /opt/models/ /opt/models/
USER engine
# Pick the binary with the command, e.g. `echo-app`.
CMD ["media-engine"]
