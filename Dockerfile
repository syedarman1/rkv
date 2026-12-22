FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
# The cache mounts keep downloaded crates and compiled dependencies between
# builds. They aren't part of the image, so the binary is copied out.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p rkv-server && cp target/release/rkv-server /

FROM debian:bookworm-slim
# redis-tools has redis-cli, for the health check and for trying things out.
RUN apt-get update && apt-get install -y --no-install-recommends redis-tools \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system rkv && mkdir /data && chown rkv /data
COPY --from=build /rkv-server /usr/local/bin/
USER rkv
VOLUME /data
EXPOSE 6380
HEALTHCHECK --interval=2s --timeout=2s --retries=5 \
    CMD redis-cli -p 6380 PING | grep -q PONG
# Further options go after the image name: docker run rkv --fsync batch
ENTRYPOINT ["rkv-server", "--addr", "0.0.0.0:6380", "--data-dir", "/data"]
