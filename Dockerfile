# syntax=docker/dockerfile:1
FROM node:24.21.0-bookworm AS web
ARG WEB_UI=true
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm if [ "$WEB_UI" = true ]; then npm ci; fi
COPY web ./
RUN if [ "$WEB_UI" = true ]; then npm run build; else mkdir -p dist; fi

FROM rust:1.96.0-bookworm AS image-codecs
RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources \
    && apt-get update && apt-get install -y --no-install-recommends \
       build-essential ca-certificates cmake git ninja-build nasm pkg-config \
       libbrotli-dev libpng-dev libjpeg-dev liblcms2-dev libheif-dev libwebp-dev libvips-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /build/image
COPY src/processing/image/native/dependencies.sh ./
RUN sh dependencies.sh
FROM image-codecs AS image-tools
RUN apt-get update && apt-get install -y --no-install-recommends libjxl-dev libavif-dev && rm -rf /var/lib/apt/lists/*
COPY src/processing/image/native/hdr.sh ./
RUN sh hdr.sh
COPY src/processing/image/native/build.sh src/processing/image/native/image.c src/processing/image/native/source.h src/processing/image/native/encode.h src/processing/image/native/hdr.h src/processing/image/native/io.h src/processing/image/native/jpeg.cc ./
RUN sh build.sh
RUN --mount=type=bind,source=src/runtime/init_data.c,target=/tmp/init_data.c \
    cc -Os -Wall -Wextra -Werror /tmp/init_data.c -o /opt/mokyu/bin/mokyu-init-data

FROM rust:1.96.0-bookworm AS build
ARG WEB_UI=true
RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources \
    && apt-get update && apt-get install -y --no-install-recommends cmake protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
COPY --from=web /web/dist ./web/dist
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    cargo clean --release --package mokyu && \
    if [ "$WEB_UI" = true ]; then cargo build --release --locked --bin mokyu; \
    else cargo build --release --locked --no-default-features --bin mokyu; fi \
    && cp target/release/mokyu /mokyu

FROM debian:bookworm-slim AS image-runtime
COPY --from=image-codecs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources \
    && apt-get update && apt-get install -y --no-install-recommends libvips42 libjxl0.7 libavif15 libcap2-bin \
    && rm -rf /var/lib/apt/lists/*
COPY --from=image-tools /opt/mokyu /opt/mokyu

FROM image-runtime
ENV MALLOC_MMAP_THRESHOLD_=131072
COPY --from=build /mokyu /usr/local/bin/mokyu
RUN mkdir -p /data /config \
    && chown 10001:10001 /data \
    && setcap cap_chown,cap_dac_override=ep /opt/mokyu/bin/mokyu-init-data
USER 10001:10001
EXPOSE 9000 9001 9002 9003
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s CMD mokyu cli status --ready >/dev/null || exit 1
ENTRYPOINT ["/usr/local/bin/mokyu"]
