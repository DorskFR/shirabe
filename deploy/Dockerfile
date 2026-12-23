FROM rust:1.94-alpine AS builder
RUN apk add --no-cache musl-dev
ADD --checksum=sha256:6de0005fc0d414551da45d679bca258565d521ff8ee51c9da10ceed6b957a033 \
    https://github.com/rust-secure-code/cargo-auditable/releases/download/v0.7.8/cargo-auditable-x86_64-unknown-linux-musl.tar.xz /tmp/cargo-auditable.tar.xz
RUN tar -xJf /tmp/cargo-auditable.tar.xz -C /usr/local/cargo/bin --strip-components=1 \
      cargo-auditable-x86_64-unknown-linux-musl/cargo-auditable

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
COPY migrations/ migrations/

RUN cargo auditable build --release --locked --target x86_64-unknown-linux-musl \
 && mkdir -p /out/var/cache/shirabe/coverart

FROM ghcr.io/dorskfr/base-static:debian13@sha256:1306fdf38923aadcb4d7c4d16d4ffc7e88056f864a623707643fc891735db52c
COPY --from=builder /app/target/x86_64-unknown-linux-musl/release/shirabe /usr/local/bin/shirabe
COPY --from=builder --chown=65532:65532 /out/var/cache/shirabe /var/cache/shirabe
USER 65532:65532
EXPOSE 8800
CMD ["shirabe"]
