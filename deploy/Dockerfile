FROM rust:1.94-alpine AS builder
RUN apk add --no-cache musl-dev

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
COPY migrations/ migrations/

RUN cargo build --release --target x86_64-unknown-linux-musl \
 && mkdir -p /out/var/cache/shirabe/coverart

FROM ghcr.io/dorskfr/base-static:debian13@sha256:1306fdf38923aadcb4d7c4d16d4ffc7e88056f864a623707643fc891735db52c
COPY --from=builder /app/target/x86_64-unknown-linux-musl/release/shirabe /usr/local/bin/shirabe
COPY --from=builder --chown=65532:65532 /out/var/cache/shirabe /var/cache/shirabe
USER 65532:65532
EXPOSE 8800
ENTRYPOINT ["/usr/local/bin/shirabe"]
