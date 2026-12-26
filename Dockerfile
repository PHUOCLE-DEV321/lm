# Build stage (latest stable Rust on Debian bookworm to match Cargo.lock & libssl3 ABI)
FROM rust:slim-bookworm AS builder
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY index.html ./
COPY src ./src

RUN cargo build --release

# Runtime stage
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    ffmpeg \
    chromium \
    libssl3 \
    python3 \
    unzip \
    && curl -fsSL https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp -o /usr/local/bin/yt-dlp \
    && chmod a+rx /usr/local/bin/yt-dlp \
    && (arch="$(uname -m)" \
        && if [ "$arch" = "x86_64" ]; then deno_arch="x86_64"; else deno_arch="aarch64"; fi \
        && curl -fsSL "https://github.com/denoland/deno/releases/latest/download/deno-${deno_arch}-unknown-linux-gnu.zip" -o /tmp/deno.zip \
        && unzip -q /tmp/deno.zip -d /usr/local/bin \
        && chmod a+rx /usr/local/bin/deno \
        && rm -f /tmp/deno.zip || true) \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/rust-ytdl /usr/local/bin/rust-ytdl

ENV HOST=0.0.0.0
ENV PORT=3000
ENV CHROME_BIN=/usr/bin/chromium

EXPOSE 3000

CMD ["/usr/local/bin/rust-ytdl"]
