FROM rust:1.100.1-bookworm AS builder
WORKDIR /app/bot
COPY bot/Cargo.toml bot/Cargo.lock ./
COPY bot/src/ src/
ARG GIT_SHA=unknown
RUN nice -n 19 cargo build --release --locked -j 1

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /app/bot /app/state /app/out /run/secrets
WORKDIR /app
COPY --from=builder /app/bot/target/release/bot /usr/local/bin/bot
USER 1000:1000
ENTRYPOINT ["bot"]
CMD ["run"]
