# ---- build ----
FROM rust:1-slim-bookworm AS build
WORKDIR /app

# Build dependencies first so code changes don't rebuild them.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs \
 && cargo build --release --locked \
 && rm -rf src

COPY src src
COPY static static
RUN touch src/main.rs && cargo build --release --locked

# ---- run ----
FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 app
COPY --from=build /app/target/release/redis-migrator /usr/local/bin/redis-migrator
USER app
ENV PORT=8080 RUST_LOG=info
EXPOSE 8080
CMD ["redis-migrator"]
