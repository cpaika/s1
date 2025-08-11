FROM rust:1.75-slim as builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
RUN apt-get update && apt-get install -y pkg-config libssl-dev
# Note: eval crate disabled due to arrow dependency conflicts
# RUN cargo build --release --bin eval

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
# COPY --from=builder /app/target/release/eval /usr/local/bin/eval
CMD ["echo", "Eval service disabled due to dependency conflicts"]