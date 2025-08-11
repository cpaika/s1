FROM rust:latest as builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
# Remove e2e-tests from workspace for Docker build
RUN sed -i '/e2e-tests/d' Cargo.toml
RUN apt-get update && apt-get install -y pkg-config libssl-dev
RUN cargo build --release --bin coordinator

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/coordinator /usr/local/bin/coordinator
EXPOSE 8081
CMD ["coordinator"]