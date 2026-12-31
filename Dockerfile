FROM rust:1.85-slim AS build
WORKDIR /app
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
COPY --from=build /app/target/release/c2 /usr/local/bin/c2
EXPOSE 8080
CMD ["c2"]
