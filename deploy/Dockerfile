FROM rust:1.99.1-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY apps ./apps
COPY crates ./crates
COPY configs ./configs
COPY tests ./tests
RUN cargo build --release --locked -p raft-server -p raft-cli

FROM debian:trixie-slim
RUN install -d -o 10001 -g 10001 /data /sessions
COPY --from=build /src/target/release/raft-server /src/target/release/raft-cli /usr/local/bin/
USER 10001:10001
