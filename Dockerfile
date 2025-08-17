FROM rust

WORKDIR /usr/src/rinha

COPY Cargo.toml Cargo.lock ./

RUN mkdir src && \
    echo "fn main() {}" > src/main.rs && \
    cargo build --release

COPY src/ ./src/

RUN cargo build --release

EXPOSE 9000
CMD ["./target/release/rinha2025"]
