FROM rust

WORKDIR /usr/src/rinha
RUN mkdir src; touch src/main.rs
COPY Cargo.toml Cargo.lock http_grammar ./
RUN cargo fetch
COPY src/ ./src/
EXPOSE 9000

RUN cargo build --release
CMD ./target/release/rinha2025
