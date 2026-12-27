FROM rust:1.100-trixie AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p match-server

FROM debian:trixie-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /src/target/release/match-server /usr/local/bin/
USER 10001
ENTRYPOINT ["match-server"]
