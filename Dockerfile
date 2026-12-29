FROM rust:1.100-trixie AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --workspace --bins && \
    mkdir /out && \
    for bin in match-server match-bench counter-server counter-archive counter-settle counter-adl-relay private-gateway adl-service market-service price-service bar-writer public-gateway; do \
        install -s "target/release/$bin" /out/; \
    done

FROM debian:trixie-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/ /usr/local/bin/
USER 10001
ENTRYPOINT ["match-server"]
