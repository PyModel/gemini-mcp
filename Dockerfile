FROM rust:1.89-slim-bookworm AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY app/ app/
COPY openai-usage-rs/ openai-usage-rs/
COPY prompt-tool-schema-rs/ prompt-tool-schema-rs/
RUN cargo build --release --locked --bin gemini-gateway

FROM debian:bookworm-slim
LABEL org="Elkaix — Org PyModel LLC"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 1000 --home /data --create-home gateway \
    && chmod 700 /data
COPY --from=builder --chmod=755 /build/target/release/gemini-gateway /usr/local/bin/gemini-gateway
USER gateway
WORKDIR /data
ENV GATEWAY_DATA_DIR=/data GATEWAY_HOST=127.0.0.1 GATEWAY_CALLBACK_HOST=127.0.0.1
EXPOSE 47821 18765
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s CMD ["/usr/local/bin/gemini-gateway", "health"]
ENTRYPOINT ["/usr/local/bin/gemini-gateway"]
CMD ["start"]
