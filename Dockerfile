FROM rust:1.93-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
ENV CARGO_BUILD_JOBS=2
RUN cargo build --locked --release --package asrv-cli

FROM scratch AS archive
COPY --from=build --chmod=0755 /app/target/release/asrv /asrv

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 asrv \
    && useradd --uid 1000 --gid 1000 --no-create-home asrv \
    && install -d -m 0700 -o asrv -g asrv /data
USER 1000:1000
ENV ASRV_HOME=/data
EXPOSE 8790
HEALTHCHECK CMD ["/usr/local/bin/asrv", "health"]
ENTRYPOINT ["/usr/local/bin/asrv"]
CMD ["serve"]

FROM runtime AS packaged
ARG TARGETARCH
COPY --from=release_assets --chmod=0755 /${TARGETARCH}/asrv /usr/local/bin/asrv

FROM runtime AS final
COPY --from=archive --chmod=0755 /asrv /usr/local/bin/asrv
