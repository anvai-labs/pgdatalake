# Stock PostgreSQL 19 with the lakehouse extension (the stock package).
#
# Build from the repository root, so the build can see the shared sources:
#   docker build -f src/backend/access/lakehouse/stock/docker/Dockerfile -t anvai-lake:dev .
#
# The first stage compiles the extension against the PostgreSQL the official
# image ships. The second stage is that image plus the three installed pieces:
# the module, the control file and the SQL scripts.
ARG PG_IMAGE=postgres:19

FROM ${PG_IMAGE} AS build
# keep in step with core/rust-toolchain.toml
ARG RUST_PIN=1.100.0
ARG CBINDGEN_VERSION=0.29.4
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        build-essential ca-certificates curl pkg-config python3 \
        "postgresql-server-dev-${PG_MAJOR}" \
 && rm -rf /var/lib/apt/lists/*
ENV RUSTUP_HOME=/opt/rustup CARGO_HOME=/opt/cargo PATH=/opt/cargo/bin:$PATH
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
      | sh -s -- -y --profile minimal --default-toolchain "${RUST_PIN}" \
 && cargo install --locked cbindgen --version "${CBINDGEN_VERSION}"
WORKDIR /src
COPY src/backend/access/lakehouse src/backend/access/lakehouse
RUN make -j"$(nproc)" -C src/backend/access/lakehouse/stock \
 && make -C src/backend/access/lakehouse/stock install DESTDIR=/out

FROM ${PG_IMAGE}
COPY --from=build /out/ /
LABEL org.opencontainers.image.title="Anvai Lake stock package" \
      org.opencontainers.image.description="PostgreSQL 19 with the lakehouse extension: Iceberg tables through a foreign data wrapper" \
      org.opencontainers.image.source="https://github.com/anvai-labs/pgdatalake" \
      org.opencontainers.image.licenses="PostgreSQL"
