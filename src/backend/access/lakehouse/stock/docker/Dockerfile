# Stock PostgreSQL with the lakehouse extension (the stock package).
#
# Build from the repository root, so the build can see the shared sources:
#   docker build -f src/backend/access/lakehouse/stock/docker/Dockerfile -t anvai-lake:dev .
#
# The first stage compiles the extension against the PostgreSQL the official
# image ships. The second stage is that image plus the installed pieces: the
# module, the control file, the SQL scripts and the two notices files.
#
# The base image is pinned by digest (postgres:19 on Debian 13 when it was
# taken). PostgreSQL 18 and 17 build from the same file with another base:
# pg-images beside this file names the pinned image of each major, and
# "scripts/stock_package.sh compose-env <major>" prints it as PG_IMAGE. The
# default below and the line for 19 in pg-images are the same image; the
# script checks that. The Rust toolchain is the one core/rust-toolchain.toml
# names.
ARG PG_IMAGE=postgres:19@sha256:a3b48114862b375a73475637947e96ac529f8833eb805f85e9b3c7257e5f03e8

FROM ${PG_IMAGE} AS build
ARG RUSTUP_VERSION=1.28.2
ARG RUSTUP_SHA256=20a06e644b0d9bd2fbdbfd52d42540bdde820ea7df86e92e533c073da0cdd43c
ARG CBINDGEN_VERSION=0.29.4
# libicu-dev: the server headers of PostgreSQL 17 and 18 include ICU's
# (utils/pg_locale.h), and the server-dev package does not pull them in.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        build-essential ca-certificates curl pkg-config python3 \
        libicu-dev \
        "postgresql-server-dev-${PG_MAJOR}" \
 && rm -rf /var/lib/apt/lists/*
ENV RUSTUP_HOME=/opt/rustup CARGO_HOME=/opt/cargo PATH=/opt/cargo/bin:$PATH
RUN if [ "$(dpkg --print-architecture)" != amd64 ]; then \
        echo "this image builds on amd64 only (found $(dpkg --print-architecture))" >&2; exit 1; \
    fi \
 && curl --proto '=https' --tlsv1.2 -sSfo /tmp/rustup-init \
      "https://static.rust-lang.org/rustup/archive/${RUSTUP_VERSION}/x86_64-unknown-linux-gnu/rustup-init" \
 && echo "${RUSTUP_SHA256}  /tmp/rustup-init" | sha256sum -c - \
 && chmod +x /tmp/rustup-init \
 && /tmp/rustup-init -y --no-modify-path --default-toolchain none \
 && rm /tmp/rustup-init
WORKDIR /src
# The toolchain file alone first, so the toolchain and cbindgen layers are
# reused until it changes.
COPY src/backend/access/lakehouse/core/rust-toolchain.toml src/backend/access/lakehouse/core/rust-toolchain.toml
RUN cd src/backend/access/lakehouse/core \
 && rustup toolchain install \
 && cargo install --locked cbindgen --version "${CBINDGEN_VERSION}"
COPY src/backend/access/lakehouse src/backend/access/lakehouse
# A developer's tree can hold objects built on the host against the host's
# PostgreSQL. Never link or install those.
RUN find src/backend/access/lakehouse \( -name '*.o' -o -name '*.so' -o -name '*.bc' -o -name '*.a' \) -delete \
 && rm -rf src/backend/access/lakehouse/stock/.pgdatalake-build \
           src/backend/access/lakehouse/core/target
RUN make -j"$(nproc)" -C src/backend/access/lakehouse/stock \
 && make -C src/backend/access/lakehouse/stock install DESTDIR=/out

FROM ${PG_IMAGE}
COPY --from=build /out/ /
LABEL org.opencontainers.image.title="Anvai Lake stock package" \
      org.opencontainers.image.description="PostgreSQL with the lakehouse extension: Iceberg tables through a foreign data wrapper" \
      org.opencontainers.image.source="https://github.com/anvai-labs/pgdatalake"
# No licence label: the module links third-party Rust code under many
# licences. The notices the build can collect are installed with the package;
# the README says what they cover and what they do not.
