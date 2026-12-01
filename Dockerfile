# pgfanout with the PostgreSQL client tools it needs (psql, pg_dump, pg_restore).
#
# The client major version must be at least the server's, because pg_dump refuses
# a newer server. Pick it at build time:
#   docker build --build-arg PG_MAJOR=16 -t pgfanout:pg16 .
ARG PG_MAJOR=17
FROM postgres:${PG_MAJOR}-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-pip \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml README.md LICENSE NOTICE /build/
COPY src/ /build/src/
RUN pip install --no-cache-dir --break-system-packages /build \
    && rm -rf /build

# Run the tools directly, e.g. `docker run IMAGE pgfanout-dump --help`.
ENTRYPOINT []
