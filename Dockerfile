# pgfanout with the PostgreSQL client tools it needs (psql, pg_dump, pg_restore).
#
# Use the server's major version for the client: pg_dump refuses a newer server, and
# a newer client's output may not restore on an older one. Pick it at build time:
#   docker build --build-arg PG_MAJOR=16 -t pgfanout:pg16 .
ARG PG_MAJOR=18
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
