# pgfanout

<p align="center"><b>Parallel logical dump and restore for PostgreSQL, streaming straight to S3 or local disk.</b></p>

[![CI](https://github.com/jsc0218/pgfanout/actions/workflows/ci.yml/badge.svg)](https://github.com/jsc0218/pgfanout/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/pgfanout.svg?logo=pypi&logoColor=white)](https://pypi.org/project/pgfanout/)
[![Python](https://img.shields.io/pypi/pyversions/pgfanout.svg?logo=python&logoColor=white)](https://pypi.org/project/pgfanout/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-14%20%7C%2015%20%7C%2016%20%7C%2017%20%7C%2018%20%7C%2019-336791.svg?logo=postgresql&logoColor=white)](#-install)
[![S3](https://img.shields.io/badge/S3-compatible-569A31.svg?logo=amazons3&logoColor=white)](https://github.com/jsc0218/pgfanout/blob/main/docs/s3.md)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](https://github.com/jsc0218/pgfanout/blob/main/LICENSE)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![Stars](https://img.shields.io/github/stars/jsc0218/pgfanout?logo=github)](https://github.com/jsc0218/pgfanout/stargazers)
[![Last commit](https://img.shields.io/github/last-commit/jsc0218/pgfanout?logo=git&logoColor=white)](https://github.com/jsc0218/pgfanout/commits/main)
[![Issues](https://img.shields.io/github/issues/jsc0218/pgfanout?logo=github)](https://github.com/jsc0218/pgfanout/issues)

`pgfanout-dump` and `pgfanout-restore` replace `pg_dump` / `pg_restore`
for logical backups of a PostgreSQL database.

## ✨ Highlights

* ⚡ **Parallel inside a single table.** One table is split across page-range
  workers (`ctid` scans), all under one consistent snapshot.
* ☁️ **Straight to S3 or local disk.** Table data is streamed, never staged:
  no local copy of the dump and no server-side file privileges.
* 🐍 **Python on the control plane.** Snapshot export, catalog discovery,
  cancellation and retries are Python; `psql` moves the table data (for local
  files without Python in the path).
* 🔌 **Any PostgreSQL 14+ you can reach over libpq.** Nothing vendor-specific.

## 📚 Contents

- [When to reach for this](#-when-to-reach-for-this)
- [Install](#-install)
- [Quick start](#-quick-start)
  - [Docker](#docker)
- [CLI reference](#-cli-reference)
- [More documentation](#-more-documentation)
- [Running the tests](#-running-the-tests)

## 🎯 When to reach for this

Use this tool when the builtin `pg_dump -Fd -j N` / `pg_restore -j N` is
too slow or does not fit your operational constraints:

* **Very large tables**, where `pg_dump -Fd -j N` still dumps each
  relation with a single worker. pgfanout splits one table across
  physical page ranges (`ctid`-range scans) within one consistent
  snapshot, so its workers run in parallel.
* **Stateless compute**, where you cannot afford to materialize the
  dump on local disk before uploading.  This tool can stream every
  byte directly to S3.

## 🧩 How it works

A Python control plane (snapshot export, catalog discovery, cancellation) drives
`psql` subprocesses that move the table data with binary `COPY`; the same pipeline
writes to local disk or S3. The dump and restore steps, the data path and the storage
abstraction are in [docs/architecture.md](https://github.com/jsc0218/pgfanout/blob/main/docs/architecture.md).

## 📦 Install

```bash
pip install pgfanout
```

This installs two commands, `pgfanout-dump` and `pgfanout-restore`.

Requirements:

* Python 3.10 or newer.
* A PostgreSQL 14+ server (the dump uses TID range scans, added in 14).
* The PostgreSQL client tools (`psql`, `pg_dump`, `pg_restore`) on your
  `PATH`, with the same major version as the server, because `pg_dump`
  refuses to talk to a newer server.

Or use the [Docker image](#docker), which has the client tools included.

## 🚀 Quick start

### Local disk

```bash
# Dump a whole database in 8 parallel parts
pgfanout-dump \
    --host db.example.com --port 5432 \
    --user backup_user --password "$PGPASSWORD" \
    --database mydb --num-parts 8 \
    --output-dir /data/dumps/mydb

# Restore it into a fresh database with 4 index-build jobs
pgfanout-restore \
    --host db.example.com --port 5432 \
    --user restore_user --password "$PGPASSWORD" \
    --database mydb_restored --index-jobs 4 \
    --input-dir /data/dumps/mydb
```

### S3-compatible object storage

Point `--output-dir` / `--input-dir` at an `s3://` URI and set the AWS
env vars (see [S3 configuration](https://github.com/jsc0218/pgfanout/blob/main/docs/s3.md)):

```bash
export AWS_ENDPOINT_URL_S3=https://ceph-rgw.example.com:7483
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_S3_VERIFY_SSL=false      # only if the endpoint has a self-signed cert

pgfanout-dump \
    --host db.example.com \
    --user backup_user --password "$PGPASSWORD" \
    --database mydb --num-parts 8 \
    --output-dir s3://my-bucket/dumps/mydb

pgfanout-restore \
    --host db.example.com \
    --user restore_user --password "$PGPASSWORD" \
    --database mydb_restored --index-jobs 4 \
    --input-dir s3://my-bucket/dumps/mydb
```

### Docker

The image has `psql`, `pg_dump`, `pg_restore` and both commands installed, so nothing
else is needed on the host:

```bash
docker run --rm \
    -e AWS_REGION=us-east-1 -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
    -e PGPASSWORD \
    ghcr.io/jsc0218/pgfanout:edge \
    sh -c 'exec pgfanout-dump --host db.example.com --user backup_user \
        --password "$PGPASSWORD" --database mydb --num-parts 8 \
        --output-dir s3://my-bucket/dumps/mydb'
```

Restore into a fresh database (`--database mydb_restored`). Use an image whose
PostgreSQL major version matches your server's. Tags, local-file mounts, building the
image and memory sizing are in [docs/docker.md](https://github.com/jsc0218/pgfanout/blob/main/docs/docker.md).

## 🔧 CLI reference

### Shared options (dump + restore)

| Flag            | Required | Default | Notes                                         |
|-----------------|:--------:|--------:|-----------------------------------------------|
| `--host`        | ✓        |         | Postgres host                                 |
| `--port`        |          | `5432`  |                                               |
| `--user`        | ✓        |         | DB user with SELECT (dump) / CREATE (restore) |
| `--password`    | ✓        |         | Or via `password_env = "PGPASSWORD"` in config |
| `--database`    | ✓        |         |                                               |
| `--config PATH` |          | auto    | TOML file; see [Config file](https://github.com/jsc0218/pgfanout/blob/main/docs/config.md)    |
| `--retries N`   |          | `0`     | Retry budget per failed part                 |
| `--log-format`  |          | `text`  | `text` or `json`                              |
| `--log-level`   |          | `info`  | `debug`, `info`, `warning` or `error`         |

### `pgfanout-dump`

| Flag              | Default | Notes                                                               |
|-------------------|--------:|---------------------------------------------------------------------|
| `--table T`       |         | Omit for **database-level** mode (all user schemas + tables)        |
| `--schema S`      | `public`| Only with `--table`                                                 |
| `--num-parts N`   | `4`     | TID-range partitions per table; cap at number of pages              |
| `--output-dir D`  | `/tmp`  | Local path **or** `s3://bucket/prefix`                              |

Output layout:

* Single-table mode: files land directly under `--output-dir`
  (`pre_data.sql`, `post_data.dump`, `sequences.sql`, `part*.bin`).
* Database-level mode: `<output-dir>/<schema>/<table>/` per table,
  plus top-level `global_pre_data.dump` and `global_post_data.dump`
  for extensions, types, enums, domains, standalone functions (pre-data)
  and event triggers, rules (post-data).

### `pgfanout-restore`

| Flag              | Default | Notes                                                                        |
|-------------------|--------:|------------------------------------------------------------------------------|
| `--table T`       |         | Omit for database-level restore (auto-detects `<schema>/<table>/` layout)    |
| `--schema S`      | `public`| Only with `--table`                                                          |
| `--index-jobs N`  | `1`     | Parallel `pg_restore -j N` for index / constraint build                      |
| `--unlogged`      | off     | `ALTER TABLE … SET UNLOGGED` during load, `SET LOGGED` after. The load itself skips WAL, but `SET LOGGED` rewrites the table and writes it to WAL, so total time can be longer. A server crash mid-load truncates the table and the restore must start over |
| `--input-dir D`   |         | **Required.** Local path **or** `s3://bucket/prefix`                         |

The restore is idempotent within a database: each invocation drops and
recreates its tables before loading. In database-level mode the drop uses
`CASCADE`, so objects that depend on those tables are dropped too.

## 📚 More documentation

* [S3 configuration](https://github.com/jsc0218/pgfanout/blob/main/docs/s3.md): endpoint, credentials, TLS, upload and read
  threads, and cleaning up failed multipart uploads. Credentials come from the standard
  `AWS_*` environment variables, never from flags or the config file.
* [Config file](https://github.com/jsc0218/pgfanout/blob/main/docs/config.md): default any flag from a `pgfanout.toml`.
* [Architecture](https://github.com/jsc0218/pgfanout/blob/main/docs/architecture.md): control and data planes, storage, the
  restore phases.
* [Docker](https://github.com/jsc0218/pgfanout/blob/main/docs/docker.md), [benchmarks](https://github.com/jsc0218/pgfanout/blob/main/bench/README.md).

## 🧪 Running the tests

```bash
python3 tests/run_local.py      # starts a Postgres container and runs pytest in it
```

or `cd tests && python3 -m pytest -v` against a Postgres you already have
running. The setup details and the test layout are in
[tests/README.md](https://github.com/jsc0218/pgfanout/blob/main/tests/README.md).

## 📄 License

Apache License 2.0. See [LICENSE](https://github.com/jsc0218/pgfanout/blob/main/LICENSE).
