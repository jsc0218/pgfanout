# pgfanout

<p align="center"><b>Parallel logical dump and restore for PostgreSQL, streaming straight to S3 or local disk.</b></p>

[![CI](https://github.com/jsc0218/pgfanout/actions/workflows/ci.yml/badge.svg)](https://github.com/jsc0218/pgfanout/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/pgfanout.svg?logo=pypi&logoColor=white)](https://pypi.org/project/pgfanout/)
[![Python](https://img.shields.io/pypi/pyversions/pgfanout.svg?logo=python&logoColor=white)](https://pypi.org/project/pgfanout/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-14%20%7C%2015%20%7C%2016%20%7C%2017%20%7C%2018%20%7C%2019-336791.svg?logo=postgresql&logoColor=white)](#-install)
[![S3](https://img.shields.io/badge/S3-compatible-569A31.svg?logo=amazons3&logoColor=white)](#-s3-configuration)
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
- [Architecture at a glance](#-architecture-at-a-glance)
- [Install](#-install)
- [Quick start](#-quick-start)
- [CLI reference](#-cli-reference)
- [S3 configuration](#-s3-configuration)
- [Config file](#-config-file)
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

## 🧩 Architecture at a glance

```
pgfanout-dump                     pgfanout-restore
─────────────                     ────────────────
  1. pg_export_snapshot()           1. discover <schema>/<table>/ dirs
       (psycopg, held open)         2. apply pre_data.sql     (psql -f)
  2. pg_dump DDL                    3. COPY FROM workers:
       pg_dump → stream → Blob           Blob → stream → psql FROM STDIN
  3. TID-range COPY workers:        4. pg_restore post_data.dump
       psql TO STDOUT → stream → Blob    (indexes + constraints)
  4. sequences.sql                  5. setval() sequences
                                    6. global_post_data (event triggers…)
                                    7. ANALYZE; matviews (create/refresh)
```

A Python control plane (snapshot export, catalog discovery, cancellation) drives
`psql` subprocesses that move the table data with binary `COPY`, and the same
pipeline writes to local disk or S3 (for S3 Python relays each chunk to the
multipart upload). See [docs/architecture.md](docs/architecture.md) for the control
and data planes, the storage abstraction and the two data paths.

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
env vars (see [S3 configuration](#-s3-configuration)):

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
else is needed on the host. Pass the connection password and S3 settings as
environment variables and run the command with `sh -c 'exec …'` (the shell expands
`$PGPASSWORD`, and `exec` lets `docker stop` reach pgfanout):

```bash
docker run --rm \
    -e AWS_REGION=us-east-1 -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
    -e PGPASSWORD \
    ghcr.io/jsc0218/pgfanout:edge \
    sh -c 'exec pgfanout-dump --host db.example.com --user backup_user \
        --password "$PGPASSWORD" --database mydb --num-parts 8 \
        --output-dir s3://my-bucket/dumps/mydb'
```

Restore with `pgfanout-restore --input-dir s3://my-bucket/dumps/mydb` into a fresh
database (`--database mydb_restored`). For local files, mount a directory
(`-v "$PWD/dump:/out"`, `--output-dir /out`). Use an image whose PostgreSQL major
version matches your server's; the available tags, building it yourself and memory
sizing are in [docs/docker.md](docs/docker.md).

## 🔧 CLI reference

### Shared options (dump + restore)

| Flag            | Required | Default | Notes                                         |
|-----------------|:--------:|--------:|-----------------------------------------------|
| `--host`        | ✓        |         | Postgres host                                 |
| `--port`        |          | `5432`  |                                               |
| `--user`        | ✓        |         | DB user with SELECT (dump) / CREATE (restore) |
| `--password`    | ✓        |         | Or via `password_env = "PGPASSWORD"` in config |
| `--database`    | ✓        |         |                                               |
| `--config PATH` |          | auto    | TOML file; see [Config file](#-config-file)    |
| `--retries N`   |          | `0`     | Per-part retry budget on transient errors     |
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
  for extensions, enums, event triggers, etc.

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

## 🪣 S3 configuration

All S3 configuration flows through standard AWS environment variables,
resolved inside `src/pgfanout/storage.py::make_s3_client`.  No flags or
config keys are involved — this keeps credentials out of TOML files
and out of `ps` output.

| Env var                          | Purpose                                                         |
|----------------------------------|-----------------------------------------------------------------|
| `AWS_ENDPOINT_URL_S3`            | Override endpoint (Ceph RGW, MinIO, LocalStack). AWS users omit |
| `AWS_S3_ENDPOINT_URL`            | Legacy alias (same behavior)                                    |
| `AWS_ACCESS_KEY_ID`              | Standard boto3 credential chain                                 |
| `AWS_SECRET_ACCESS_KEY`          | Standard boto3 credential chain                                 |
| `AWS_SESSION_TOKEN`              | If using STS / assumed-role credentials                         |
| `AWS_REGION`                     | Defaults to `us-east-1` when unset (most Ceph/MinIO accept it)  |
| `AWS_S3_VERIFY_SSL`              | `false` to disable TLS verify, or a path to a CA bundle         |
| `PGFANOUT_S3_UPLOAD_THREADS`     | Background upload threads per part file, default 2 (below)      |
| `PGFANOUT_S3_READ_THREADS`       | S3 connections per part file on restore, default 2 (below)      |

`PGFANOUT_S3_UPLOAD_THREADS` (dump) and `PGFANOUT_S3_READ_THREADS` (restore) set how
many connections work on each part file, so a worker is not held to one S3 stream (0 or
1 for reads is one plain stream; 0 for uploads is the old serial behaviour; no upper
limit). Memory per part file is 16 MiB x (threads + 1). The best values depend on the
hardware, and more is not always faster; [`bench/README.md`](bench/README.md) has
measured numbers and how to find yours.

A failed upload is aborted on a best-effort basis: if the abort call itself fails (the
endpoint is down, or `s3:AbortMultipartUpload` is not allowed), the uploaded parts stay
and keep accruing storage charges, so add a bucket lifecycle rule that aborts incomplete
multipart uploads.

## 📝 Config file

CLI flags can be defaulted from a TOML config.  Load order (first match wins):

1. `--config /path/to/pgfanout.toml`
2. `./pgfanout.toml`
3. `~/.config/pgfanout/pgfanout.toml`

CLI flags always override config values.

```toml
[connection]
host = "db.example.com"
port = "5432"
user = "backup_user"
password_env = "PGPASSWORD"    # read from env instead of inlining
database = "mydb"

[dump]
num_parts = 8
output_dir = "s3://my-bucket/dumps/mydb"
retries = 2

[logging]
format = "text"
level = "info"

[restore]
input_dir = "s3://my-bucket/dumps/mydb"
index_jobs = 4
unlogged = false
retries = 1
```

## 🧪 Running the tests

```bash
python3 tests/run_local.py      # starts a Postgres container and runs pytest in it
```

or `cd tests && python3 -m pytest -v` against a Postgres you already have
running. The setup details and the test layout are in
[tests/README.md](tests/README.md).

## 📄 License

Apache License 2.0. See [LICENSE](https://github.com/jsc0218/pgfanout/blob/main/LICENSE).
