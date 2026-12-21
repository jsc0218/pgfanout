# Architecture

This page shows the dump and restore steps, explains how the pieces fit together,
then covers the data plane in more detail.

## Dump and restore steps

```
pgfanout-dump                          pgfanout-restore (database level)
─────────────                          ────────────────
  1. pg_export_snapshot()                0.  global_pre_data.dump
       (psycopg, held open)                  (extensions, types, enums),
  2. pg_dump DDL                             then create schemas
       pg_dump → stream → Blob           1.  per table: drop, create from
       (global_pre_data.dump,                pre_data.sql, then COPY FROM workers:
        pre_data.sql, post_data.dump,        Blob → stream → psql FROM STDIN
        global_post_data.dump)           2a. pg_restore post_data.dump:
  3. TID-range COPY workers:                 PKs, indexes, unique constraints
       psql TO STDOUT → stream → Blob    2b. foreign keys (after all PKs)
  4. sequences.sql                       2c. setval() sequences
                                         2d. global_post_data.dump
                                             (event triggers, standalone rules)
                                         3.  ANALYZE
                                         4.  materialized views
                                             (create, refresh, index, analyze)
```

Single-table mode runs only the per-table steps (no global files, one table).

## Control plane and data plane

The split is deliberate. CPython's GIL (global interpreter lock) lets only one
thread run Python code at a time, so Python threads parsing COPY chunks would take
turns instead of running in parallel. Separate `psql` processes have no shared
lock, so the table data goes through them and Python only coordinates.

```
              CONTROL PLANE  (Python, psycopg)
   ┌─────────────────────────────────────────────────┐
   │ hold the snapshot · catalog queries · plan ctid │
   │ ranges · spawn the psql workers · cancel        │
   └───────┬─────────────────────────────────┬───────┘
           ┆ snapshot,                       ┆ spawn,
           ┆ catalog                         ┆ cancel
           ▼                                 ▼
   ┌──────────────┐  binary COPY  ┌──────────────┐        ┌──────────────┐
   │  PostgreSQL  │ ════════════> │   psql × N   │ ═════> │  local / S3  │
   └──────────────┘               └──────────────┘        └──────────────┘
                              DATA PLANE

   ┄┄┄>  control: commands and metadata, a few bytes
   ═══>  data: the table's bytes (dump direction; a restore runs it backwards)
```

| Plane   | Carrier            | What runs there                                                    |
|---------|--------------------|--------------------------------------------------------------------|
| Control | `psycopg` in Python | snapshot export/hold, catalog queries (schemas, tables, matviews), `pg_relation_size` for page-range planning, `cancel_safe()` on SIGINT |
| Data    | `psql` subprocess   | COPY TO STDOUT / COPY FROM STDIN for every data part; `pg_dump` / `pg_restore` for DDL and index rebuilds |

## Storage abstraction

Storage is abstracted behind a single `Blob` interface (`src/pgfanout/storage.py`)
with two backends:

| Backend     | URI form                   | Notes                                    |
|-------------|----------------------------|------------------------------------------|
| `LocalBlob` | `/absolute/path` or `./rel` | Plain files, parent dirs created on open |
| `S3Blob`    | `s3://bucket/key`          | Streaming multipart upload / range read  |

The restore side uses `storage.localize(blob)` for tools that demand a real on-disk
path (`psql -f`, `pg_restore`): local blobs are zero-copy, S3 blobs are streamed to a
`tempfile.NamedTemporaryFile` that is cleaned up even on exceptions.

## The data path

For local files, Python never touches the payload bytes in the COPY path.
For S3 it relays them chunk by chunk, because the multipart upload needs the
bytes in Python.

`pgfanout.common.stream_subprocess_to_sink` (dump) and
`pgfanout.common.stream_source_to_subprocess` (restore) connect the `psql`
subprocess to the `Blob` via one of two paths, picked automatically per
call based on the destination type.

```
 Path 1: a local file (no Python in the data path)

   dump:     psql ══════ stdout is the file's fd ══════> file
   restore:  file ══════ it is psql's stdin ═══════════> psql
   Python ┄┄┄ polls the file size once a second (progress only) ┄┄┄> file

 Path 2: S3, dump (Python relays each chunk)

   psql ══pipe══> Python relay ══> part buffer ══> upload threads ══> S3
                  read a chunk,    16 MiB parts     N parts in flight
                  write a chunk                     (PGFANOUT_S3_UPLOAD_THREADS)

 Path 2: S3, restore (Python relays each chunk)

   S3 ══> ranged GETs ══> in-order reader ══> Python relay ══> pipe ══> psql
          N in flight     hands bytes out     read a chunk,
                          in order            write a chunk
   N = PGFANOUT_S3_READ_THREADS (0 or 1: one plain stream, no parallel reads)
```

## Path 1: OS-direct fast path

Used when the `Blob` exposes a real OS file descriptor, which is every
`LocalBlob`. The helpers hand the fd straight to `subprocess.Popen` as
`stdout=` (dump) or `stdin=` (restore). `Popen` calls `dup2(fd, 1/0)` in the
child, so the subprocess writes to (or reads from) the file through its own
libc `write()` / `read()` calls. There is no Python in the data path of the
pgfanout process, and no GIL traffic from the streaming step, so N parallel
workers do not contend on the GIL.

A small daemon thread polls `os.fstat(fd).st_size` once a second to feed live
progress into the shared `bytes_written` dict that `progress_monitor`
consumes.

## Path 2: Python read/write fallback

Used when the `Blob` is a Python class (`_S3MultipartWriter`,
`_S3StreamReader`, `_S3ParallelReader`). The bytes have to pass through
Python so they can be cut into parts for the S3 multipart upload (the object is
sent as numbered parts of at least 5 MiB, possibly concurrently, and only becomes
visible when the upload is completed with the list of parts). A
`while True: chunk = read(); write(chunk)` loop pumps the data, with
per-chunk `bytes_callback` updates. This is also the path used by tests that
hand in `io.BytesIO`.

For S3 the writer also overlaps reading and uploading: full parts are sent on
background threads (`PGFANOUT_S3_UPLOAD_THREADS`, see [S3 configuration](s3.md)), so the
reader can keep draining `psql` while a part is on the wire. At most that many
parts are in flight, which bounds RAM per file.
A failed upload is raised on a later write or at close, and the multipart
upload is aborted once the parts still in flight have finished.

Each part also carries a CRC32 that pgfanout computes with `zlib` and sends as
a header (the upload is created with `ChecksumAlgorithm=CRC32`, and each part's
checksum is repeated in `CompleteMultipartUpload`), so a store that verifies it checks every part.
boto3's default instead streams each part through a Python wrapper with a
trailing checksum, which costs far more CPU under the GIL.

Over TLS requests are also sent as `UNSIGNED-PAYLOAD` (`payload_signing_enabled`
off for HTTPS endpoints, a client-wide setting): with our own checksum header
botocore would otherwise SHA-256 every part for the request signature, which was
about a third of the client CPU of an upload.

On restore each S3 part is read by `_S3ParallelReader`: ranged GETs of 16 MiB over
`PGFANOUT_S3_READ_THREADS` connections, handed to `psql` in order. A ranged GET
(`Range: bytes=a-b`) returns just that slice of the object, so slices can be
fetched side by side and reassembled in order; one GET stream (about 100 MB/s) is
slower than a Postgres COPY. Every range must match the first one's ETag and the
object size. Local files are read as before. See `bench/README.md` for choosing the value.

## Common to both paths

The subprocess stays registered in the cancel registry, a dedicated thread
drains stderr so warnings cannot deadlock the pipeline, and a non-zero exit
surfaces as `CalledProcessError` with the captured stderr attached.

## Where to read the code

* `src/pgfanout/common.py`: the two helpers above, `_real_fd`, cancellation.
* `src/pgfanout/storage.py`: the `Blob` interface, `LocalBlob`, `S3Blob`, the
  multipart writer (part size, abort on failure) and `localize`.
