# Architecture

The [README](../README.md#-architecture-at-a-glance) shows the dump and restore
steps. This page explains how the pieces fit together, then covers the data plane
in more detail.

## Terms used on this page

**GIL (Global Interpreter Lock).** CPython lets only one thread run Python
bytecode at a time, so threads doing Python work (parsing rows, hashing, copying
buffers) take turns instead of running in parallel. Threads that are blocked in
I/O or in C code that releases the lock (sockets, `zlib`, `read()`/`write()`) do
not hold it. A separate process has its own GIL. This is why the table data is
moved by `psql` processes, and why dump speed on S3 is bounded by one Python
process.

**Multipart upload.** S3 objects larger than 5 GiB cannot be written with one
PUT, and a stream of unknown length cannot be PUT at all. A multipart upload
starts an upload, sends the data as numbered parts (each at least 5 MiB, except
the last), then completes the upload with the list of part numbers and ETags. S3
assembles the object only at that step, so a failed upload leaves no object, just
parts to clean up (an abort call removes them). Parts can be sent concurrently.

**Ranged GET.** A GET with a `Range: bytes=a-b` header returns only that slice of
an object. One GET stream tops out around 100 MB/s, but several ranged GETs on
different connections run side by side, and each slice is independent, so they
can be fetched out of order and reassembled in order.

## Control plane and data plane

The split is deliberate: the GIL would otherwise serialise per-chunk COPY parsing
across parallel workers.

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
Python so the multipart upload buffers can chunk them. A
`while True: chunk = read(); write(chunk)` loop pumps the data, with
per-chunk `bytes_callback` updates. This is also the path used by tests that
hand in `io.BytesIO`.

For S3 the writer also overlaps reading and uploading: full parts are sent on
background threads (`PGFANOUT_S3_UPLOAD_THREADS`, see the README), so the
reader can keep draining `psql` while a part is on the wire. At most that many
parts are in flight, which bounds RAM at part size x (threads + 1) per file.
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
`PGFANOUT_S3_READ_THREADS` connections, handed to `psql` in order, because one GET stream
is slower than a Postgres COPY. Every range must match the first one's ETag and the
object size. Local files are read as before. See `bench/README.md` for choosing the value.

## Common to both paths

The subprocess stays registered in the cancel registry, a dedicated thread
drains stderr so warnings cannot deadlock the pipeline, and a non-zero exit
surfaces as `CalledProcessError` with the captured stderr attached.

## Where to read the code

* `src/pgfanout/common.py`: the two helpers above, `_real_fd`, cancellation.
* `src/pgfanout/storage.py`: the `Blob` interface, `LocalBlob`, `S3Blob`, the
  multipart writer (part size, abort on failure) and `localize`.
