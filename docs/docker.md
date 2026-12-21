# Running pgfanout in Docker

pgfanout needs `psql`, `pg_dump` and `pg_restore` on the machine. The `Dockerfile`
in the repository root builds an image with them, so a scheduled job or a CI step
does not have to install anything.

## Pull

Each release publishes an image per PostgreSQL client major version to GitHub
Container Registry:

```bash
docker pull ghcr.io/jsc0218/pgfanout:pg16            # latest release, PostgreSQL 16 client
docker pull ghcr.io/jsc0218/pgfanout:0.0.2-pg16      # one release (version without the v)
```

`:latest` (and the plain version, such as `:0.0.2`) is the PostgreSQL 18 image.
Every change to the code or the `Dockerfile` on `main` also updates `:edge` (PostgreSQL
18) and `:edge-pg<N>`, which move with `main` and are not tied to a release. The
examples below use `pgfanout:pg18`; substitute the registry name if you pull instead
of building.

## Build

```bash
docker build -t pgfanout:pg18 .                          # default: PostgreSQL 18
docker build --build-arg PG_MAJOR=16 -t pgfanout:pg16 .  # another major version
```

Use a client major version equal to your server's. A newer client can dump an
older server, but its output may use settings an older server rejects (for example
`transaction_timeout`, new in 17), so restoring to an older server can fail. Build
one image per major version you run.

## Run

Pass the S3 settings as environment variables (see the README's S3 section) and run
the tool as the command:

```bash
docker run --rm \
    -e AWS_REGION=us-east-1 -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
    -e PGPASSWORD \
    pgfanout:pg18 \
    sh -c 'exec pgfanout-dump --host db.example.com --user backup_user \
        --password "$PGPASSWORD" --database mydb --num-parts 8 \
        --output-dir s3://my-bucket/dumps/mydb'
```

Restore the same way with `pgfanout-restore --input-dir s3://my-bucket/dumps/mydb`
and the same connection options, but give `--database` a fresh, empty database
(for example `mydb_restored`): a restore drops any existing table with the same name
as one in the dump, so pointing it at the source database would destroy its data.

For a local dump, mount a directory and point `--output-dir` at it
(`-v "$PWD/dump:/out"`, `--output-dir /out`).

`exec` makes pgfanout the container's main process, so `docker stop` reaches its
shutdown handlers, which cancel the snapshot connections and try to abort any
multipart upload in progress. That is best effort: if the stop timeout
(`docker stop -t`, 10 s by default) expires first or the abort fails, the parts stay
in the bucket, so also add a lifecycle rule that aborts incomplete multipart uploads
(see the README's S3 section).

Give the container a memory limit that covers `--num-parts` times the per-part-file
memory (see the [README's S3 section](../README.md#-s3-configuration)), plus some
headroom.
