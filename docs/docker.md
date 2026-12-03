# Running pgfanout in Docker

pgfanout needs `psql`, `pg_dump` and `pg_restore` on the machine. The `Dockerfile`
in the repository root builds an image with them, so a scheduled job or a CI step
does not have to install anything.

## Build

```bash
docker build -t pgfanout:pg18 .                          # PostgreSQL 18 client (default)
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
(plus the same connection options, and `exec`).

For a local dump, mount a directory and point `--output-dir` at it
(`-v "$PWD/dump:/out"`, `--output-dir /out`).

`exec` makes pgfanout the container's main process, so `docker stop` reaches its
shutdown handlers, which cancel the snapshot connections and abort any multipart
upload in progress.

Memory per part file is 16 MiB x (upload threads + 1), so give the container a limit
that covers `--num-parts` times that, plus some headroom.
