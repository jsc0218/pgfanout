# Running pgfanout in Docker

pgfanout needs `psql`, `pg_dump` and `pg_restore` on the machine, and the client
must be at least as new as the server. The `Dockerfile` in the repository root
builds an image with them, so a scheduled job or a CI step does not
have to install anything.

## Build

```bash
docker build -t pgfanout:pg18 .                          # PostgreSQL 18 client (default)
docker build --build-arg PG_MAJOR=16 -t pgfanout:pg16 .  # another major version
```

Use a client major version equal to, or newer than, your server's. CI builds the
image for PostgreSQL 14 and 19 and checks the tools run.

## Run

Pass the S3 settings as environment variables (see the README's S3 section) and run
the tool as the command:

```bash
docker run --rm \
    -e AWS_REGION=us-east-1 -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
    -e PGPASSWORD \
    pgfanout:pg18 \
    sh -c 'pgfanout-dump --host db.example.com --user backup_user \
        --password "$PGPASSWORD" --database mydb --num-parts 8 \
        --output-dir s3://my-bucket/dumps/mydb'
```

For a local dump, mount a directory and point `--output-dir` at it
(`-v "$PWD/dump:/out"`, `--output-dir /out`).

Memory per part file is 16 MiB x (upload threads + 1), so give the container a limit
that covers `--num-parts` times that, plus some headroom.
