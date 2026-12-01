# Running pgfanout in Docker

pgfanout needs `psql`, `pg_dump` and `pg_restore` on the machine, and the client
must be at least as new as the server. The `Dockerfile` in the repository root
builds an image with them, so a job (a Kubernetes CronJob, a CI step) does not
have to install anything.

## Build

```bash
docker build -t pgfanout:pg17 .                          # PostgreSQL 17 client (default)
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
    pgfanout:pg17 \
    sh -c 'pgfanout-dump --host db.example.com --user backup_user \
        --password "$PGPASSWORD" --database mydb --num-parts 8 \
        --output-dir s3://my-bucket/dumps/mydb'
```

For a local dump, mount a directory and point `--output-dir` at it
(`-v "$PWD/dump:/out"`, `--output-dir /out`).

## Kubernetes CronJob

A nightly dump to S3. The credentials come from a Secret (or use the cluster's IAM
role for service accounts instead of keys):

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: pgfanout-dump
spec:
  schedule: "0 2 * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      backoffLimit: 1
      template:
        spec:
          restartPolicy: Never
          containers:
            - name: dump
              image: your-registry/pgfanout:pg17   # build and push it yourself
              envFrom:
                - secretRef:
                    name: pgfanout-credentials   # AWS_*, PGPASSWORD
              command:
                - sh
                - -c
                - >-
                  pgfanout-dump --host db.example.com --user backup_user
                  --password "$PGPASSWORD" --database mydb --num-parts 8
                  --output-dir s3://my-bucket/dumps/mydb/$(date +%F)
```

Memory per part file is 16 MiB x (upload threads + 1), so give the container a limit
that covers `--num-parts` times that, plus some headroom.
