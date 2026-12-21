# Config file

CLI flags can be defaulted from a TOML config. Load order (first match wins):

1. `--config /path/to/pgfanout.toml`
2. `./pgfanout.toml`
3. `~/.config/pgfanout/pgfanout.toml`

CLI flags always override config values. Reading TOML needs Python 3.11+
(`tomllib`); on 3.10 pgfanout uses the `tomli` backport, which is installed
automatically.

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

Section keys are the flag names with dashes written as underscores
(`--num-parts` is `num_parts`). A key that matches no flag is ignored with a warning.
S3 settings are not config keys; they come from environment variables, see
[S3 configuration](s3.md).
