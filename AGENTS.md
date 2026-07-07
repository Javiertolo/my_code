# AGENTS.md

## Cursor Cloud specific instructions

### What this repo is
This is not a buildable application. It currently contains a single SQL script:
`task_update_offers_optimize.sql` — an `UPDATE` against a `maintenance.task`
table (Trino/Presto-flavored SQL using `#$file_modified_time#` placeholders).

There is no package manifest, build system, tests, or service to run.

### Tooling (baked into the VM snapshot by env setup)
- **sqlfluff** for SQL linting, installed to `~/.local/bin` (not on PATH by
  default). Prepend it: `export PATH="$HOME/.local/bin:$PATH"`.
- **PostgreSQL 16** client/server is also available in this VM for ad-hoc SQL
  work (see the `my_projects` repo AGENTS.md for startup details).

### Lint
```
export PATH="$HOME/.local/bin:$PATH"
sqlfluff lint --dialect trino task_update_offers_optimize.sql
```
Style warnings are expected; they are not a setup failure. Note the script uses
Trino-specific `#$...#` template placeholders and is meant to be executed by an
external maintenance job, not a standard SQL engine as-is.
