# dbt-altertable

[![CI](https://github.com/altertable-ai/dbt-altertable/actions/workflows/ci.yml/badge.svg)](https://github.com/altertable-ai/dbt-altertable/actions/workflows/ci.yml)
[![PyPI version](https://img.shields.io/pypi/v/dbt-altertable.svg)](https://pypi.org/project/dbt-altertable/)
[![Python versions](https://img.shields.io/pypi/pyversions/dbt-altertable.svg)](https://pypi.org/project/dbt-altertable/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A [dbt](https://www.getdbt.com/) adapter for [Altertable](https://altertable.ai/), backed by Arrow Flight SQL.

## Requirements

- Python **3.10+**
- dbt-core `>=1.8,<2.0`

## Installation

```bash
pip install dbt-altertable
```

Or with [uv](https://docs.astral.sh/uv/):

```bash
uv add dbt-altertable
```

## Configuration

Add a profile to `~/.dbt/profiles.yml`:

```yaml
my_project:
  target: dev
  outputs:
    dev:
      type: altertable
      username: your_lakehouse_username
      password: your_lakehouse_password
      database: your_database
      schema: your_schema
      host: flight.altertable.ai # optional, this is the default
      port: 443 # optional, this is the default
      tls: true # optional, this is the default
      compute_size: XL # optional, server default if omitted
```

| Field          | Required                       | Default                | Description                                                                             |
| -------------- | ------------------------------ | ---------------------- | --------------------------------------------------------------------------------------- |
| `username`     | with `authenticator: password` | —                      | Lakehouse username, not the one you sign in to Altertable with                          |
| `password`     | with `authenticator: password` | —                      | Lakehouse password                                                                      |
| `database`     | yes                            | —                      | Target catalog name                                                                     |
| `schema`       | yes                            | —                      | Target schema name                                                                      |
| `host`         | no                             | `flight.altertable.ai` | Flight SQL endpoint host                                                                |
| `port`         | no                             | `443`                  | Flight SQL endpoint port                                                                |
| `tls`          | no                             | `true`                 | Use TLS for the Flight SQL connection                                                   |
| `compute_size` | no                             | server default         | Compute size for all queries of the run: `XS`, `S`, `M`, `L`, `XL`, `2XL`, `3XL`, `4XL` |

### Browser sign-in

Instead of a lakehouse username and password, you can sign in with your Altertable account in the browser, like `altertable login` in the [Altertable CLI](https://github.com/altertable-ai/altertable-cli#browser-login-oauth) and `authenticator: externalbrowser` in dbt-snowflake:

```yaml
my_project:
  target: dev
  outputs:
    dev:
      type: altertable
      authenticator: externalbrowser
      organization: acme # optional, preselected on the sign-in page
      environment: production # optional, preselected on the sign-in page
      database: your_database
      schema: your_schema
```

The first dbt command opens your browser to approve access. dbt then creates a lakehouse credential that lasts two hours and renews it when needed. Later dbt commands reuse the sign-in without opening the browser. It is kept:

- on macOS and Windows, in the OS keychain (Keychain, Credential Manager), under `dbt-altertable`;
- elsewhere, in `$XDG_CACHE_HOME/altertable/dbt-altertable.json` (`~/.cache/altertable/` by default), readable only by you.

Delete that entry or file to sign out. If it cannot be used, dbt warns you and signs in again on every command.

| Field               | Required | Default                     | Description                                                                 |
| ------------------- | -------- | --------------------------- | --------------------------------------------------------------------------- |
| `authenticator`     | no       | `password`                  | `password`, or `externalbrowser` for browser sign-in                        |
| `organization`      | no       | —                           | Organization slug to preselect; the run fails if you sign in to another one |
| `environment`       | no       | —                           | Environment slug to preselect; the run fails if you sign in to another one  |
| `control_plane_url` | no       | `https://app.altertable.ai` | Altertable app URL used for sign-in                                         |

Browser sign-in is for interactive use. For CI and scheduled runs, use a lakehouse username and password.

## SQL dialect

dbt models should use **DuckDB-compatible SQL**. Altertable executes queries via DuckDB, so all DuckDB SQL features and functions are available — see the [DuckDB SQL reference](https://duckdb.org/docs/sql/introduction).

## Compatibility with dbt-duckdb

The adapter builds on [dbt-duckdb](https://github.com/duckdb/dbt-duckdb): `duckdb__` macros from your project and packages (dbt_utils, dbt_date, ...) are used automatically.

## Incremental strategies

| Strategy                  | Notes                                                                                                                           |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `append`                  | Inserts new rows.                                                                                                               |
| `delete+insert` (default) | Deletes rows matching `unique_key`, then inserts.                                                                               |
| `merge`                   | `MERGE` on `unique_key` with dbt-duckdb's `merge_*` configs; at most one UPDATE or DELETE action, no `merge_returning_columns`. |
| `microbatch`              | Replaces each `event_time` batch; batches run one at a time.                                                                    |

Incremental runs stage the new rows in a temporary relation that is dropped once the run commits. Like dbt-snowflake, SQL models stage a temporary view when the strategy reads the new rows once, so they stream from the model's sources into the target without an intermediate copy, and a temporary table otherwise:

| Strategy                             | Staged as                                                                 |
| ------------------------------------ | ------------------------------------------------------------------------- |
| `append`, `merge`                    | view                                                                      |
| `delete+insert` without `unique_key` | view                                                                      |
| `delete+insert` with `unique_key`    | table, so the DELETE and the INSERT read the same rows                    |
| `microbatch`                         | view, or table when the model names its own table (e.g. via `{{ this }}`) |
| Python models                        | table                                                                     |

Set `tmp_relation_type` to `table` or `view` to override the choice; `delete+insert` with a `unique_key` and Python models only accept `table`.

## Partitioning and sort order

Table and incremental models accept `partitioned_by` and `sorted_by`, applied when the table is created or fully refreshed:

```sql
{{ config(materialized='table', partitioned_by=['year(event_at)', 'country'], sorted_by=['event_at']) }}
```

## Python models

Python table and incremental models run in the dbt process.

- `dbt.ref()` and `dbt.source()` load the whole relation into memory as a `pyarrow.Table`.
- Return anything `pyarrow.table()` accepts: pyarrow, pandas, polars or a DuckDB relation.
- Run SQL with `session.cursor().execute(sql).table`, which returns a `pyarrow.Table`.

Install packages in dbt's Python environment. Pandas indexes are not written: call `reset_index()` to keep a `groupby` key.

## Unsupported on Altertable

These fail with an explicit error instead of silently producing a different model:

- `indexes` config
- Contract constraints other than `not_null` (`primary_key`, `unique`, `foreign_key`, `check`)
- `grants` config
- `external` and `table_function` materializations
- `partitioned_by` and `sorted_by` on Python models

## Persisting model and column descriptions

When you enable [persist_docs](https://docs.getdbt.com/reference/resource-configs/persist_docs), dbt writes model and column `description` values to the warehouse using DuckDB’s `COMMENT ON TABLE` / `COMMENT ON COLUMN` syntax (one statement per column so Arrow Flight SQL accepts each round-trip).

Enable it in `dbt_project.yml` or on a model:

```yaml
models:
  my_project:
    +persist_docs:
      relation: true
      columns: true
```

After a successful `dbt run`, descriptions show up on `duckdb_tables()` / `duckdb_columns()` (and therefore in `dbt docs generate` / catalog metadata).

## Tags

`altertable_tags` sets key/value tags on tables, views and their columns with Altertable's `ALTER ... SET TAG`, in the transaction that builds the model. It works on table, view, incremental, seed and snapshot relations in DuckLake catalogs. Elsewhere, the model fails with an explicit error.

```yaml
models:
  - name: users
    config:
      altertable_tags:
        domain: core
    columns:
      - name: email
        altertable_tags:
          pii: true
```

`+altertable_tags` can also be set in `dbt_project.yml`. Keys merge across levels: a key set on the model overrides the same key set for its folder or project, and the other keys are kept. Values are stored as strings: `true` becomes `'true'` and numbers are written as YAML parsed them, so `1.10` becomes `'1.1'` unless it's quoted. A `null` value fails. Tag names are case-insensitive, so `PII` and `pii` cannot both be set, and `comment` is reserved for descriptions.

`altertable_persist_column_tags` lists column dbt tags to also set as DuckLake tags with the value `'true'`. Lists set for the project, a folder and a model add up, like dbt's own `tags`. Model tags stay in dbt, a name set in `altertable_tags` keeps its value whatever its case, and models outside DuckLake catalogs are skipped.

```yaml
# dbt_project.yml
models:
  my_project:
    +altertable_persist_column_tags: [pii]
```

```yaml
columns:
  - name: email
    config:
      tags: [pii]  # also sets the DuckLake tag pii = 'true'
```

`--select state:modified` doesn't detect a change to a column's tags or its `altertable_tags`, so rebuild the model to apply it.

Tags are only ever set, never removed: a tag deleted from the configuration stays on incremental models, seeds and snapshots, which dbt doesn't rebuild on every run. Tables and views are rebuilt on every run, so they only carry the tags currently configured. Read tags from the `tags` column of `duckdb_tables()`, `duckdb_views()` and `duckdb_columns()`.

### Lineage

Each table and view carries a `lineage` tag with its direct inputs and all upstream relations as of its dbt build. DuckLake versions the tag with the data.

```json
{"inputs": [{"catalog": "lake", "kind": "relation", "schema": "staging", "table": "stg_orders"}], "producer": "https://github.com/altertable-ai/dbt-altertable", "upstream": [{"catalog": "lake", "inputs": [{"catalog": "lake", "kind": "relation", "schema": "raw", "table": "orders"}], "kind": "relation", "schema": "staging", "table": "stg_orders"}, {"catalog": "lake", "kind": "relation", "schema": "raw", "table": "orders"}]}
```

```sql
select tags['lineage'] from duckdb_tables() where schema_name = 'marts' and table_name = 'orders'; -- duckdb_views() for a view
```

- `inputs` lists the relations this table reads directly. An ephemeral model contributes the relations it reads.
- `"inputs": []` means dbt found no inputs. A missing tag means the lineage is unknown, as after `dbt clone` or `--defer`.
- `upstream` lists every upstream relation once, nearest first, with its own `inputs`. A source omits `inputs` when dbt does not know what feeds it.
- A partial build can change a relation's inputs while downstream tables retain the upstream lineage from their last builds.
- `lineage` is reserved in `altertable_tags`.
- The direct inputs map to input datasets in the [OpenLineage Lineage Dataset Facet](https://openlineage.io/docs/spec/facets/dataset-facets/lineage/). The `upstream` list is specific to the Altertable tag.

## Development

This project is managed with [uv](https://docs.astral.sh/uv/) and [hatchling](https://hatch.pypa.io/).

```bash
git clone https://github.com/altertable-ai/dbt-altertable.git
cd dbt-altertable
uv sync --extra dev
```

Common tasks (see `Makefile`):

```bash
make lint        # ruff format + ruff check --fix
make typecheck   # ty check
make test        # pytest
make build       # uv build (wheel + sdist)
```

### Integration tests

Flight SQL integration tests (for example `persist_docs`) run against **[altertable-mock](https://github.com/altertable-ai/altertable-mock)** in CI: the workflow builds the mock from `main`, starts it with `--user dbt_ci:dbt_ci_secret`, then runs `pytest tests/integration`. The default matrix job runs unit tests only (`pytest --ignore=tests/integration`).

**Locally — Testcontainers** (requires Docker; installs [testcontainers](https://testcontainers.com/) via the `integration` extra):

```bash
ALTERTABLE_USE_TESTCONTAINERS=1 make test
```

`make test` detects that flag, runs `uv sync --extra dev --extra integration`, sets `TESTCONTAINERS_RYUK_DISABLED=true` by default (Ryuk often hangs on Docker Desktop), then runs the full pytest suite.

Or run only integration tests:

```bash
uv sync --extra dev --extra integration
export TESTCONTAINERS_RYUK_DISABLED=${TESTCONTAINERS_RYUK_DISABLED:-true}
ALTERTABLE_USE_TESTCONTAINERS=1 uv run pytest tests/integration -v
```

Optional overrides: `ALTERTABLE_MOCK_IMAGE` (default `ghcr.io/altertable-ai/altertable-mock:latest`), `ALTERTABLE_MOCK_BOOT_USER` (default `dbt_ci:dbt_ci_secret`, passed as `--user` to the mock), `ALTERTABLE_MOCK_WAIT_TIMEOUT` (seconds to wait for `Starting Flight SQL server` in logs, default `180`).

If `dbt run` fails against the published image (for example catalog or `information_schema` errors), build the mock from [source](https://github.com/altertable-ai/altertable-mock) and point tests at it: `docker build -t altertable-mock:local .` then `export ALTERTABLE_MOCK_IMAGE=altertable-mock:local` — CI builds from `main` for the same reason.

**Real Altertable** — set the same `ALTERTABLE_TEST_*` variables to your Flight endpoint, catalog, and schema; do not set `ALTERTABLE_USE_TESTCONTAINERS`.

Optional pre-commit hooks:

```bash
uv run pre-commit install --hook-type pre-commit --hook-type commit-msg
```

## Releases

Releases are managed via [release-please](https://github.com/googleapis/release-please) — every push to `main` updates a rolling release PR. Merging it bumps the version, updates `CHANGELOG.md`, tags the release, and triggers PyPI publishing via trusted publishing.

## Credits

This adapter draws on the design of [dbt-duckdb](https://github.com/duckdb/dbt-duckdb).

## License

MIT — see [LICENSE](LICENSE).
