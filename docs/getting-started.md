# Getting started

`dbt-dagsterizer` helps you generate and validate Dagster orchestration for a dbt project using dbt metadata (`manifest.json`) plus a small, reviewable orchestration file (`dagsterization.yml`).

## Install

There are two common ways to install and use `dbt-dagsterizer`.

### Install as a CLI tool (recommended)

This makes `dbt-dagsterizer` available as a system tool (isolated from project environments):

```bash
uv tool install dbt-dagsterizer
```

To upgrade later:

```bash
uv tool upgrade dbt-dagsterizer
```

Use this for bootstrapping a repo from the embedded template (`project init`), managing `dagsterization.yml` (`meta ...`), and syncing managed macros (`macros sync`).

### Install as a Python dependency (required for Dagster runtime)

If your Dagster code location imports `dbt_dagsterizer` (for example `from dbt_dagsterizer.api import build_definitions`), then `dbt-dagsterizer` must be installed in that project’s environment (for example via the project’s `pyproject.toml` dependencies). Installing the CLI tool alone is not sufficient for runtime imports.

### Optional native SQL Server builds

StarRocks remains the default. To execute dbt SQL models directly on SQL Server, opt in to the adapter extra in your **code-location runtime**:

```bash
uv add "dbt-dagsterizer[mssql]"
```

For an already pinned generated project, retain its version pin and add `[mssql]` to the existing `dbt-dagsterizer` dependency, then run `uv sync`. Do not change the default dependencies or install the adapter's latest version separately. The extra uses `dbt-sqlserver>=1.11.3,<1.12`, compatible with the `dbt-core<1.12` requirement of `dagster-dbt 0.29.11`; adapter 1.12 is not compatible with that requirement.

If using the isolated CLI to prepare SQL Server manifests, install the extra there too (this does not install it in the code-location environment):

```bash
uv tool install "dbt-dagsterizer[mssql]"
```

Alternatively, run `uv run dbt-dagsterizer ...` from the code-location project so CLI preparation uses that project's installed adapter.

Install **Microsoft ODBC Driver 18 for SQL Server** in each manifest-preparation/runtime environment, including containers; Python package installation alone does not provide it. Generated profiles include an optional [`type: sqlserver` output](concepts/env.md#native-sql-server-dbt-builds-optional) with environment-backed credentials, `encrypt: true` and `trust_cert: false`. Select deployment targets in `.env` or the process environment:

```dotenv
DBT_TARGET=development
DBT_MSSQL_TARGET=sqlserver_development
```

Then opt models in through [`model_destinations`](concepts/dagsterization-yml.md#dbt-destinations-optional) in `dagsterization.yml`:

```yaml
model_destinations:
  finance_summary: [mssql]
  shared_dimension: [starrocks, mssql]
```

The equivalent [routing CLI](concepts/cli.md#meta-destination) is:

```bash
dbt-dagsterizer meta destination --model shared_dimension \
  --destination starrocks --destination mssql
dbt-dagsterizer meta validate --prepare
```

For older configuration, move output names from `dbt_targets` to `DBT_TARGET` and `DBT_MSSQL_TARGET`, then remove the YAML field; it is no longer accepted. There is no `meta dbt-target` command. Restart the code location after changing its environment, and prepare matching destination artifacts before using `--no-prepare`. Existing profiles are not rewritten; add the [SQL Server output](concepts/env.md#native-sql-server-dbt-builds-optional) and review [target-specific SQL](concepts/dbt-models.md#sql-for-multiple-destinations) as needed.

Generated projects remain StarRocks-only until you opt in: the SQL Server output and target setting alone do not activate routing or install the optional adapter. Unused destination outputs are not rendered, so StarRocks-only projects need no MSSQL credentials or adapter. Target resolution includes project/root dotenv files with existing process environment taking precedence; see [environment loading](concepts/env.md#how-values-are-loaded). MSSQL-only models build natively without a StarRocks intermediate; selecting both creates independent assets/builds, not a copy or atomic transaction. You supply compatible SQL and inputs. Existing dlt replication remains a separate feature and does not require this dbt adapter extra.

### Developing this repository

If you are developing in this repository:

```bash
uv sync --dev
```

For the local development workflow with a rendered validation project wired to your working tree, see `docs/development/local-development.md`.

If you are consuming the package from another repo, add it as a dependency in that repo and upgrade it like any other dependency (pinning is recommended for reproducible deployments).

## Quick start (CLI)

Show help:

```bash
dbt-dagsterizer --help
```

Show version:

```bash
dbt-dagsterizer --version
```

List embedded project templates:

```bash
dbt-dagsterizer project list-templates
```

Initialize orchestration intent and refresh the dbt manifest:

```bash
dbt-dagsterizer meta init --parse
dbt-dagsterizer meta validate --prepare
```

Render a new code-location project (only `--project-name`/`--name` is required; app/package names are derived automatically):

```bash
dbt-dagsterizer project init \
  --output-dir . \
  --project-name "Orders Analytics" \
  --namespace "metasync" \
  --schedule-timezone "Asia/Macau" \
  --author-name "You" \
  --author-email "you@example.com"
```

By default, rendered projects pin `dbt-dagsterizer` to the installed CLI version (when available) so the generated code location matches the generator. Override with `--dbt-dagsterizer-version` or leave it unpinned with `--no-pin-dbt-dagsterizer` (mutually exclusive).

To include sample dbt models in the rendered project:

```bash
dbt-dagsterizer project init --output-dir . --project-name "Orders Analytics" --namespace "metasync" --include-sample-dbt-project
```

Schedule timezone tips:

- New projects default to `UTC`.
- To pick a different timezone during scaffolding, use `--schedule-timezone`, for example:

```bash
dbt-dagsterizer project init \
  --output-dir . \
  --project-name "Orders Analytics" \
  --schedule-timezone "Asia/Macau"
```

- To change the timezone later in an existing project:

```bash
dbt-dagsterizer meta timezone --dbt-project-dir ./dbt_project --timezone "Asia/Macau" --no-prepare
```

## Quick start (Python)

Build Dagster `Definitions` from a dbt project directory:

```python
from dbt_dagsterizer.api import build_definitions

defs = build_definitions(dbt_project_dir="./dbt_project")
```

If the project has no dbt models yet (no `models/**/*.sql`), `build_definitions()` still returns a minimal, always-loadable `Definitions` so the code location can import successfully.

## Partitioning prerequisite

If you configure any model/job as `daily`, `hourly`, or `monthly` partitioned (for example via `dbt_project/dagsterization.yml`), set the matching start date:

- `DAGSTER_DAILY_PARTITIONS_START_DATE` (format `YYYY-MM-DD`)
- `DAGSTER_HOURLY_PARTITIONS_START_DATE` (format `YYYY-MM-DD-HH:MM`, optionally with a timezone offset such as `+08:00`)
- `DAGSTER_MONTHLY_PARTITIONS_START_DATE` (format `YYYY-MM-DD`)

## Next reads

- Concepts overview: `concepts/overview.md`
- CLI reference: `concepts/cli.md`
- Local package development: `development/local-development.md`
- Code location template docs: `templates/dagster-dbt-starrocks-code-location/README.md`
