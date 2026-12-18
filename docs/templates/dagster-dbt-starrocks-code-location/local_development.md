# Local development (template and rendered project)

This guide is for developing the source template and verifying the rendered project locally.

If you are developing `dbt-dagsterizer` itself and want the rendered project to depend on your local checkout, see [../../development/local-development.md](../../development/local-development.md).

## Render the template

Use the embedded template renderer:

```bash
dbt-dagsterizer project init \
  --output-dir /tmp \
  --project-name "Orders Analytics" \
  --namespace "metasync" \
  --include-docker \
  --include-sample-dbt-project \
  --author-name "You" \
  --author-email "you@example.com"
```

## Setup and run the rendered project

```bash
cd /tmp/orders_analytics
make setup
```

`make setup` installs Python dependencies and installs the dbt macros required by this code location.

## Start StarRocks (Docker Compose)

```bash
make docker-up
```

This step requires rendering with `--include-docker`.

Wait until the `starrocks-init` container finishes. It registers the BE into FE.

StarRocks ports exposed locally:

- FE HTTP: `8030`
- FE MySQL: `9030`
- BE HTTP: `8040`

## Configure environment

`make setup` creates `.env` if missing. Update it with your StarRocks connection values.

For local StarRocks via Docker Compose, these defaults typically work:

- `STARROCKS_HOST=localhost`
- `STARROCKS_PORT=9030`
- `STARROCKS_USER=root`
- `STARROCKS_PASSWORD=`

Validate connectivity:

```bash
make check-db
```

## Optional native SQL Server destination

The generated profile defaults to StarRocks and includes an inactive [environment-backed SQL Server output](../../concepts/env.md#native-sql-server-dbt-builds-optional) with encryption and certificate validation enabled. Sample SQL remains StarRocks-oriented. To opt in, retain your `dbt-dagsterizer` version pin while adding its `[mssql]` extra, then `uv sync`. Install Microsoft ODBC Driver 18 for SQL Server in the runtime environment.

Set deployment target names in `.env` and fill in the commented native SQL Server credentials:

```dotenv
DBT_TARGET=development
DBT_MSSQL_TARGET=sqlserver_development
```

Declare [`model_destinations`](../../concepts/dagsterization-yml.md#dbt-destinations-optional) in `dagsterization.yml`:

```yaml
model_destinations:
  finance_summary: [mssql]
```

The target setting alone does not activate MSSQL. Unused outputs are not rendered and need no credentials or adapter. Target resolution includes project/root dotenv files, with existing process environment taking precedence; see [environment loading](../../concepts/env.md#how-values-are-loaded).

Supply compatible SQL and same-destination inputs, then run `uv run dbt-dagsterizer meta validate --prepare`. Review/update the managed `generate_schema_name` macro in older generated projects: its layer-schema logic must be limited to StarRocks, leaving SQL Server with dbt's default schema naming. Do not blindly overwrite user-customized macros or models.

For an all-MSSQL project, route every SQL model to `[mssql]` and keep only the needed SQL Server output. Skip the StarRocks Docker, `make check-db`, and ODS demo/observation steps in this guide; they are not SQL Server prerequisites. Raw dbt/Make build commands do not apply `dagsterization.yml` routing. See [installation details](../../getting-started.md#optional-native-sql-server-builds) if using an isolated CLI environment.

## Observability (OpenTelemetry)

The rendered code location initializes OpenTelemetry at process startup. Export is disabled unless you enable it via environment variables.

See [../../observability.md](../../observability.md) for:

- OTEL environment variables and endpoint formatting
- Elastic APM smoke test steps
- dbt run-results span/event controls (`LUBAN_OTEL_DBT_RUN_RESULTS_*`)

## ODS demo data (optional)

If you plan to use the built-in ODS observation loop and automation, create the demo ODS tables before starting Dagster.

Bootstrap:

```bash
make ods-test-bootstrap
```

Append new rows (simulate incremental arrival):

```bash
make ods-test-append
```

Note: in the sample project, `ods_test_*` models exist only to bootstrap demo ODS tables locally. In a real project, the ODS layer is typically external and appears as dbt `source(...)` assets. Because the sample bootstrap models write to the same physical ODS relations that the dbt sources reference, the Dagster lineage graph may not present those demo bootstrap relationships exactly the way a production graph would.

## Run Dagster

```bash
make dev
```

Dagster Webserver should be available at `http://localhost:3000`.

## Partitioning notes

The template currently ships with daily partition support only.
