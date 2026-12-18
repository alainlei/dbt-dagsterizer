# dbt-dagsterizer

`dbt-dagsterizer` is the home for reusable Dagster automation driven by dbt metadata.

## Goals

- Keep dbt projects and Dagster code locations decoupled (BYO dbt project).
- Generate Dagster assets/jobs/schedules/sensors/resources from dbt `manifest.json` plus a small orchestration intent file.
- Provide a CLI to author and validate orchestration intent with a low learning curve.

## Core concepts

### Manifest-driven

The dbt manifest is the interface between dbt and Dagster. Legacy projects use `dbt_project/target/manifest.json`; projects with `model_destinations` use separate prepared manifests under `target/dagsterizer/<destination>/<sanitized-target>-<hash>/` for each active destination.

Dagster asset identity is derived from destination-specific dbt metadata (empty components are omitted):

- StarRocks retains existing keys: `dbt/<database>/<schema>/<identifier-or-name>`. Model aliases do not change legacy StarRocks identity.
- SQL Server uses `dbt_mssql/<database>/<schema>/<alias-or-name>`, with the physical dbt alias.
- Auto-generated jobs and partition-change propagation specs select the corresponding destination-specific keys.

Dagster model grouping is also derived from manifest-backed metadata:

- For dbt models, the Dagster group name is the first folder under `models/`
- For non-model resources, the group falls back to the dbt resource type (for example `source`, `seed`, `snapshot`)

### Orchestration intent

Orchestration intent is stored in a single, reviewable YAML file:

- `dbt_project/dagsterization.yml`

This file is not a dbt schema YAML and is intentionally kept outside `dbt_project/models/` so dbt will not parse it.

### Database destinations and deployment settings

SQL models default to StarRocks. Set `model_destinations` in `dagsterization.yml` to select `starrocks`, `mssql`, or both per model. Selecting both produces independent native dbt builds and destination-specific assets, checks and retries; it does not copy tables or provide a cross-database transaction.

Profile output names belong in `.env` or deployment environment variables: `DBT_TARGET` for StarRocks and `DBT_MSSQL_TARGET` for SQL Server. The latter is needed only when MSSQL is selected; unused outputs require no credentials or optional adapter. The removed `dbt_targets` YAML field is rejected with migration guidance. See [routing](dagsterization-yml.md#dbt-destinations-optional), [connection setup](env.md#native-sql-server-dbt-builds-optional) and [target-specific SQL](dbt-models.md#sql-for-multiple-destinations).

Built-in database source polling and partition-change detectors remain StarRocks-only. SQL Server sources provide lineage, while destination-specific materialization events can drive downstream automation. Existing dlt replication is a separate StarRocks-to-SQL Server copy path.

### Always-loadable definitions

Code locations often need to import successfully even before the dbt project is “real”.

`dbt_dagsterizer.api.build_definitions()` returns a minimal Dagster `Definitions` when there are no dbt models yet, so skeleton repos remain runnable.

### Schedule offsets

`daily_at` schedules support `offset_days`:

- `1` means “run for yesterday’s partition” and remains the default
- `0` means “run for today’s partition”
- Use this when a daily job should target an earlier or same-day partition window explicitly

## See also

- CLI reference: `cli.md`
- Environment configuration (`.env`): [env.md](env.md)
- Code location template concept: `dagster-dbt-code-location-template.md`
- Execution model and env propagation: `execution-model.md`
- Observability (OpenTelemetry + Elastic APM): [../observability.md](../observability.md)
- dagsterization.yml: `dagsterization-yml.md`
- sources.yml `meta.luban` reference: `sources-yml.md`
- model.sql: `dbt-models.md`
