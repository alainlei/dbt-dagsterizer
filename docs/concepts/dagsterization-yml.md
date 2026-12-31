# dagsterization.yml Reference

The `dagsterization.yml` file is the **single source of truth** for Dagster orchestration intent in a dbt-dagsterizer project. It lives in your dbt project root (alongside `dbt_project.yml`) and declares how dbt models should be orchestrated in Dagster.

## Location

```
dbt_project/
├── dbt_project.yml
├── dagsterization.yml    ← Orchestration configuration
├── models/
└── target/
    └── manifest.json     ← dbt metadata (auto-generated)
```

**Important**: This file is NOT a dbt schema YAML and is intentionally kept outside `dbt_project/models/` so dbt will not parse it. It is also not deployment configuration: profile output names and credentials belong in [environment configuration](env.md), not YAML target mappings. The manifest path above is the legacy default; destination routing uses separate manifests under `target/dagsterizer/<destination>/<sanitized-target>-<hash>/`.

## Purpose

The file bridges dbt metadata (from `manifest.json`) with Dagster orchestration by declaring:

- **dbt destinations** per SQL model (StarRocks, SQL Server, or independent builds on both)
- **Partitioning strategy** for each model (daily, hourly, or unpartitioned)
- **Job definitions** (per-model asset jobs or grouped jobs)
- **Schedules** (when jobs should run)
- **Partition change sensors** (detectors and propagators for handling late arrivals)
- **Replication** (optional StarRocks-to-SQL Server data replication via dlt)
- **SSRS reports** (optional triggering of SQL Server Reporting Services subscriptions after models materialize)

## Top-Level Structure

```yaml
version: 1                          # Config schema version
timezone: UTC                       # Global schedule execution timezone
model_destinations: {}              # Optional: SQL model -> nonempty destination list
partitions:
  daily: []
  daily_config:
    include_current_day_partition: true
  hourly: []
  hourly_config:
    include_current_hour_partition: true
  monthly: []
  monthly_config:
    include_current_month_partition: true
jobs:                               # Grouped job definitions
  job_name:
    models: []
    include_upstream: false
    partitions: daily
asset_jobs:                         # Per-model asset job enablement
  - model_name
schedules:                          # Schedule definitions
  schedule_name:
    type: daily_at
    job_name: ...
    hour: ...
    minute: ...
    lookback_days: ...
    offset_days: ...
    enabled: true
partition_change:                   # Partition change detection
  detectors: []
  propagators: []
replication:                        # Optional: StarRocks -> SQL Server replication
  enabled: false
  entries: []
ssrs_reports: []                    # Optional: SSRS subscription triggers
python_jobs: []                     # Optional: Python callables run after a model materializes
```

---

## dbt Destinations (optional)

By default, dbt SQL models build only on StarRocks. Opt in per model to native SQL Server builds, or to independent builds on both databases:

Choose deployment-specific profile outputs in `.env` (or inject the same variables into the process environment):

```dotenv
DBT_TARGET=development
DBT_MSSQL_TARGET=sqlserver_development
```

Keep model routing in `dagsterization.yml`:

```yaml
model_destinations:
  finance_summary: [mssql]
  shared_dimension: [starrocks, mssql]
  orders: [starrocks]
```

| Model configuration | dbt execution | Dagster assets |
| --- | --- | --- |
| Omitted or `[starrocks]` | StarRocks only (existing behavior) | Existing StarRocks asset/key |
| `[mssql]` | Direct SQL Server build; no intermediate StarRocks build | One `dbt_mssql` asset |
| `[starrocks, mssql]` | Two independent dbt builds, one per target | Separate StarRocks and MSSQL assets |

**Fields and target selection**:

- `DBT_TARGET` and `DBT_MSSQL_TARGET` select **output-name strings** in the dbt project's `profiles.yml`. These are deployment settings, not connection definitions or YAML fields. `mssql` requires an output with `type: sqlserver`; `starrocks` requires `type: starrocks`.
- `model_destinations` maps a dbt SQL model name to a nonempty list containing `starrocks`, `mssql`, or both, without duplicates. Unknown/ambiguous models and models disabled for their requested target are rejected. Model/directory name collisions that broaden dbt's fully qualified selectors are also rejected; rename the conflicting model or directory so builds and failed-only retries cannot select unintended models. Every unlisted model defaults to `[starrocks]`.
- The StarRocks target is chosen from `DBT_TARGET`, then `LUBAN_DEFAULT_DBT_TARGET`, then `development`. `DBT_MSSQL_TARGET` is required only when a model selects MSSQL; `DBT_TARGET` is not a substitute. Resolution includes project/root dotenv files, with existing process environment taking precedence; see [environment loading](env.md#how-values-are-loaded).
- Only active destinations are rendered, prepared and executed. An unused SQL Server output needs no credentials or adapter. An all-MSSQL project needs **no StarRocks profile output or connection**: set `DBT_MSSQL_TARGET` and explicitly route every applicable SQL model to `[mssql]`. Leaving a model unlisted still selects StarRocks.
- Credentials, database, schema and TLS settings stay in `profiles.yml`; aliases, materializations and incremental strategies remain normal dbt configuration. See [SQL Server profile setup](env.md#native-sql-server-dbt-builds-optional) and [optional adapter installation](../getting-started.md#optional-native-sql-server-builds).

**Migration:** `dbt_targets` is no longer accepted in `dagsterization.yml`; validation fails with migration guidance rather than silently ignoring it. Move its StarRocks output name to `DBT_TARGET` and its MSSQL output name to `DBT_MSSQL_TARGET` in `.env` or deployment environment variables, then remove the YAML field. Keep `model_destinations` in YAML.

### Execution, lineage and failure semantics

A dbt invocation uses one target. A model routed to both destinations has separate assets, checks, materializations and retry state; success on one does not imply success on the other. There is **no cross-database atomic success**, SQL translation, data copying or automatic input replication. Failed-only reexecution should select the failed destination variant, rather than rebuilding the successful one.

You own SQL dialect compatibility, compatible materializations/incremental strategies, and the availability of inputs on each database. A `ref()` dependency must have a variant on the same destination, including materialized ancestors behind ephemeral models. Routing never silently adds upstream destinations or builds every ancestor. Use `source()` for user-managed input tables. Ephemeral models remain inline, without separate assets. Seeds, snapshots and dbt Python models are **not newly routed to MSSQL**; unsupported MSSQL dependencies on them are rejected.

Existing logical model jobs and schedules keep their names and select the model's configured variants. `include_upstream` is still explicit and follows same-destination lineage. CLI-mode jobs also restrict each target's selection to its allowed models. In contrast, running **raw `dbt build` bypasses `dagsterization.yml` routing**; you must supply a safe target and selection yourself.

Destination manifests and preparation artifacts are isolated by destination/target. When using `LUBAN_DBT_PREPARE_ON_LOAD=0` or CLI `--no-prepare`, supply matching prepared artifacts for every active destination; a stale/default manifest is not a substitute.

### Automation and downstream consumers

- Declarative startup/eager automation and materialization-event propagators support destination variants independently, following each destination's dependencies. They do not wait for the other destination to finish.
- Built-in database-query source observers and their jobs/schedules remain **StarRocks-only**. MSSQL sources provide lineage only unless observed externally. Inherited `meta.luban.observe` metadata on MSSQL sources produces a warning because it cannot enable SQL Server polling; remove or make that metadata target-specific, or provide external observation. All-MSSQL projects create no StarRocks observation jobs/schedules.
- Database-polling partition-change detectors remain **StarRocks-only**. Enabled detectors for MSSQL-only models are rejected; for models on both destinations, detectors select only StarRocks. Event propagators keep destination-specific cursors/run keys and select same-destination downstream assets. Mixed CLI jobs that cannot enforce destination filtering are rejected as sensor targets.
- Existing `python_jobs` and `ssrs_reports` single-model consumers select StarRocks when both variants exist, otherwise the sole MSSQL variant. They **do not implicitly wait for both outputs**. This feature does not persist Python-callable results to SQL Server.
- Existing dlt replication is separate and unchanged unless it overlaps a native MSSQL writer. Replication still requires a StarRocks upstream variant. A native build and replication may coexist for distinct tables, but two writers to the same SQL Server endpoint/database/schema/table are rejected, including alias/normalized-name collisions across different model names. Unresolved connection identity is not assumed safe.

### CLI equivalent

```bash
dbt-dagsterizer meta destination --model finance_summary --destination mssql
dbt-dagsterizer meta destination --model shared_dimension \
  --destination starrocks --destination mssql
dbt-dagsterizer meta validate --prepare
```

Repeat `--destination` to select both destinations; use `--destination starrocks` to restore a model to StarRocks-only. Configure deployment target names directly in `.env` or the process environment; this CLI manages model routing, not dotenv files. See the [`meta destination` reference](cli.md#meta-destination) for validation flags and [target-specific SQL example](dbt-models.md#sql-for-multiple-destinations) for dialect branching.

---

## Timezone

The top-level `timezone` field sets the execution timezone for **all** schedules declared in the file.

```yaml
version: 1
timezone: Asia/Macau

schedules:
  orders_daily_schedule:
    type: daily_at
    job_name: dbt_orders_asset_job
    hour: 2
    minute: 0
```

**Fields**:
- `timezone` (string, default: `UTC`): IANA timezone name used as `execution_timezone` for every schedule.
  - Examples: `UTC`, `America/New_York`, `Europe/Berlin`, `Asia/Hong_Kong`, `Asia/Macau`
  - When omitted, all schedules default to UTC.

**CLI equivalent**:
```bash
dbt-dagsterizer meta timezone --timezone "Asia/Shanghai"
```

> **Note**: This is a global setting. All schedules in the file share the same execution timezone. The `hour` and `minute` values in each schedule are interpreted in this timezone.

---

## Partitions

The `partitions` section assigns partitioning strategies to dbt models. Each model can only belong to one partition type.

### Valid Partition Types

| Type | Description | Env Var Required | Asset Group Isolation |
|------|-------------|------------------|----------------------|
| `daily` | One partition per day | `DAGSTER_DAILY_PARTITIONS_START_DATE` (YYYY-MM-DD) | ✅ Separate group |
| `hourly` | One partition per hour | `DAGSTER_HOURLY_PARTITIONS_START_DATE` (YYYY-MM-DD-HH:MM, optionally with timezone offset e.g. `+08:00`) | ✅ Separate group |
| `monthly` | One partition per month, keyed by the first day (`YYYY-MM-01`) | `DAGSTER_MONTHLY_PARTITIONS_START_DATE` (YYYY-MM-DD) | ✅ Separate group |

Daily partition parameters can be configured in `partitions.daily_config` (see [Daily Partition Configuration](#daily-partition-configuration)). Hourly partition parameters can be configured in `partitions.hourly_config` (see [Hourly Partition Configuration](#hourly-partition-configuration)). Monthly partition parameters can be configured in `partitions.monthly_config` (see [Monthly Partition Configuration](#monthly-partition-configuration)). No environment variable override is supported.

### Daily Partitions

```yaml
partitions:
  daily:
    - orders
    - customers
    - fact_orders_daily
```

**CLI equivalent**:
```bash
dbt-dagsterizer meta partition --models orders,customers,fact_orders_daily --type daily
```

### Daily Partition Configuration

Configure parameters for the `DailyPartitionsDefinition` used by all daily-partitioned models:

```yaml
partitions:
  daily:
    - orders
    - customers
  daily_config:
    include_current_day_partition: true
```

**Fields**:
- `include_current_day_partition` (bool, default: `true`): Whether today's partition should be available in the `DailyPartitionsDefinition`.
  - `true` (default): Today's partition is also available (equivalent to `end_offset: 1`, useful for same-day processing).
  - `false`: Only partitions ending *before* the current time are available (equivalent to `end_offset: 0`).

> **Note**: This is different from schedule `offset_days`, which controls *which partition* a schedule targets. `include_current_day_partition` controls the *set of available partitions* in the partition definition itself.

**CLI equivalent**:
```bash
dbt-dagsterizer meta partition-config --include-current-day-partition
```

### Hourly Partitions

```yaml
partitions:
  hourly:
    - real_time_events
    - streaming_metrics
```

**CLI equivalent**:
```bash
dbt-dagsterizer meta partition --models real_time_events,streaming_metrics --type hourly
```

### Hourly Partition Configuration

Configure parameters for the `HourlyPartitionsDefinition` used by all hourly-partitioned models:

```yaml
partitions:
  hourly:
    - real_time_events
    - streaming_metrics
  hourly_config:
    include_current_hour_partition: true
```

**Fields**:
- `include_current_hour_partition` (bool, default: `true`): Whether the current hour's partition should be available in the `HourlyPartitionsDefinition`.
  - `true` (default): The current hour's partition is also available (equivalent to `end_offset: 1`, useful for same-hour processing).
  - `false`: Only partitions ending *before* the current time are available (equivalent to `end_offset: 0`).

> **Note**: This is different from schedule `offset_hours`, which controls *which partition* a schedule targets. `include_current_hour_partition` controls the *set of available partitions* in the partition definition itself.

**CLI equivalent**:
```bash
dbt-dagsterizer meta hourly-config --include-current-hour-partition
```

### Monthly Partitions

```yaml
partitions:
  monthly:
    - monthly_revenue
    - fact_sales_monthly
```

Partition keys are the first day of each month (`2026-03-01`, `2026-04-01`, ...).

**CLI equivalent**:
```bash
dbt-dagsterizer meta partition --models monthly_revenue,fact_sales_monthly --type monthly
```

### Monthly Partition Configuration

Configure parameters for the `MonthlyPartitionsDefinition` used by all monthly-partitioned models:

```yaml
partitions:
  monthly:
    - monthly_revenue
    - fact_sales_monthly
  monthly_config:
    include_current_month_partition: true
```

**Fields**:
- `include_current_month_partition` (bool, default: `true`): Whether the in-progress month's partition should be available in the `MonthlyPartitionsDefinition`.
  - `true` (default): The current month's partition is also available (equivalent to `end_offset: 1`, useful for same-month processing).
  - `false`: Only partitions ending *before* the current time are available (equivalent to `end_offset: 0`).

> **Note**: This is different from schedule `offset_months`, which controls *which partition* a schedule targets. `include_current_month_partition` controls the *set of available partitions* in the partition definition itself.

**CLI equivalent**:
```bash
dbt-dagsterizer meta monthly-config --include-current-month-partition
```


## Jobs

Jobs define how dbt models are executed together. There are two job types:

### Asset Jobs (One Model Per Job)

Enable per-model asset jobs for fine-grained control:

```yaml
asset_jobs:
  - orders
  - customers
  - staging_events
```

This creates jobs named:
- `dbt_orders_asset_job`
- `dbt_customers_asset_job`
- `dbt_staging_events_asset_job`

**CLI equivalent**:
```bash
dbt-dagsterizer meta asset-job --models orders,customers,staging_events
```

**Best for**: `dwd` layer models where each model needs independent scheduling.

### Grouped Jobs (Multiple Models Per Job)

Group multiple models into a single job:

```yaml
jobs:
  daily_facts_job:
    models:
      - fact_orders_daily
      - fact_customer_orders_daily
      - fact_revenue_daily
    include_upstream: false
    partitions: daily
  
  country_reports_job:
    models:
      - country_summary
      - country_metrics
    include_upstream: true
```

**Fields**:
- `models`: List of dbt models in this job (required)
- `include_upstream`: Whether to include upstream dependencies (default: `false`)
- `partitions`: Partition strategy for the job (`daily`, `hourly`, `monthly`, `unpartitioned`)

**CLI equivalent**:
```bash
dbt-dagsterizer meta job \
  --models fact_orders_daily,fact_customer_orders_daily,fact_revenue_daily \
  --name daily_facts_job \
  --partitions daily
```

**Best for**: `dws` layer models that should run together.

### Asset Identity

Auto-generated jobs use destination-specific AssetKeys derived from dbt manifest metadata:

- **StarRocks**: existing `dbt/<database>/<schema>/<identifier>` keys remain unchanged, including their legacy model-name-based identity rather than physical aliases. Example: `dbt/warehouse/dwd/orders`.
- **MSSQL**: `dbt_mssql/<database>/<schema>/<alias>` uses the actual dbt relation identifier (the configured alias, or model name when no alias is set). Example: `dbt_mssql/warehouse/dbo/orders_report` for a model aliased to `orders_report`.
- Empty components are omitted. Source dependencies and asset checks are namespaced consistently per destination.

A model built on both databases has two separate asset identities; its MSSQL materialization never marks the StarRocks asset as successful, or vice versa.

---

## Schedules

Schedules define when jobs should run automatically.

### Daily Schedule

```yaml
schedules:
  orders_daily_schedule:
    type: daily_at
    job_name: dbt_orders_asset_job
    hour: 2
    minute: 30
    lookback_days: 0
    offset_days: 1
    enabled: true
```

**Fields**:
- `type`: Schedule type (`daily_at`, `hourly_at`, `monthly_at` or `cron`)
- `job_name`: Target job name (required)
- `hour`: Hour of day (0-23)
- `minute`: Minute of hour (0-59)
- `lookback_days`: How many past partitions to process (default: 0)
- `offset_days`: Partition offset (default: 1 = yesterday, 0 = today)
- `enabled`: Whether schedule is active (default: `true`)

**CLI equivalent**:
```bash
dbt-dagsterizer meta schedule \
  --models orders \
  --name orders_daily_schedule \
  --hour 2 \
  --minute 30 \
  --lookback-days 0 \
  --offset-days 1 \
  --enabled
```

### Hourly Schedule

```yaml
schedules:
  events_hourly_schedule:
    type: hourly_at
    job_name: dbt_real_time_events_asset_job
    minute: 5
    lookback_hours: 0
    offset_hours: 1
    enabled: true
```

**Fields**:
- `type`: Schedule type (`hourly_at`)
- `job_name`: Target job name (required)
- `minute`: Minute of hour (0-59, default: 0)
- `lookback_hours`: How many past hourly partitions to process (default: 0)
- `offset_hours`: Partition offset in hours (default: 1 = previous hour)
- `enabled`: Whether schedule is active (default: `true`)

**CLI equivalent**:
```bash
dbt-dagsterizer meta schedule \
  --models real_time_events \
  --name events_hourly_schedule \
  --schedule-type hourly_at \
  --minute 5 \
  --lookback-hours 0 \
  --offset-hours 1 \
  --enabled
```

### Monthly Schedule

```yaml
schedules:
  revenue_monthly_schedule:
    type: monthly_at
    job_name: dbt_monthly_revenue_asset_job
    day_of_month: 1
    hour: 3
    minute: 0
    lookback_months: 0
    offset_months: 1
    enabled: true
```

**Fields**:
- `type`: Schedule type (`monthly_at`)
- `job_name`: Target job name (required)
- `day_of_month`: Day of the month the schedule fires (1-28, default: 1). Values above 28 are rejected because cron never fires on a 29th-31st during a shorter month, which would silently stall the schedule.
- `hour`: Hour of day (0-23, required)
- `minute`: Minute of hour (0-59)
- `lookback_months`: How many past monthly partitions to process (default: 0)
- `offset_months`: Partition offset in months (default: 1 = previous month, 0 = current month)
- `enabled`: Whether schedule is active (default: `true`)

Monthly schedules emit `YYYY-MM-01` partition keys, so the job they target must be `monthly`-partitioned.

**CLI equivalent**:
```bash
dbt-dagsterizer meta schedule \
  --models monthly_revenue \
  --name revenue_monthly_schedule \
  --schedule-type monthly_at \
  --day-of-month 1 \
  --hour 3 \
  --minute 0 \
  --lookback-months 0 \
  --offset-months 1 \
  --enabled
```

### Cron Schedule

Use `type: cron` when the built-in presets are not flexible enough, for example to run every 15 minutes or only on weekday mornings.

```yaml
schedules:
  orders_every_15min:
    type: cron
    job_name: dbt_orders_asset_job
    cron_expression: "*/15 * * * *"
    partition_type: daily
    lookback_days: 0
    offset_days: 1
    enabled: true
```

**Fields**:
- `type`: Schedule type (`cron`)
- `job_name`: Target job name (required)
- `cron_expression`: Five-field cron expression `minute hour day-of-month month day-of-week` (required). Standard crontab syntax is supported: `*`, lists (`1,15`), ranges (`9-17`), steps (`*/15`, `5/10`), month/day names (`JAN-DEC`, `SUN-SAT`), `L` (last day of the month), `weekday#nth` (e.g. `5#2` = second Friday), `?` in the day fields, and macros (`@daily`, `@hourly`, `@weekly`, `@monthly`, `@yearly`). Out-of-range values (e.g. `60 * * * *`), wrong field counts, and expressions that can never fire (e.g. February 30th) are rejected.
- `partition_type`: Partition window the schedule targets (`daily`, `hourly`, `monthly`, `unpartitioned`; default: `daily`)
- `lookback_days` / `offset_days`: Daily window (only for `partition_type: daily`; defaults 0 / 1)
- `lookback_hours` / `offset_hours`: Hourly window (only for `partition_type: hourly`; defaults 0 / 1)
- `lookback_months` / `offset_months`: Monthly window (only for `partition_type: monthly`; defaults 0 / 1)
- `enabled`: Whether schedule is active (default: `true`)

The partition window is derived from the tick time exactly like the presets, so a `*/15 * * * *` schedule with `partition_type: daily` and `offset_days: 1` runs the previous day's partition on every tick. Offset/lookback fields belonging to another granularity are rejected, and `unpartitioned` schedules must not set any window fields — each tick simply launches one run. A step larger than its field range (e.g. `*/90 * * * *`) is accepted with a warning, mirroring Dagster, which normalizes it and fires more often than the step suggests.

Custom cron expressions run in the timezone configured at the top of `dagsterization.yml` (default: `UTC`), exactly like the other schedule types.

**CLI equivalent**:
```bash
dbt-dagsterizer meta schedule \
  --models orders \
  --name orders_every_15min \
  --schedule-type cron \
  --cron-expression "*/15 * * * *" \
  --partition-type daily \
  --lookback-days 0 \
  --offset-days 1 \
  --enabled
```

### Skip Scheduled Runs on Weekdays or During Time Ranges

Use the optional top-level `schedule_skip` section to exclude scheduled ticks across dbt, replication, and source-observation schedules. Rules do not affect manual runs, sensors, or asset automation.

```yaml
timezone: Asia/Shanghai
schedule_skip:
  days: [sat, sun]
  time_ranges:
    - start: "12:00"
      end: "13:00"
    - start: "22:00"
      end: "06:00"
  overrides:
    orders_daily_schedule:
      time_ranges:
        - days: [fri]
          start: "22:00"
          end: "06:00"
        - days: [mon, tue, wed, thu, fri]
          start: "12:00"
          end: "13:00"
    replicate_orders_schedule: {}
    observe_sources_schedule_2:
      days: [sun]
```

- `days`: Whole weekdays to skip, using case-insensitive three-letter names `mon` through `sun`.
- `time_ranges`: Any number of ranges. Each requires quoted `start` and `end` times in `HH:MM` format (`00:00`–`23:59`). Optional `days` restrict that range to specified starting weekdays; omit it to apply every day.
- `overrides`: Policies keyed by exact **schedule name**, not job or model name. An override replaces the entire global policy; omitted fields are empty. `{}` opts that schedule out of global exclusions. An absent override inherits global rules.

A tick is skipped if it matches a whole weekday **or any time range**. Multiple and overlapping ranges are supported. Range starts are inclusive and ends are exclusive; identical endpoints are rejected. `22:00`–`06:00` crosses midnight. A Friday-only overnight range includes Friday from 22:00 and Saturday before 06:00, but not Saturday night.

Top-level `days` skips the entire weekday, not just the times listed in `time_ranges`. For example, this skips every tick Monday–Friday all day, and also skips 12:00–12:25 on weekends:

```yaml
# Incorrect if the goal is only a weekday lunch break: skips Monday-Friday all day.
schedule_skip:
  days: [mon, tue, wed, thu, fri]
  time_ranges:
    - start: "12:00"
      end: "12:25"
```

To skip only 12:00–12:25 on weekdays and resume afterwards, put `days` on the time range instead:

```yaml
schedule_skip:
  time_ranges:
    - start: "12:00"
      end: "12:25"
      days: [mon, tue, wed, thu, fri]
```

With a `*/5 * * * *` schedule, ticks at 12:00, 12:05, 12:10, 12:15, and 12:20 are skipped on those weekdays; the 12:25 tick runs because `end` is exclusive. If no top-level `timezone` is configured, these times are evaluated in UTC.

Rules use the scheduled tick's local time in the schedule execution timezone, not the evaluation wall clock or the partition date after offsets. Replication schedules also inherit the global timezone (default `UTC`); for non-UTC configurations, their default 00:30 cadence now uses local time instead of UTC.

Skipped ticks appear in Dagster with a standard skip reason and produce no run requests. They are not queued for later replay, although subsequent normal lookbacks may still process their partitions. Omitting `schedule_skip` leaves schedule exclusions disabled.

Generated replication names are `replicate_<model>_schedule`. Source observation uses `observe_sources_schedule` for one batch, or `observe_sources_schedule_1`, `observe_sources_schedule_2`, etc. for multiple batches; use the current batch names in overrides. Manual dbt schedule specs support the same named overrides.

**CLI equivalent**:
```bash
dbt-dagsterizer meta schedule-skip \
  --days sat,sun \
  --time-range "12:00-13:00" \
  --time-range "22:00-06:00"

dbt-dagsterizer meta schedule-skip \
  --name orders_daily_schedule \
  --time-range "fri@22:00-06:00" \
  --time-range "mon,tue,wed,thu,fri@12:00-13:00"

dbt-dagsterizer meta schedule-skip --name replicate_orders_schedule --disable
```

### Schedule Offset Hours

- `offset_hours: 1` (default): Run for the **previous hour's** partition
  - Schedule runs at minute 5 of Hour H → processes partition H-1
  - **Recommended** for most hourly jobs

- `offset_hours: 0`: Run for the **current hour's** partition
  - Schedule runs at minute 5 of Hour H → processes partition H
  - Use when you need same-hour processing

### Schedule Offset Days

- `offset_days: 1` (default): Run for **yesterday's** partition
  - Schedule runs at 2:00 AM on Day D → processes partition D-1
  - **Recommended** for most daily jobs
  
- `offset_days: 0`: Run for **today's** partition
  - Schedule runs at 2:00 AM on Day D → processes partition D
  - Use when you need same-day processing

### Schedule Offset Months

- `offset_months: 1` (default): Run for the **previous month's** partition
  - Schedule runs on `day_of_month` of Month M → processes partition M-1
  - **Recommended** for most monthly jobs, since the target month has finished receiving data

- `offset_months: 0`: Run for the **current month's** partition
  - Schedule runs on `day_of_month` of Month M → processes partition M
  - Use when you need same-month processing; requires `include_current_month_partition: true`

---

## Partition Change Sensors

Partition change sensors handle **late arrivals** and **data updates** by detecting changes in upstream sources and triggering re-materialization of affected partitions.

### Detectors

Detectors query **StarRocks** source tables for changes and trigger re-processing. Enabled detectors cannot monitor MSSQL-only models; for a model on both destinations, only the StarRocks variant is targeted:

```yaml
partition_change:
  detectors:
    - model: orders
      enabled: true
      lookback_days: 7
      offset_days: 1
      detect_source:
        source: ods
        table: orders
      partition_date_expr: order_datetime
      updated_at_expr: updated_at
      minimum_interval_seconds: 60
```

**Fields**:
- `model`: dbt model to monitor (required)
- `enabled`: Whether detector is active (default: `true`)
- `lookback_days`: How far back to check for changes (default: 7)
- `offset_days`: Partition offset (default: 1)
- `lookback_months`: How far back to check for changes, in months (default: 3). Used **only** when the monitored model is `monthly`-partitioned; `lookback_days`/`offset_days` are ignored in that case.
- `offset_months`: Partition offset in months (default: 0, i.e. include the in-progress month). Used **only** when the monitored model is `monthly`-partitioned.
- `detect_source`: Source table to monitor
  - `source`: dbt source name
  - `table`: dbt source table name
- `partition_date_expr`: SQL column for partition date (e.g., `order_datetime`)
- `updated_at_expr`: SQL column for watermark (e.g., `updated_at`)
- `minimum_interval_seconds`: Minimum time between sensor evaluations (default: 60)
- `name`: Custom sensor name (auto-generated if omitted)
- `job_name`: Target job name (auto-derived if omitted)

**CLI equivalent**:
```bash
dbt-dagsterizer meta partition-change detector \
  --model orders \
  --enabled \
  --detect-source ods.orders \
  --partition-date-expr order_datetime \
  --updated-at-expr updated_at \
  --lookback-days 7 \
  --offset-days 1
```

**How it works**:
1. Sensor queries `max(updated_at_expr)` grouped by partition date
2. Compares result with stored cursor (watermark per partition)
3. If watermark increased, schedules re-materialization for that partition
4. Deduplicates using per-partition watermark cursor

### Propagators

Propagators trigger downstream jobs when upstream partitions materialize. Unlike database-polling detectors, these event-driven sensors support both destinations: they follow each variant's materialization events and select downstream assets on that same destination, with independent cursor/run-key state:

```yaml
partition_change:
  propagators:
    - upstream_model: orders
      enabled: true
      name: facts_from_orders_partitions_sensor
      minimum_interval_seconds: 30
      targets:
        - job_name: daily_facts_job
        - job_name: country_reports_job
```

**Fields**:
- `upstream_model`: dbt model to monitor (required)
- `enabled`: Whether propagator is active (default: `true`)
- `minimum_interval_seconds`: Minimum time between evaluations (default: 30)
- `name`: Custom sensor name (auto-generated if omitted)
- `targets`: List of downstream jobs to trigger
  - `job_name`: Target job name

**CLI equivalent**:
```bash
dbt-dagsterizer meta partition-change propagator \
  --model orders \
  --enabled \
  --name facts_from_orders_partitions_sensor \
  --minimum-interval-seconds 30 \
  --targets daily_facts_job,country_reports_job
```

**How it works**:
1. Sensor watches for new `AssetMaterialization` events from upstream model
2. When a partition materializes, extracts partition key
3. Triggers downstream jobs for that specific partition
4. Uses relation-based AssetKeys for consistent event lookup

---

## Replication

Replication copies transformed dbt model data from StarRocks to Microsoft SQL Server using [dlt](https://dlthub.com) (Data Load Tool). It is an **optional** feature, disabled by default.

This is separate from [native MSSQL dbt destinations](#dbt-destinations-optional): replication still requires a StarRocks upstream variant and does not require the dbt adapter extra. Existing behavior is unchanged unless a native MSSQL build overlaps its destination table. Two writers to the same SQL Server endpoint/database/schema/table are rejected; use distinct tables to combine the features.

### How it works

1. Each replicated dbt model gets a **replication asset** (`replicate_<model>`) in the `replication` asset group
2. The replication asset depends on the dbt model asset, so it executes **after** the dbt build completes
3. For partitioned models, replication is **partition-aware**: only the materialized partition is copied (filtered by `partition_column`)
4. For unpartitioned models, the entire table is copied
5. dlt handles schema inference, data type mapping, and incremental loading

### Configuration

```yaml
replication:
  enabled: true
  entries:
    - model: orders
      enabled: true
      destination_table: orders
      destination_schema: dbo
      write_disposition: replace
      partition_column: order_date
      primary_key: order_id    # Single column for PK constraint in destination
```

**Fields**:

| Field | Description | Default |
|-------|-------------|---------|
| `model` | dbt model name to replicate (required) | — |
| `enabled` | Whether this entry is active | `true` |
| `destination_table` | Target table name in SQL Server | model name |
| `destination_schema` | Target schema in SQL Server | `dbo` |
| `write_disposition` | dlt write disposition: `append`, `replace`, or `merge` | `replace` |
| `partition_column` | Column to filter by for partition-aware replication | (none) |
| `primary_key` | Single column name used as the primary key in the destination table (applies to all write dispositions) | (none) |

**Global toggle**:

- `replication.enabled` (bool, default: `false`): Master switch for the entire replication feature. When `false`, no replication assets or jobs are created.

### Partition-Aware Replication

When a dbt model is partitioned (daily) and `partition_column` is set:

- The replication asset uses the **same partition definition** as the dbt model
- Only the materialized partition's data is copied (filtered via `WHERE partition_column = '<partition_key>'`)
- This avoids full table scans on each partition materialization

When `partition_column` is not set on a partitioned model, a **full table copy** is performed on each materialization (with a validation warning).

### Write Dispositions

The `write_disposition` field controls how data is loaded into SQL Server:

- **`append`**: Appends new data to the existing table without modifying existing rows
- **`replace`**: Replaces existing data before loading
  - Unpartitioned: truncates the table before loading
  - Partition-aware (when `partition_column` is set and the model is partitioned): deletes only the current partition's rows, then appends
- **`merge`**: Updates existing rows based on `primary_key` and inserts new rows. You **must** set `primary_key` to a column name that uniquely identifies a row. dlt uses this column to perform an `UPDATE` for matching rows and an `INSERT` for new rows.

> **Note**: When `primary_key` is set, dlt creates a primary key constraint in the destination SQL Server table. This applies to all write dispositions (`append`, `replace`, and `merge`).

**When to use each**:
- Use `append` for incremental loads where you only add new records
- Use `replace` for full refreshes or when the source is the complete truth
- Use `merge` when you need to update existing records (e.g., correcting historical data)

### Merge Replication

When `write_disposition: merge` is set, you must also provide `primary_key` — a single column name that uniquely identifies each row. dlt uses this column as the primary key to decide whether to update an existing row or insert a new one.

```yaml
replication:
  enabled: true
  entries:
    # Merge with primary key
    - model: orders
      enabled: true
      destination_table: orders
      destination_schema: dbo
      write_disposition: merge
      primary_key: order_id
      partition_column: order_date

    # Another merge example
    - model: order_items
      enabled: true
      destination_table: order_items
      destination_schema: dbo
      write_disposition: merge
      primary_key: order_item_id
```

> **Note**: `primary_key` can be used with any write disposition (`append`, `replace`, or `merge`). When set, dlt creates a primary key constraint in the destination SQL Server table.

### SQL Server Connection

SQL Server connection details are configured via environment variables (like StarRocks):

```bash
SQLSERVER_HOST=sqlserver.example.com
SQLSERVER_PORT=1433
SQLSERVER_USER=sa
SQLSERVER_PASSWORD=********
SQLSERVER_DATABASE=replication_target
SQLSERVER_DRIVER="ODBC Driver 18 for SQL Server"
```

### CLI equivalent

```bash
dbt-dagsterizer meta replication entry \
  --model orders \
  --enabled \
  --destination-table orders \
  --destination-schema dbo \
  --write-disposition replace \
  --partition-column order_date

# With primary key
dbt-dagsterizer meta replication entry \
  --model orders \
  --enabled \
  --destination-table orders \
  --destination-schema dbo \
  --write-disposition merge \
  --primary-key order_id \
  --partition-column order_date
```

---

## SSRS Reports

SSRS reports trigger pre-configured SQL Server Reporting Services (SSRS) subscriptions after their upstream dbt models materialize. It is an **optional** feature; no reports are configured by default (`ssrs_reports: []`).

When a model has both destination variants, the report depends on StarRocks; when it has only MSSQL, it depends on that variant. A report does not implicitly wait for both builds (or for replication).

### How it works

1. Each entry in `ssrs_reports` gets a **report asset** (asset key `ssrs/<name>`) in the `reports` asset group
2. The report asset depends on the dbt model asset, so it executes **after** the dbt build completes
3. When `enabled: true`, the asset uses `AutomationCondition.eager()` and auto-materializes as soon as the upstream model materializes; when `enabled: false`, it must be materialized manually
4. On materialization, the SSRS agent resource resolves the **SQL Server Agent job** backing the subscription by matching `subscription_description` against `ReportServer.dbo.Subscriptions`, then starts the job via `msdb.dbo.sp_start_job`
5. Report rendering and delivery are handled entirely by SSRS according to the subscription's own configuration

The asset records `subscription_description` and `agent_job_name` as materialization metadata in the Dagster UI.

### Prerequisites

- An SSRS subscription must already exist on the report server, with a **unique** `Description`. The lookup fails if the description matches zero or more than one SQL Server Agent job.
- The `pymssql` package must be installed in the code location (a clear runtime error is raised if it is missing).
- The SQL Server instance hosting the `ReportServer` and `msdb` databases must be reachable from Dagster (see [SSRS Agent Connection](#ssrs-agent-connection) below).

### Configuration

```yaml
ssrs_reports:
  - name: daily_sales
    model: fct_sales_daily
    subscription_description: "Daily sales report subscription"
    enabled: true
```

**Fields**:

| Field | Description | Default |
|-------|-------------|---------|
| `name` | Unique report name; used for the asset key `ssrs/<name>` (non-alphanumeric characters are replaced with `_`) (required) | — |
| `model` | dbt model name that triggers the report; must exist in the manifest (required) | — |
| `subscription_description` | Description of the SSRS subscription in the ReportServer catalog; used to look up its SQL Server Agent job (required, must be unique on the report server) | — |
| `enabled` | When `true`, the report auto-materializes eagerly after the upstream model | `true` |

### SSRS Agent Connection

The SSRS agent client connects to the SQL Server that hosts the `ReportServer` and `msdb` databases. Connection details are loaded from environment variables (like the StarRocks and replication SQL Server resources):

```bash
SSRS_DB_HOST=sqlserver.example.com
SSRS_DB_PORT=1433
SSRS_DB_USERNAME=ssrs_trigger
SSRS_DB_PASSWORD=********
SSRS_DB_DATABASE=msdb
SSRS_DB_TIMEOUT_SECONDS=60
```

| Variable | Description | Default |
|----------|-------------|---------|
| `SSRS_DB_HOST` | SQL Server host/IP for the ReportServer/msdb instance (**required** when `ssrs_reports` entries exist) | — |
| `SSRS_DB_PORT` | SQL Server port | `1433` |
| `SSRS_DB_USERNAME` | SQL Server login username; when empty, the connection is made without explicit credentials | (empty) |
| `SSRS_DB_PASSWORD` | SQL Server login password | (empty) |
| `SSRS_DB_DATABASE` | Database used for the connection | `msdb` |
| `SSRS_DB_TIMEOUT_SECONDS` | Connection and login timeout in seconds | `60` |

Notes:

- The configured login needs read access to `ReportServer.dbo.Catalog`, `ReportServer.dbo.Subscriptions`, `ReportServer.dbo.ReportSchedule`, and `msdb.dbo.sysjobs`, plus permission to execute `msdb.dbo.sp_start_job`.
- The subscription lookup assumes the SSRS catalog database is named `ReportServer` (not configurable today).
- If `SSRS_DB_HOST` is not set, materializing a report asset fails with `SSRS_DB_HOST is not configured`.

### CLI equivalent

```bash
dbt-dagsterizer meta report \
  --name daily_sales \
  --model fct_sales_daily \
  --subscription-description "Daily sales report subscription" \
  --enabled

# Remove a report entry
dbt-dagsterizer meta report-delete --name daily_sales
```

---

## Python Jobs

Python jobs run an arbitrary Python callable from your code location after a dbt model materializes. It is an **optional** feature; no jobs are configured by default (`python_jobs: []`).

For a model with both destination variants, the callable follows StarRocks; for an MSSQL-only model, it follows the sole MSSQL variant. It does not implicitly wait for both builds, and destination routing does not add persistence of Python-callable results.

### How it works

1. Each entry in `python_jobs` gets a **python-job asset** (asset key `python_jobs/<name>`) plus a `define_asset_job` named `<name>_job`
2. The asset depends on the dbt model asset through `deps`, so it executes **after** the dbt build completes (`@dbt_assets` emit materialization events, not files, so an `AssetIn`-style data dependency is not used)
3. When `enabled: true`, the asset carries an eager automation condition, so the shared `default_automation_condition_sensor` requests a materialization as soon as the upstream model materializes; when `enabled: false`, it only runs when you launch `<name>_job` manually
4. The callable is imported **at execution time**, so a missing module fails that run with a clear message instead of breaking code-location loading. Declaring the section also makes `dbt_project/python` importable, so a callable can live there as `hello_world.write_hello`
5. The run appears in the Dagster UI with `callable`, `upstream_dbt_model`, and any metadata the callable returns

The python-job asset is **unpartitioned**. Its automation condition is tolerant of a partitioned upstream model: it fires when the latest partition in the current time window materializes, rather than waiting for every historical partition that will never be backfilled.

### Callable contract

The callable runs in the Dagster code-location process, not in the dbt subprocess, so its module must be importable **there**. Two locations work.

`dbt_project/python/` — when the `python_jobs` section has at least one entry, `<dbt_project_dir>/python` is appended to `sys.path`, so a module in that directory is addressed by its bare name:

```yaml
# lives at dbt_project/python/hello_world.py
callable: hello_world.write_hello
```

This is dbt's own directory for Python code (shared with dbt python models), so hooks can sit next to the models they follow. The append happens both at code-location load and again in whichever process executes the step, because Dagster can run a step in a process that never imported your `definitions.py`. A `dbt_project/python` folder created after the code location loaded therefore needs no restart.

The code-location package — any module inside the installed package (a src layout puts it under `src/<package_name>/`), or any project dependency, addressed with the full dotted path:

```yaml
callable: my_code_location.python_jobs.hello_world.write_hello
```

Because the entry is *appended* rather than prepended, an installed dependency or a code-location module with the same top-level name keeps priority; a file in `dbt_project/python` cannot shadow it. The registration is idempotent per process, and projects that do not use `python_jobs` see no import-path change at all.

Nothing else under `dbt_project/` is on the import path, and setting `PYTHONPATH` in `.env` does not help: the dotenv is loaded after the interpreter has already built `sys.path`. Such a path can only come from the process environment before Dagster starts (local shell, or the deployed container's environment).

```python
# mypackage/hooks.py
def notify(context, channel=None, urgent=False):
    context.log.info(f"Notifying {channel}")
    return {"channel": channel, "urgent": urgent}   # optional -> materialization metadata
```

- The Dagster context is passed as the **first positional argument** when the callable declares a positional parameter. A zero-argument callable (`def ping(): ...`) is supported and receives nothing.
- Entries in `kwargs` are always passed as **keyword arguments**.
- Returning a mapping merges it into the materialization metadata; any other non-`None` return value is recorded as `result`; raising an exception fails the run.

### Configuration

```yaml
python_jobs:
  - name: notify_ops
    model: fct_orders_daily
    callable: mypackage.hooks.notify
    enabled: true
    group: python_jobs
    description: "Ping the on-call channel after daily orders refresh"
    resources:
      - mssql
    kwargs:
      channel: "#data-platform"
      urgent: true
```

**Fields**:

| Field | Description | Default |
|-------|-------------|---------|
| `name` | Unique job name; drives the asset key `python_jobs/<name>` and the job `<name>_job`. Characters outside `[A-Za-z0-9_]` are replaced with `_` (required) | — |
| `model` | dbt model whose materialization triggers the callable; must exist in the manifest (required) | — |
| `callable` | Dotted import path to the callable, e.g. `hello_world.write_hello` for `dbt_project/python/hello_world.py`, or `mypackage.hooks.notify` (required); see Callable contract | — |
| `enabled` | When `true`, the asset auto-materializes eagerly after the upstream model | `true` |
| `group` | Asset group shown in the UI | `python_jobs` |
| `description` | Asset description shown in the UI | generated from the model and callable |
| `resources` | Names from the built-in resource registry (`dbt`, `starrocks`, `mssql`, `ssrs_agent`) exposed as `context.resources.<name>` | none |
| `kwargs` | Static keyword arguments passed to the callable; YAML values are passed through as written, and CLI `--kwargs` values are always strings | none |

Validation rejects duplicate names, models missing from the manifest, malformed callable paths, unknown resource names, unrecognized fields, and a generated job name that collides with an existing dbt or replication job.

### Limitations

- The callable runs **in the code location process**, so its module has to be importable there: `dbt_project/python/`, the code-location package, or a dependency (see Callable contract). There is also no option today to launch it as an external container or command; long-running work should live behind a job trigger instead.
- Python jobs are unpartitioned, so a per-partition Python step is not supported. Use `replication` (per-partition dlt runs) or add a partitioned asset by hand.
- A schedule cannot target `<name>_job`: schedules resolve dbt jobs only. Trigger the job manually from the UI, or let the automation condition fire it.

### CLI equivalent

```bash
dbt-dagsterizer meta python-job \
  --name notify_ops \
  --model fct_orders_daily \
  --callable mypackage.hooks.notify \
  --resources mssql \
  --kwargs "channel=#data-platform" \
  --enabled

# Remove a python job entry
dbt-dagsterizer meta python-job-delete --name notify_ops
```

---

## Complete Example

Here's a realistic `dagsterization.yml` for a multi-layer dbt project:

```yaml
version: 1
timezone: Asia/Macau

# Partition assignments
partitions:
  daily:
    - orders
    - customers
    - fact_orders_daily
    - fact_customer_orders_daily
  daily_config:
    include_current_day_partition: true
  hourly:
    - real_time_events
  hourly_config:
    include_current_hour_partition: true
  monthly:
    - fact_revenue_monthly
  monthly_config:
    include_current_month_partition: true

# Per-model asset jobs (dwd layer)
asset_jobs:
  - orders
  - customers
  - real_time_events
  - fact_revenue_monthly

# Grouped jobs (dws layer)
jobs:
  daily_facts_job:
    models:
      - fact_orders_daily
      - fact_customer_orders_daily
    include_upstream: false
    partitions: daily

# Schedules
schedules:
  orders_daily_schedule:
    type: daily_at
    job_name: dbt_orders_asset_job
    hour: 2
    minute: 0
    lookback_days: 0
    offset_days: 1
    enabled: true
  
  daily_facts_schedule:
    type: daily_at
    job_name: daily_facts_job
    hour: 3
    minute: 30
    lookback_days: 0
    offset_days: 1
    enabled: true

  events_hourly_schedule:
    type: hourly_at
    job_name: dbt_real_time_events_asset_job
    minute: 5
    lookback_hours: 0
    offset_hours: 1
    enabled: true

  revenue_monthly_schedule:
    type: monthly_at
    job_name: dbt_fact_revenue_monthly_asset_job
    day_of_month: 1
    hour: 4
    minute: 0
    lookback_months: 0
    offset_months: 1
    enabled: true

# Partition change sensors
partition_change:
  detectors:
    - model: orders
      enabled: true
      lookback_days: 7
      offset_days: 1
      detect_source:
        source: ods
        table: orders
      partition_date_expr: order_datetime
      updated_at_expr: updated_at
  
  propagators:
    - upstream_model: orders
      enabled: true
      name: facts_from_orders_partitions_sensor
      minimum_interval_seconds: 30
      targets:
        - job_name: daily_facts_job

# Optional: Replication to SQL Server
replication:
  enabled: false
  entries:
    - model: orders
      enabled: true
      destination_table: orders
      destination_schema: dbo
      write_disposition: replace
      partition_column: order_date
      primary_key: order_id

# Optional: SSRS subscription triggers
ssrs_reports:
  - name: daily_sales
    model: fact_orders_daily
    subscription_description: "Daily sales report subscription"
    enabled: true

# Optional: Python callables after a model materializes
python_jobs:
  - name: notify_ops
    model: fact_orders_daily
    callable: mypackage.hooks.notify
    enabled: true
    kwargs:
      channel: "#data-platform"
```

---

## Managing dagsterization.yml

### CLI Commands

The recommended workflow uses the CLI to manage the file:

```bash
# Initialize
dbt-dagsterizer meta init

# Set partitions
dbt-dagsterizer meta partition --models orders --type daily
dbt-dagsterizer meta partition --models real_time_events --type hourly
dbt-dagsterizer meta partition --models fact_revenue_monthly --type monthly

# Configure daily partition parameters
dbt-dagsterizer meta partition-config --include-current-day-partition

# Configure hourly partition parameters
dbt-dagsterizer meta hourly-config --include-current-hour-partition

# Configure monthly partition parameters
dbt-dagsterizer meta monthly-config --include-current-month-partition

# Set global schedule timezone
dbt-dagsterizer meta timezone --timezone "Asia/Macau"

# Create asset job
dbt-dagsterizer meta asset-job --models orders

# Create grouped job
dbt-dagsterizer meta job --models fact_orders,fact_customers --name daily_facts --partitions daily

# Create daily schedule
dbt-dagsterizer meta schedule --models orders --hour 2 --minute 0

# Create hourly schedule
dbt-dagsterizer meta schedule --models real_time_events --name events_hourly \
  --schedule-type hourly_at --minute 5

# Create monthly schedule
dbt-dagsterizer meta schedule --models fact_revenue_monthly --name revenue_monthly \
  --schedule-type monthly_at --day-of-month 1 --hour 4 --minute 0 --offset-months 1

# Create partition change detector
dbt-dagsterizer meta partition-change detector \
  --model orders \
  --detect-source ods.orders \
  --partition-date-expr order_datetime \
  --updated-at-expr updated_at

# Create propagator
dbt-dagsterizer meta partition-change propagator \
  --model orders \
  --targets daily_facts_job

# Configure replication entry
dbt-dagsterizer meta replication entry \
  --model orders \
  --enabled \
  --destination-table orders \
  --write-disposition replace \
  --partition-column order_date

# Configure SSRS report trigger
dbt-dagsterizer meta report \
  --name daily_sales \
  --model fact_orders_daily \
  --subscription-description "Daily sales report subscription" \
  --enabled

# Configure a Python job to run after a model materializes
dbt-dagsterizer meta python-job \
  --name notify_ops \
  --model fact_orders_daily \
  --callable mypackage.hooks.notify \
  --enabled

# Validate
dbt-dagsterizer meta validate
```

### Manual Editing

You can also edit the file directly. The CLI and manual editing are fully compatible.

### Version Control

Commit `dagsterization.yml` to your dbt project repository. Changes should be reviewed alongside model changes.

---

## Best Practices

1. **Use CLI for common operations**: Less error-prone than manual YAML editing
2. **Validate after changes**: Run `dbt-dagsterizer meta validate` to catch issues early
3. **Start simple**: Begin with `daily` partitions, add complexity as needed
4. **Use grouped jobs for DWS**: Group related fact models together
5. **Use asset jobs for DWD**: Fine-grained control for core models
6. **Enable partition change detectors**: Handle late arrivals automatically
7. **Test offset_days**: Use `offset_days: 1` (yesterday) for most daily jobs
8. **Keep it in Git**: Review orchestration changes alongside model changes

---

## Troubleshooting

### Model not appearing in Dagster UI

- Ensure model is in `asset_jobs` or referenced in `jobs`
- Run `dbt parse` to regenerate `manifest.json`
- Check `dagsterization.yml` syntax with `dbt-dagsterizer meta validate`

### Schedule not running

- Verify `enabled: true`
- Check job name matches exactly
- Ensure partition type matches job partition config
- Verify environment variables are set (e.g., `DAGSTER_DAILY_PARTITIONS_START_DATE`, `DAGSTER_HOURLY_PARTITIONS_START_DATE` or `DAGSTER_MONTHLY_PARTITIONS_START_DATE`)

### Partition change sensor not triggering

- Check `detect_source` references valid dbt source
- Verify `updated_at_expr` column exists and has data
- Ensure StarRocks connectivity is working
- Check sensor is enabled (`enabled: true`)
- Review sensor logs in Dagster UI

---

## See Also

- [CLI Reference](../../concepts/cli.md)
- [Developer Workflow](../../templates/dagster-dbt-starrocks-code-location/developer_workflow.md)
- [Execution Model](../../concepts/execution-model.md)
- [Overview](../../concepts/overview.md)
