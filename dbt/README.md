# ObsiFlow dbt project

Optional, self-contained analytics layer built with **dbt Core v1.x** and the
**`dbt-postgres`** adapter.

> This layer is additive. It reads tables that already exist and writes only to
> the `analytics_*` schemas. The Python ETL, Airflow DAG, validation engine, and
> `db/init.sql` are untouched. If dbt is removed, the pipeline still runs.

## Why dbt Core v1 (not dbt v2 / Fusion)

As of December 2026, dbt v2/Fusion has no PostgreSQL adapter. PostgreSQL is this
project's warehouse, so dbt Core v1 + `dbt-postgres` is the supported path.

## What it reads and writes

| Direction | Object |
|---|---|
| Read (sources) | `target.transactions`, `reference.accounts`, `quality.error_records`, `observability.pipeline_runs` |
| Write (models) | `analytics_staging`, `analytics_intermediate`, `analytics_marts` |

dbt does **not** create or modify the source tables.

## Setup

Requires Python 3.11 and a running PostgreSQL (see the repo root `README.md`).

```bash
cd dbt

# 1. Isolated environment (do NOT install dbt into the root requirements.txt)
python3.11 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

# 2. Connection profile (never commit profiles.yml)
cp profiles.example.yml profiles.yml
export DBT_PROFILES_DIR="$PWD"

# 3. Load the same env vars the pipeline uses
set -a; source ../.env; set +a

# 4. Verify
dbt debug
```

Host names differ by where dbt runs:

| Where dbt runs | `OBSIFLOW_POSTGRES_HOST` |
|---|---|
| On your machine (venv) | `localhost` |
| Inside Docker Compose | `postgres` |

## Run

```bash
dbt build                 # run models + tests in DAG order
dbt run                   # models only
dbt test                  # tests only
dbt docs generate         # build the docs site
dbt docs serve --port 8081
```

`dbt build` is the default command: it runs seeds, snapshots, models, and tests
in dependency order. Use `--full-refresh` to rebuild incremental models from
scratch.

## Layout

```text
dbt/
├── dbt_project.yml       # project definition (this scaffold)
├── profiles.example.yml  # connection template (copy to profiles.yml)
├── requirements.txt      # pinned dbt-core + dbt-postgres
├── README.md             # this file
├── models/               # staging → intermediate → marts (added later)
├── macros/               # reusable Jinja/SQL
├── seeds/                # small CSVs loaded by `dbt seed`
├── snapshots/            # SCD2 history
├── tests/                # singular SQL tests
└── analyses/             # ad-hoc compiled SQL (not materialized)
```

The `models/`, `macros/`, `seeds/`, `snapshots/`, `tests/`, and `analyses/`
directories are declared in `dbt_project.yml` and will be added as the project
grows. They are intentionally absent from this initial scaffold.

## Boundaries

**In scope:** files under `dbt/`, plus the `analytics_*` schemas dbt creates.

**Out of scope:** `etl/`, `dags/`, `validation/`, `monitoring/`, `db/init.sql`,
`config/`, and the root `requirements.txt`.

Do not replace `etl/transform.py` or `etl/load.py` with dbt in this project; that
would cross role boundaries and break the existing contract.

## Generated files (gitignored)

`target/`, `dbt_packages/`, `logs/`, `profiles.yml`, and `.user.yml` are build
output or local config and must never be committed. `profiles.example.yml` is the
committed template.
