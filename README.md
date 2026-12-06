# NBP Exchange Rates Pipeline

![CI](https://github.com/aklopotowska/nbp-pipeline-project/actions/workflows/ci.yml/badge.svg)

An end-to-end ELT pipeline that loads daily exchange rates from the National Bank of Poland (NBP) API into PostgreSQL, transforms and tests them with dbt, and runs on a schedule with Prefect, all in Docker.

## Architecture

```
NBP API  →  dlt  →  PostgreSQL (nbp_raw)  →  dbt (staging → marts)  →  analytics
                         ↑                                    ↑
                         └───────── Prefect flow (daily, retries) ─────────┘
                                 Docker Compose · GitHub Actions CI
```

| Layer | Tool | What it does |
| --- | --- | --- |
| Extract & load | **dlt** | Fetches NBP table A rates (JSON) and loads them into `nbp_raw` with merge (upsert) on the date |
| Transform | **dbt** | `stg_exchange_rates` (view) cleans and joins the raw tables; `fact_rate_changes` (table) adds day-over-day % change with a `LAG()` window function |
| Data quality | **dbt tests** | `unique` and `not_null` tests on keys and rates, run on every build |
| Orchestration | **Prefect** | Runs load → transform on weekdays at 13:00 UTC, with 3 retries on the load step |
| Runtime | **Docker Compose** | Postgres, Prefect server and the pipeline start with one command |
| CI | **GitHub Actions** | On every push: lint (ruff), real load into a throwaway Postgres, and `dbt build` |

## Data

- **Source:** [NBP Web API](https://api.nbp.pl/), table A (average exchange rates), no API key needed
- **Raw:** `nbp_raw.nbp_rates` (one row per day) and `nbp_raw.nbp_rates__rates` (one row per currency per day). dlt normalises the nested JSON into parent and child tables.
- **Output:** `analytics.fact_rate_changes`: date, currency, mid rate in PLN, previous rate and % change

## Run it

Requirements: Docker Desktop.

```bash
git clone https://github.com/aklopotowska/nbp-pipeline-project.git
cd nbp-pipeline-project
cp .env.example .env
docker compose up --build
```

Then open the Prefect UI at http://localhost:4200 → **Deployments → nbp-daily → Quick run**.

Check the result:

```bash
docker compose exec postgres psql -U nbp -c "select * from analytics.fact_rate_changes where currency_code = 'EUR' order by rate_date desc limit 5;"
```

## Screenshots

**dbt lineage**

![dbt lineage](docs/images/lineage.png)

**Prefect run**

![Prefect run](docs/images/prefect_run.png)

## Design choices

- **Idempotent loads:** dlt merges on `effective_date`, so re-running the pipeline never creates duplicates.
- **Layered dbt models:** staging for cleaning and typing, marts for business logic; `source()` and `ref()` give dbt the build order and lineage.
- **Tests on every build:** dbt tests run locally, in the Prefect flow and in CI.
- **Failure handling:** the load step retries 3 times with a 60-second delay. dbt only runs if the load succeeds.
- **Config through environment variables:** the same `profiles.yml` and code work locally (`localhost`) and in Docker Compose (service names).
- **Fast Docker rebuilds:** dependencies are installed before the code is copied, so the pip layer is cached.
- **Pinned Python 3.12:** dbt's dependencies didn't support newer Python versions yet.

## Project structure

```
├── .github/workflows/ci.yml   # GitHub Actions CI
├── pipeline/
│   ├── load_nbp.py            # dlt: API → Postgres
│   └── flow.py                # Prefect flow: load → dbt build
├── nbp_dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml           # connection via environment variables
│   └── models/
│       ├── staging/           # stg_exchange_rates + sources
│       └── marts/             # fact_rate_changes
├── Dockerfile
├── docker-compose.yml
├── .env.example
└── requirements.txt
```

## What I'd add next

- Load into AWS (raw files in S3, warehouse in Redshift)
- Incremental dbt models for large history
- Source freshness checks and failure alerts (e.g. Slack)
- A small dashboard on top of `fact_rate_changes`
