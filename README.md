# Healthcare Data Pipeline

Loads a hospital CSV (103 columns, 1,000,000 rows) into a PostgreSQL data
warehouse, with cleansing, quality checks, reporting views and Airflow.

```
CSV --main.py--> raw --cleansing--> staging --SQL--> warehouse --> mart views
                (JSONB)          (typed + flagged)  (star schema)
```

| Layer | Content |
|---|---|
| `raw` | Every CSV row as received (JSONB), plus load checkpoints |
| `staging` | Cleansed, typed rows. `dq_issues` lists each problem; `dq_status` is clean, warning or rejected |
| `warehouse` | 10 dimensions, 6 facts (`fact_encounters` is the hub) |
| `mart` | 8 reporting views |

## Quick start

Needs Docker Desktop (4 GB of memory for Docker).

1. Copy `.env.example` to `.env`, set the passwords.
2. Put the CSV at `data/healthcare_raw.csv` (not stored in git).
3. Start everything:

```
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

4. Open http://localhost:8080 and unpause `healthcare_pipeline`. Login and
   daily use: [docs/OPERATIONS.md](docs/OPERATIONS.md).

Without Airflow:

```
docker compose up -d
docker compose run --rm --build etl python main.py
docker compose run --rm etl
```

Each run of `main.py` loads 4 batches (100,000 rows; `MAX_BATCHES_PER_RUN`).

## Connecting

From this computer: `localhost:5433`. From other containers: `db:5432`.

The outside port is 5433 so that it does not collide with a PostgreSQL installed
on the computer itself. To change it, set `POSTGRES_PORT` in `.env`.

Passwords are read when a volume is first created; changing `.env` later does
not change them.

## Containers

| Container | Purpose |
|---|---|
| `db` | The warehouse (PostgreSQL 19) |
| `etl` | Python libraries and code; started per command, then removed |
| `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor` | Airflow 3.4 |
| `airflow-db`, `airflow-init` | Airflow's own metadata |

One image holds the ETL libraries. In the Airflow image they have a separate
virtual environment, because Airflow pins its own SQLAlchemy.

## Project layout

| Path | Content |
|---|---|
| `main.py` | CSV -> raw |
| `pipeline.py` | Staging, warehouse, checks, `--rebuild` |
| `quality_checks.py` | Reconciliation and data quality checks |
| `ingestion/` | CSV reader, loader, cleansing rules |
| `database/init/` | Schema and reporting views (applied on every run) |
| `database/warehouse/` | One SQL file per dimension and fact |
| `airflow/` | DAG and image |
| `tests/` | Unit and end-to-end tests |

## Cleansing

One line per column in `ingestion/cleansing_rules.py`. Values that cannot be
converted or are out of range become NULL and are recorded; the original stays
in `raw`. Rows without `encounter_id`, and CSV rows with the wrong number of
fields, are rejected. Encounters without `patient_id` point to an "unknown
patient" (key -1). When a record arrives twice, the latest one wins.

## Tests

```
docker compose run --rm --build -e POSTGRES_DB=healthcare_test etl python -m unittest discover -s tests -t .
```

Uses its own database; the warehouse is not touched.
