# Operations guide

## Start and stop

```
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

`down` keeps all data. `down -v` **deletes** the warehouse and Airflow history.

Airflow: http://localhost:8080, user `admin`. The password is generated once:

```
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-apiserver cat /opt/airflow/auth/passwords.json
```

The login method (simple auth) is for one computer. Do not expose it to a
network.

## The DAG `healthcare_pipeline`

`check_source_file >> ingest_raw >> cleanse_to_staging >> load_dimensions >> load_facts >> quality_checks`

- New DAGs start **paused**, so nothing loads by itself.
- Once unpaused, it runs daily at 00:00 UTC, and also **once immediately** for
  today. Each run loads the next 4 batches (100,000 rows), until the file ends.
- To load by hand only: set `schedule=None` in `airflow/dags/healthcare_pipeline.py`.
- One run at a time, no backfill: steps continue from their own checkpoints,
  not from the Airflow date.
- Code is inside the images. After changing code run `up -d --build` again
  (DAG files are picked up by themselves).

A retry of `ingest_raw` after some batches were saved loads up to 4 **more**
batches, so such a run can load over 100,000 rows. Nothing is duplicated.

## Exit codes

| Code | Meaning | What to do |
|---|---|---|
| 0 | Success, or nothing new | |
| 1 | Error, or an error-level check failed | Read the task log |
| 2 | Staging layout differs from the rules (also: wrong option) | `pipeline.py --rebuild` by hand |
| 3 | Another run holds the lock | Wait for it |
| 130 | Stopped; saved work is kept | Run again |

## Where to look

| Question | Table |
|---|---|
| How far is the CSV loaded? | `raw.ingestion_control` |
| Which batch failed? | `raw.ingestion_batches` |
| How long did each warehouse step take? | `staging.etl_execution_log` |
| How far is each warehouse step? | `staging.etl_watermark` |
| Check history | `staging.data_quality_results` |
| Why is a value NULL? | `dq_issues` in staging, then the same row in `raw` |

## Changing a cleansing rule

1. Edit `ingestion/cleansing_rules.py` (and the type in
   `database/init/01_schema.sql` when the kind changes).
2. Run the tests.
3. Pause the DAG, then `docker compose run --rm --build etl python pipeline.py --rebuild`.
   This empties staging and the warehouse and rebuilds them from `raw`.

## Known limits

- **Corrected encounters:** encounter and claim values are updated. If a
  correction names a *different* nurse, surgeon, kit or equipment, the old
  row in that fact stays next to the new one.
- **History:** dimensions keep only the latest values (SCD type 1).
- **Alerts:** failures are visible in Airflow; no e-mail or chat is sent.
- **One database user** owns everything; there is no read-only user.
- A source file is identified by its name: never reuse a name for new content.
