"""
### Healthcare pipeline

CSV -> raw -> staging (cleansing) -> warehouse -> quality checks

Every task runs a normal project command in the ETL environment; no ETL logic
lives here. Each run loads the next 4 batches (100,000 rows; see
`MAX_BATCHES_PER_RUN` in main.py). Steps continue from their own checkpoints,
so a retry never duplicates data, and backfills make no sense.

**Exit codes:** 1 = failed, 2 = staging layout differs from the rules
(run `pipeline.py --rebuild` by hand), 3 = another run is active.
"""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, TaskGroup


def etl_task(task_id, command, **kwargs):
    # "exec": a stop signal from Airflow reaches Python directly, so it can
    # roll back and update its status.
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd /opt/etl && exec /opt/etl-venv/bin/python {command}",
        **kwargs,
    )


with DAG(
    dag_id="healthcare_pipeline",
    description="CSV -> raw -> staging -> warehouse -> quality checks",
    doc_md=__doc__,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=1),
    },
    tags=["healthcare", "etl"],
) as dag:

    check_source = BashOperator(
        task_id="check_source_file",
        bash_command="test -s /opt/etl/data/healthcare_raw.csv "
                     "|| { echo 'CSV is missing or empty'; exit 1; }",
        retries=0,
    )

    ingest = etl_task("ingest_raw", "main.py")
    staging = etl_task("cleanse_to_staging", "pipeline.py --step staging")

    with TaskGroup("warehouse") as warehouse:
        dimensions = etl_task("load_dimensions", "pipeline.py --step dimensions")
        facts = etl_task("load_facts", "pipeline.py --step facts")
        dimensions >> facts

    # A failed check stays failed until the data is fixed: no retries
    checks = etl_task("quality_checks", "pipeline.py --step checks", retries=0)

    check_source >> ingest >> staging >> warehouse >> checks
