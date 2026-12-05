from datetime import datetime, timedelta
import subprocess

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, TaskGroup


def has_new_database_rows():
    """Return True only when source.surgical_encounters_raw has rows past the checkpoint."""
    check_script = """
from sqlalchemy import text
from config.database import engine

with engine.connect() as conn:
    has_new = conn.execute(text('''
        SELECT COALESCE(MAX(source_id), 0) > COALESCE(
            (SELECT last_processed_row
             FROM raw.ingestion_control
             WHERE source_file = 'source.surgical_encounters_raw'),
            0
        )
        FROM source.surgical_encounters_raw;
    ''')).scalar_one()

print("1" if has_new else "0")
"""
    result = subprocess.run(
        ["/opt/etl-venv/bin/python", "-c", check_script],
        cwd="/opt/etl",
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip() == "1"


def etl_task(task_id, command, **kwargs):
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd /opt/etl && exec /opt/etl-venv/bin/python {command}",
        **kwargs,
    )


with DAG(
    dag_id="healthcare_pipeline",
    description="Monthly DB Source -> raw -> staging -> warehouse -> quality checks",
    schedule="@monthly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=2),
    },
    tags=["healthcare", "etl", "monthly", "db-source"],
) as dag:

    check_new_rows = ShortCircuitOperator(
        task_id="check_new_database_rows",
        python_callable=has_new_database_rows,
        retries=0,
    )

    ingest = etl_task("ingest_raw", "main.py")
    staging = etl_task("cleanse_to_staging", "pipeline.py --step staging")

    with TaskGroup("warehouse") as warehouse:
        dimensions = etl_task("load_dimensions", "pipeline.py --step dimensions")
        facts = etl_task("load_facts", "pipeline.py --step facts")
        dimensions >> facts

    checks = etl_task("quality_checks", "pipeline.py --step checks", retries=0)

    check_new_rows >> ingest >> staging >> warehouse >> checks
