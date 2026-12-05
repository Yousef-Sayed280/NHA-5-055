import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Real environment variables win over .env (Docker sets POSTGRES_HOST=db).
load_dotenv(PROJECT_ROOT / ".env", override=False)

REQUIRED = ["POSTGRES_HOST", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"]
missing = [name for name in REQUIRED if not os.getenv(name)]
if missing:
    raise RuntimeError(
        f"Missing database settings: {', '.join(missing)}. "
        "Copy .env.example to .env and fill it in."
    )

connection_url = URL.create(
    drivername="postgresql+psycopg",
    username=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
    host=os.getenv("POSTGRES_HOST"),
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    database=os.getenv("POSTGRES_DB"),
)

# connect_timeout: if the database is down, fail after 10 seconds with a
# clear error instead of hanging (lets a scheduler mark the task failed/retry).
engine = create_engine(
    connection_url,
    pool_pre_ping=True,
    # Keep query parameters (possible patient data) out of logs
    hide_parameters=True,
    connect_args={"connect_timeout": 10},
)


def test_connection():
    with engine.connect() as connection:
        result = connection.execute(text("""
            SELECT
                current_database(),
                current_user,
                current_schema(),
                to_regclass('raw.ingestion_control');
        """))

        print("Database diagnostic:")
        print(result.fetchone())


if __name__ == "__main__":
    test_connection()
