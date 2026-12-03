"""Load one date's Silver data into the PostgreSQL raw schema."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from app.config import JDBC_URL, POSTGRES_PASSWORD, POSTGRES_USER, SILVER_DIR, connect_db

CREATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id   INTEGER PRIMARY KEY,
    age           INTEGER,
    region        TEXT,
    plan_type     TEXT,
    contract_type TEXT,
    tenure_months INTEGER,
    monthly_fee   DOUBLE PRECISION,
    autopay       INTEGER,
    churned       INTEGER,
    snapshot_date DATE
);

CREATE TABLE IF NOT EXISTS raw.daily_activity (
    event_id      TEXT PRIMARY KEY,
    customer_id   INTEGER,
    activity_date DATE,
    usage_minutes DOUBLE PRECISION,
    data_gb       DOUBLE PRECISION,
    support_call  INTEGER,
    late_payment  INTEGER
);
"""

def create_tables() -> None:
    """Create the raw tables if they don't exist yet."""
    connection = connect_db()
    with connection, connection.cursor() as cursor:
        cursor.execute(CREATE_TABLES_SQL)
    connection.close()

def write_to_postgres(table: DataFrame, table_name: str, mode: str) -> None:
    """Write a Spark table into PostgreSQL. mode is "append" or "overwrite"."""
    (
        table.write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table_name)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .option("truncate", "true")
        .mode(mode)
        .save()
    )

def load_customers(spark: SparkSession, run_date: str) -> int:
    """Replace raw.customers with this date's profile snapshot. Return the row count."""
    path = SILVER_DIR / "customers" / f"date={run_date}"
    customers = spark.read.parquet(str(path))
    customers = customers.withColumn("snapshot_date", F.lit(run_date).cast("date"))
    write_to_postgres(customers, "raw.customers", mode="overwrite")
    return customers.count()

def load_activity(spark: SparkSession, run_date: str) -> int:
    """Replace this date's rows in raw.daily_activity. Return the row count."""
    path = SILVER_DIR / "activity" / f"date={run_date}"
    activity = spark.read.parquet(str(path))

    connection = connect_db()
    with connection, connection.cursor() as cursor:
        cursor.execute(
            "DELETE FROM raw.daily_activity WHERE activity_date = %s", (run_date,)
        )
    connection.close()

    write_to_postgres(activity, "raw.daily_activity", mode="append")
    return activity.count()

def load_raw(spark: SparkSession, run_date: str) -> dict[str, int]:
    """Create the raw tables if needed, then load one date. Return the row counts."""
    create_tables()
    return {
        "raw.customers": load_customers(spark, run_date),
        "raw.daily_activity": load_activity(spark, run_date),
    }