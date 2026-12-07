"""Spark Structured Streaming: read live events from Kafka, store them in raw.live_events."""

from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from app.config import CHECKPOINT_DIR, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, connect_db

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw.live_events (
    event_id      TEXT PRIMARY KEY,
    customer_id   INTEGER,
    event_type    TEXT,
    usage_minutes DOUBLE PRECISION,
    data_gb       DOUBLE PRECISION,
    support_call  INTEGER,
    late_payment  INTEGER,
    created_at    TIMESTAMPTZ,
    processed_at  TIMESTAMPTZ
);
"""


def create_live_events_table() -> None:
    """Create raw.live_events if it doesn't exist yet."""
    connection = connect_db()
    with connection, connection.cursor() as cursor:
        cursor.execute(CREATE_TABLE_SQL)
    connection.close()


def create_streaming_spark() -> SparkSession:
    """Start a small Spark session that can read from Kafka."""
    return (
        SparkSession.builder.appName("telco-streaming")
        .master("local[2]")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
        .getOrCreate()
    )


EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("customer_id", IntegerType()),
        StructField("event_type", StringType()),
        StructField("usage_minutes", DoubleType()),
        StructField("data_gb", DoubleType()),
        StructField("created_at", StringType()),
    ]
)


def to_activity_rows(kafka_rows: DataFrame) -> DataFrame:
    """Unpack the JSON events and turn them into activity-shaped rows."""
    events = kafka_rows.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event")
    ).select("event.*")
    valid = events.filter(F.col("event_id").isNotNull() & F.col("customer_id").isNotNull())
    return valid.select(
        "event_id",
        "customer_id",
        "event_type",
        "usage_minutes",
        "data_gb",
        (F.col("event_type") == "support").cast("int").alias("support_call"),
        (F.col("event_type") == "late_payment").cast("int").alias("late_payment"),
        F.to_timestamp("created_at").alias("created_at"),
        F.current_timestamp().alias("processed_at"),
    )


COLUMNS = [
    "event_id",
    "customer_id",
    "event_type",
    "usage_minutes",
    "data_gb",
    "support_call",
    "late_payment",
    "created_at",
    "processed_at",
]
INSERT_SQL = f"""
INSERT INTO raw.live_events ({", ".join(COLUMNS)})
VALUES %s
ON CONFLICT (event_id) DO NOTHING
"""


def write_batch(batch: DataFrame, batch_id: int) -> None:
    """Insert one micro-batch into raw.live_events. Events already stored are skipped."""
    rows = [tuple(row) for row in batch.select(COLUMNS).collect()]
    if not rows:
        return
    connection = connect_db()
    with connection, connection.cursor() as cursor:
        execute_values(cursor, INSERT_SQL, rows)
    connection.close()
    print(f"batch {batch_id}: stored {len(rows)} events")




def run_stream() -> None:
    """Read Kafka forever, and write each micro-batch to raw.live_events."""
    create_live_events_table()
    spark = create_streaming_spark()
    kafka_rows = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )
    query = (
        to_activity_rows(kafka_rows)
        .writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", str(CHECKPOINT_DIR / "live_events"))
        .trigger(processingTime="10 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    run_stream()