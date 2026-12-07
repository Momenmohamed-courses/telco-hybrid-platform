"""Batch ETL with Spark: Bronze CSV to Silver Parquet, for one date."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from app.config import BRONZE_DIR, SILVER_DIR
from spark.load_raw import load_raw

REGIONS = ["Cairo", "Alex", "Delta", "UpperEgypt"]
PLAN_TYPES = ["Basic", "Plus", "Premium"]
CONTRACT_TYPES = ["Monthly", "Annual"]


def create_spark() -> SparkSession:
    """Start a local Spark session that can write to PostgreSQL."""
    return (
        SparkSession.builder.appName("telco-batch-etl")
        .master("local[*]")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4")
        .getOrCreate()
    )


def read_bronze_csv(spark: SparkSession, folder: str, run_date: str) -> DataFrame:
    """Read one date's Bronze CSV, keeping every column as text."""
    path = BRONZE_DIR / folder / f"date={run_date}"
    return spark.read.csv(str(path), header=True)


def convert_activity_types(raw: DataFrame) -> DataFrame:
    """Turn the text columns into numbers and dates. Bad values become empty."""
    return raw.select(
        F.col("event_id"),
        F.col("customer_id").try_cast("int").alias("customer_id"),
        F.col("activity_date").try_cast("date").alias("activity_date"),
        F.col("usage_minutes").try_cast("double").alias("usage_minutes"),
        F.col("data_gb").try_cast("double").alias("data_gb"),
        F.col("support_call").try_cast("int").alias("support_call"),
        F.col("late_payment").try_cast("int").alias("late_payment"),
    )


def add_reject_reason(activity: DataFrame) -> DataFrame:
    """Add a reject_reason column. It stays empty when the row is good."""
    minutes = F.col("usage_minutes")
    data_gb = F.col("data_gb")
    support = F.col("support_call")
    late = F.col("late_payment")
    reason = (
        F.when(F.col("event_id").isNull(), "missing event_id")
        .when(F.col("customer_id").isNull(), "missing or invalid customer_id")
        .when(F.col("activity_date").isNull(), "missing or invalid activity_date")
        .when(minutes.isNull() | (minutes < 0), "invalid usage_minutes")
        .when(data_gb.isNull() | (data_gb < 0), "invalid data_gb")
        .when(support.isNull() | ~support.isin(0, 1), "support_call not 0 or 1")
        .when(late.isNull() | ~late.isin(0, 1), "late_payment not 0 or 1")
    )
    return activity.withColumn("reject_reason", reason)


def convert_customer_types(raw: DataFrame) -> DataFrame:
    """Turn the profile text columns into numbers. Bad values become empty."""
    return raw.select(
        F.col("customer_id").try_cast("int").alias("customer_id"),
        F.col("age").try_cast("int").alias("age"),
        F.trim(F.col("region")).alias("region"),
        F.trim(F.col("plan_type")).alias("plan_type"),
        F.trim(F.col("contract_type")).alias("contract_type"),
        F.col("tenure_months").try_cast("int").alias("tenure_months"),
        F.col("monthly_fee").try_cast("double").alias("monthly_fee"),
        F.col("autopay").try_cast("int").alias("autopay"),
        F.col("churned").try_cast("int").alias("churned"),
    )


def add_customer_reject_reason(customers: DataFrame) -> DataFrame:
    """Add a reject_reason column. It stays empty when the row is good."""
    region = F.col("region")
    plan = F.col("plan_type")
    contract = F.col("contract_type")
    age = F.col("age")
    tenure = F.col("tenure_months")
    fee = F.col("monthly_fee")
    autopay = F.col("autopay")
    churned = F.col("churned")
    reason = (
        F.when(F.col("customer_id").isNull(), "missing or invalid customer_id")
        .when(region.isNull() | ~region.isin(REGIONS), "unknown region")
        .when(plan.isNull() | ~plan.isin(PLAN_TYPES), "unknown plan_type")
        .when(contract.isNull() | ~contract.isin(CONTRACT_TYPES), "unknown contract_type")
        .when(age.isNull() | ~age.between(18, 100), "age not between 18 and 100")
        .when(tenure.isNull() | (tenure < 0), "invalid tenure_months")
        .when(fee.isNull() | (fee < 0), "invalid monthly_fee")
        .when(autopay.isNull() | ~autopay.isin(0, 1), "autopay not 0 or 1")
        .when(churned.isNull() | ~churned.isin(0, 1), "churned not 0 or 1")
    )
    return customers.withColumn("reject_reason", reason)


def split_rows(checked: DataFrame, unique_key: str) -> tuple[DataFrame, DataFrame]:
    """Return (clean rows, rejected rows). Clean rows keep one row per unique_key."""
    clean = (
        checked.filter(F.col("reject_reason").isNull())
        .drop("reject_reason")
        .dropDuplicates([unique_key])
    )
    rejected = checked.filter(F.col("reject_reason").isNotNull())
    return clean, rejected


def write_parquet(table: DataFrame, folder: str, run_date: str) -> None:
    """Save one date's table in Silver as Parquet, replacing an older run."""
    path = SILVER_DIR / folder / f"date={run_date}"
    table.write.mode("overwrite").parquet(str(path))


def build_silver(spark: SparkSession, run_date: str) -> dict[str, int]:
    """Clean one date's Bronze files into Silver. Return the row counts."""
    raw_activity = read_bronze_csv(spark, "activity", run_date)
    checked_activity = add_reject_reason(convert_activity_types(raw_activity))
    activity, activity_rejected = split_rows(checked_activity, "event_id")

    raw_customers = read_bronze_csv(spark, "customer_profiles", run_date)
    checked_customers = add_customer_reject_reason(convert_customer_types(raw_customers))
    customers, customers_rejected = split_rows(checked_customers, "customer_id")

    tables = {
        "activity": activity,
        "activity_rejected": activity_rejected,
        "customers": customers,
        "customers_rejected": customers_rejected,
    }
    for folder, table in tables.items():
        write_parquet(table, folder, run_date)
    return {folder: table.count() for folder, table in tables.items()}


if __name__ == "__main__":
    import sys

    run_date = sys.argv[1]
    spark = create_spark()
    silver_counts = build_silver(spark, run_date)
    raw_counts = load_raw(spark, run_date)
    spark.stop()

    for name, count in silver_counts.items():
        print(f"silver {name}: {count:,} rows")
    for name, count in raw_counts.items():
        print(f"{name}: {count:,} rows")
