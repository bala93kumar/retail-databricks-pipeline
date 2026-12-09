"""Bronze ingestion task: generates/ingests sample retail orders into ``${catalog}.bronze.orders_raw``."""

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Ensure src/ is importable when executed as a DABs spark_python_task
_SRC_DIR = str(Path(__file__).resolve().parents[1])
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from utils.audit import AuditLogger  # noqa: E402

BRONZE_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), nullable=True),
        StructField("customer_id", StringType(), nullable=True),
        StructField("order_date", StringType(), nullable=True),
        StructField("amount", DoubleType(), nullable=True),
        StructField("currency", StringType(), nullable=True),
        StructField("status", StringType(), nullable=True),
        StructField("ingested_at", TimestampType(), nullable=False),
    ]
)


def generate_sample_orders(spark: SparkSession) -> DataFrame:
    """Create a deterministic sample batch of retail orders (including DQ edge cases)."""
    ts_early = datetime(2026, 12, 1, 9, 0, 0, tzinfo=timezone.utc).replace(tzinfo=None)
    ts_late = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc).replace(tzinfo=None)

    sample_rows = [
        ("ORD-1001", "CUST-01", "2026-12-01", 120.50, "usd", "completed", ts_early),
        ("ORD-1001", "CUST-01", "2026-12-01", 125.00, "usd", "completed", ts_late),
        ("ORD-1002", "CUST-02", "2026-12-01", 75.00, "USD", "shipped", ts_late),
        ("ORD-1003", "CUST-03", "2026-12-02", 210.00, "USD", "pending", ts_late),
        ("ORD-1004", "CUST-04", "2026-12-02", 45.00, "USD", "cancelled", ts_late),
        # Intentional DQ failures routed to silver.orders_quarantine
        (None, "CUST-05", "2026-12-02", 50.00, "USD", "completed", ts_late),
        ("ORD-1006", "CUST-06", "2026-12-02", -19.99, "USD", "completed", ts_late),
        ("ORD-1007", "CUST-07", "2026-12-02", 88.00, "USD", "unknown_state", ts_late),
    ]
    return spark.createDataFrame(sample_rows, schema=BRONZE_SCHEMA).withColumn(
        "source_system", F.lit("retail_pos_sim")
    )


def run(spark: SparkSession, catalog: str) -> None:
    """Ingest sample retail orders into ``${catalog}.bronze.orders_raw`` and log audit."""
    target_table = f"{catalog}.bronze.orders_raw"
    audit = AuditLogger(spark=spark, catalog=catalog, job_name="retail_medallion_pipeline")

    bronze_df = generate_sample_orders(spark)
    record_count = bronze_df.count()
    bronze_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        target_table
    )

    audit.log_run(
        layer="bronze",
        target_table=target_table,
        input_count=record_count,
        output_count=record_count,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bronze retail orders ingestion")
    parser.add_argument("--catalog", required=True, help="Target Unity Catalog name")
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    spark_session = SparkSession.builder.appName("retail-bronze-ingest").getOrCreate()
    run(spark_session, args.catalog)
