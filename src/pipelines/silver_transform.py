"""Silver transformation task: cleanses orders, applies DQ gate, and logs audit."""

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType

# Ensure src/ is importable when executed as a DABs spark_python_task
_SRC_DIR = str(Path(__file__).resolve().parents[1])
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from utils.audit import AuditLogger  # noqa: E402
from utils.dq_checks import DQRule, evaluate_dq_rules  # noqa: E402

VALID_STATUSES = ("COMPLETED", "PENDING", "SHIPPED", "CANCELLED")

def get_silver_dq_rules() -> list[DQRule]:
    """Return row-level Data Quality rules for silver retail orders."""
    return [
        DQRule("order_id_not_null", F.col("order_id").isNotNull() & (F.col("order_id") != "")),
        DQRule("customer_id_not_null", F.col("customer_id").isNotNull() & (F.col("customer_id") != "")),
        DQRule("order_date_valid", F.col("order_date").isNotNull()),
        DQRule("amount_positive", F.col("amount").isNotNull() & (F.col("amount") > 0)),
        DQRule("status_allowed", F.col("status").isin(*VALID_STATUSES)),
    ]


def transform_orders(
    bronze_df: DataFrame,
    include_processed_at: bool = True,
) -> tuple[DataFrame, DataFrame]:
    """Normalize, DQ-gate, and deduplicate bronze retail orders.

    Args:
        bronze_df: Raw orders DataFrame from ``bronze.orders_raw``.
        include_processed_at: Whether to append ``processed_at`` timestamp to valid rows.

    Returns:
        Tuple of ``(valid_orders_df, quarantine_orders_df)``.
    """
    standardized = (
        bronze_df.withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("order_date", F.to_date(F.col("order_date"), "yyyy-MM-dd").cast(DateType()))
        .withColumn("amount", F.col("amount").cast(DecimalType(12, 2)))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("status", F.upper(F.trim(F.col("status"))))
    )

    valid_df, quarantine_df = evaluate_dq_rules(standardized, get_silver_dq_rules())

    # Deduplicate valid orders by order_id, keeping the latest ingested_at record
    dedup_window = Window.partitionBy("order_id").orderBy(F.col("ingested_at").desc())
    deduped_valid_df = (
        valid_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    if include_processed_at:
        deduped_valid_df = deduped_valid_df.withColumn(
            "processed_at", F.current_timestamp()
        )

    return deduped_valid_df, quarantine_df


def run(spark: SparkSession, catalog: str) -> None:
    """Transform ``${catalog}.bronze.orders_raw`` into silver orders and quarantine."""
    source_table = f"{catalog}.bronze.orders_raw"
    target_table = f"{catalog}.silver.orders"
    quarantine_table = f"{catalog}.silver.orders_quarantine"
    audit = AuditLogger(spark=spark, catalog=catalog, job_name="retail_medallion_pipeline")

    bronze_df = spark.table(source_table)
    input_count = bronze_df.count()

    valid_df, quarantine_df = transform_orders(bronze_df)
    output_count = valid_df.count()
    quarantine_count = quarantine_df.count()

    valid_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        target_table
    )
    quarantine_df.write.mode("append").option("mergeSchema", "true").saveAsTable(
        quarantine_table
    )

    audit.log_run(
        layer="silver",
        target_table=target_table,
        input_count=input_count,
        output_count=output_count,
        quarantine_count=quarantine_count,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Silver retail orders transformation")
    parser.add_argument("--catalog", required=True, help="Target Unity Catalog name")
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    spark_session = SparkSession.builder.appName("retail-silver-transform").getOrCreate()
    run(spark_session, args.catalog)
