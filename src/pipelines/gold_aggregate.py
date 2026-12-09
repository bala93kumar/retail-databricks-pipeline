"""Gold aggregation task: computes daily revenue & customer KPIs into ``${catalog}.gold.daily_sales``."""

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Ensure src/ is importable when executed as a DABs spark_python_task
_SRC_DIR = str(Path(__file__).resolve().parents[1])
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from utils.audit import AuditLogger  # noqa: E402


def aggregate_daily_sales(silver_df: DataFrame) -> DataFrame:
    """Compute daily sales KPIs excluding cancelled orders.

    Args:
        silver_df: Cleansed orders DataFrame from ``silver.orders``.

    Returns:
        Aggregated DataFrame with ``order_date``, ``currency``, ``total_orders``,
        ``unique_customers``, ``gross_revenue``, and ``avg_order_value``.
    """
    active_orders = silver_df.filter(F.col("status") != "CANCELLED")
    return (
        active_orders.groupBy("order_date", "currency")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.round(F.sum("amount"), 2).cast("decimal(14,2)").alias("gross_revenue"),
            F.round(F.avg("amount"), 2).cast("decimal(12,2)").alias("avg_order_value"),
        )
        .orderBy("order_date", "currency")
    )


def run(spark: SparkSession, catalog: str) -> None:
    """Aggregate ``${catalog}.silver.orders`` into ``${catalog}.gold.daily_sales``."""
    source_table = f"{catalog}.silver.orders"
    target_table = f"{catalog}.gold.daily_sales"
    audit = AuditLogger(spark=spark, catalog=catalog, job_name="retail_medallion_pipeline")

    silver_df = spark.table(source_table)
    input_count = silver_df.count()

    gold_df = aggregate_daily_sales(silver_df)
    output_count = gold_df.count()

    gold_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        target_table
    )

    audit.log_run(
        layer="gold",
        target_table=target_table,
        input_count=input_count,
        output_count=output_count,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Gold daily sales aggregation")
    parser.add_argument("--catalog", required=True, help="Target Unity Catalog name")
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    spark_session = SparkSession.builder.appName("retail-gold-aggregate").getOrCreate()
    run(spark_session, args.catalog)
