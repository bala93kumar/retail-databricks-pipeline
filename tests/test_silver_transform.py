"""Unit tests for silver transformation, DQ gate, AuditLogger, and gold aggregation."""

from datetime import date, datetime
from decimal import Decimal

from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipelines.bronze_ingest import BRONZE_SCHEMA
from pipelines.gold_aggregate import aggregate_daily_sales
from pipelines.silver_transform import transform_orders
from utils.audit import AUDIT_SCHEMA, AuditLogger
from utils.dq_checks import DQRule, evaluate_dq_rules


def test_transform_orders_splits_valid_and_quarantine(spark: SparkSession) -> None:
    ts_early = datetime(2026, 12, 1, 9, 0, 0)
    ts_late = datetime(2026, 12, 1, 10, 0, 0)

    input_rows = [
        # Duplicate order_id -> latest (ts_late, 125.00) should win
        (" ORD-1 ", " CUST-1 ", "2026-12-01", 100.00, " usd ", " completed ", ts_early),
        ("ORD-1", "CUST-1", "2026-12-01", 125.00, "usd", "completed", ts_late),
        ("ORD-2", "CUST-2", "2026-12-01", 50.00, "EUR", "shipped", ts_late),
        # Invalid rows
        (None, "CUST-3", "2026-12-01", 30.00, "USD", "completed", ts_late),
        ("ORD-4", "CUST-4", "2026-12-01", -10.00, "USD", "invalid_status", ts_late),
    ]
    bronze_df = spark.createDataFrame(input_rows, schema=BRONZE_SCHEMA)

    valid_df, quarantine_df = transform_orders(bronze_df, include_processed_at=False)

    expected_valid_schema = StructType(
        [
            StructField("order_id", StringType(), nullable=True),
            StructField("customer_id", StringType(), nullable=True),
            StructField("order_date", DateType(), nullable=True),
            StructField("amount", DecimalType(12, 2), nullable=True),
            StructField("currency", StringType(), nullable=True),
            StructField("status", StringType(), nullable=True),
            StructField("ingested_at", TimestampType(), nullable=False),
        ]
    )
    expected_valid_df = spark.createDataFrame(
        [
            ("ORD-1", "CUST-1", date(2026, 12, 1), Decimal("125.00"), "USD", "COMPLETED", ts_late),
            ("ORD-2", "CUST-2", date(2026, 12, 1), Decimal("50.00"), "EUR", "SHIPPED", ts_late),
        ],
        schema=expected_valid_schema,
    )

    assert_df_equality(
        valid_df,
        expected_valid_df,
        ignore_row_order=True,
        ignore_nullable=True,
    )

    quarantine_rows = {
        row["order_id"]: row["dq_failure_reasons"]
        for row in quarantine_df.select("order_id", "dq_failure_reasons").collect()
    }
    assert len(quarantine_rows) == 2
    assert quarantine_rows[None] == ["order_id_not_null"]
    assert set(quarantine_rows["ORD-4"]) == {"amount_positive", "status_allowed"}


def test_evaluate_dq_rules_empty_rules_returns_all_valid(spark: SparkSession) -> None:
    df = spark.createDataFrame([("ORD-1", 10.0)], ["order_id", "amount"])
    valid_df, quarantine_df = evaluate_dq_rules(df, [])

    assert_df_equality(valid_df, df, ignore_nullable=True)
    assert quarantine_df.count() == 0
    assert "dq_failure_reasons" in quarantine_df.columns
    assert "quarantined_at" in quarantine_df.columns


def test_evaluate_dq_rules_custom_rule(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [("ORD-1", 10.0), ("ORD-2", -5.0)],
        StructType(
            [
                StructField("order_id", StringType(), True),
                StructField("amount", DoubleType(), True),
            ]
        ),
    )
    valid_df, quarantine_df = evaluate_dq_rules(
        df, [DQRule("positive_amount", F.col("amount") > 0)]
    )

    assert valid_df.count() == 1
    assert quarantine_df.count() == 1
    assert quarantine_df.collect()[0]["dq_failure_reasons"] == ["positive_amount"]


def test_audit_logger_build_audit_record(spark: SparkSession) -> None:
    logger = AuditLogger(
        spark=spark,
        catalog="retail_dev",
        job_name="retail_medallion_pipeline",
    )
    assert logger.full_table_name == "retail_dev.gold.pipeline_audit"

    audit_df = logger.build_audit_record(
        layer="silver",
        target_table="retail_dev.silver.orders",
        input_count=10,
        output_count=8,
        quarantine_count=2,
        status="SUCCESS",
        run_id="test-run-123",
    )

    assert audit_df.schema == AUDIT_SCHEMA
    row = audit_df.collect()[0]
    assert row["run_id"] == "test-run-123"
    assert row["job_name"] == "retail_medallion_pipeline"
    assert row["layer"] == "silver"
    assert row["target_table"] == "retail_dev.silver.orders"
    assert row["input_count"] == 10
    assert row["output_count"] == 8
    assert row["quarantine_count"] == 2
    assert row["status"] == "SUCCESS"
    assert row["error_message"] is None


def test_aggregate_daily_sales_excludes_cancelled(spark: SparkSession) -> None:
    silver_schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_date", DateType(), True),
            StructField("amount", DecimalType(12, 2), True),
            StructField("currency", StringType(), True),
            StructField("status", StringType(), True),
        ]
    )
    silver_df = spark.createDataFrame(
        [
            ("ORD-1", "CUST-1", date(2026, 12, 1), Decimal("100.00"), "USD", "COMPLETED"),
            ("ORD-2", "CUST-1", date(2026, 12, 1), Decimal("50.00"), "USD", "SHIPPED"),
            ("ORD-3", "CUST-2", date(2026, 12, 1), Decimal("999.00"), "USD", "CANCELLED"),
        ],
        schema=silver_schema,
    )

    gold_df = aggregate_daily_sales(silver_df)
    row = gold_df.collect()[0]
    assert row["order_date"] == date(2026, 12, 1)
    assert row["currency"] == "USD"
    assert row["total_orders"] == 2
    assert row["unique_customers"] == 1
    assert row["gross_revenue"] == Decimal("150.00")
    assert row["avg_order_value"] == Decimal("75.00")
