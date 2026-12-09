"""Reusable pipeline run auditing helper writing to ``${catalog}.gold.pipeline_audit``."""

import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

AUDIT_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), nullable=False),
        StructField("job_name", StringType(), nullable=False),
        StructField("layer", StringType(), nullable=False),
        StructField("target_table", StringType(), nullable=False),
        StructField("input_count", LongType(), nullable=False),
        StructField("output_count", LongType(), nullable=False),
        StructField("quarantine_count", LongType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("error_message", StringType(), nullable=True),
        StructField("recorded_at", TimestampType(), nullable=False),
    ]
)


class AuditLogger:
    """Standardized audit logger for medallion pipeline tasks."""

    def __init__(
        self,
        spark: SparkSession,
        catalog: str,
        job_name: str,
        audit_table: str = "gold.pipeline_audit",
    ) -> None:
        self.spark = spark
        self.catalog = catalog
        self.job_name = job_name
        self.full_table_name = f"{catalog}.{audit_table}"

    def build_audit_record(
        self,
        layer: str,
        target_table: str,
        input_count: int,
        output_count: int,
        quarantine_count: int = 0,
        status: str = "SUCCESS",
        error_message: str | None = None,
        run_id: str | None = None,
    ) -> DataFrame:
        """Build a single-row audit DataFrame with the standardized audit schema."""
        resolved_run_id = run_id or str(uuid.uuid4())
        row = (
            resolved_run_id,
            self.job_name,
            layer,
            target_table,
            int(input_count),
            int(output_count),
            int(quarantine_count),
            status,
            error_message,
            datetime.now(timezone.utc).replace(tzinfo=None),
        )
        return self.spark.createDataFrame([row], schema=AUDIT_SCHEMA)

    def log_run(
        self,
        layer: str,
        target_table: str,
        input_count: int,
        output_count: int,
        quarantine_count: int = 0,
        status: str = "SUCCESS",
        error_message: str | None = None,
        run_id: str | None = None,
    ) -> DataFrame:
        """Append an audit record to ``${catalog}.gold.pipeline_audit``."""
        audit_df = self.build_audit_record(
            layer=layer,
            target_table=target_table,
            input_count=input_count,
            output_count=output_count,
            quarantine_count=quarantine_count,
            status=status,
            error_message=error_message,
            run_id=run_id,
        )
        audit_df.write.mode("append").saveAsTable(self.full_table_name)
        return audit_df
