"""Reusable Data Quality gate helpers for splitting valid and quarantined records."""

from dataclasses import dataclass
from typing import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class DQRule:
    """Represents a single row-level Data Quality assertion.

    Attributes:
        name: Short identifier recorded when a row fails the rule.
        condition: Spark boolean expression that must evaluate to True for valid rows.
    """

    name: str
    condition: Column


def evaluate_dq_rules(
    df: DataFrame,
    rules: Sequence[DQRule],
) -> tuple[DataFrame, DataFrame]:
    """Split a DataFrame into valid and quarantined DataFrames based on DQ rules.

    Each rule is evaluated uniformly; any row where ``rule.condition`` is False or NULL
    is routed to ``quarantine_df`` with ``dq_failure_reasons`` and ``quarantined_at``.

    Args:
        df: Input Spark DataFrame.
        rules: Sequence of ``DQRule`` assertions to enforce.

    Returns:
        Tuple of ``(valid_df, quarantine_df)``.
    """
    if not rules:
        empty_quarantine = (
            df.limit(0)
            .withColumn("dq_failure_reasons", F.array().cast("array<string>"))
            .withColumn("quarantined_at", F.current_timestamp())
        )
        return df, empty_quarantine

    reason_exprs = [
        F.when(F.coalesce(rule.condition, F.lit(False)), F.lit(None).cast("string"))
        .otherwise(F.lit(rule.name))
        for rule in rules
    ]

    annotated = df.withColumn(
        "_dq_failure_reasons",
        F.array_compact(F.array(*reason_exprs)),
    )

    valid_df = annotated.filter(F.size("_dq_failure_reasons") == 0).drop(
        "_dq_failure_reasons"
    )
    quarantine_df = (
        annotated.filter(F.size("_dq_failure_reasons") > 0)
        .withColumnRenamed("_dq_failure_reasons", "dq_failure_reasons")
        .withColumn("quarantined_at", F.current_timestamp())
    )
    return valid_df, quarantine_df
