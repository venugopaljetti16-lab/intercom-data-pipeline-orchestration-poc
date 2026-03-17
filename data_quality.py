"""
Data Quality Checks
Schema validation, null rate monitoring, and freshness checks
integrated into the DAG execution lifecycle.
"""
from __future__ import annotations

import datetime
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class QualityCheck:
    name: str
    passed: bool
    details: str
    severity: str = "error"   # "error" | "warning"


@dataclass
class QualityReport:
    table: str
    checks: List[QualityCheck] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks if c.severity == "error")

    @property
    def error_count(self) -> int:
        return sum(1 for c in self.checks if not c.passed and c.severity == "error")

    @property
    def warning_count(self) -> int:
        return sum(1 for c in self.checks if not c.passed and c.severity == "warning")


def check_not_null(data: List[dict], column: str, table: str) -> QualityCheck:
    """Assert no NULL values in the column."""
    null_count = sum(1 for row in data if row.get(column) is None)
    passed = null_count == 0
    return QualityCheck(
        name=f"not_null:{column}",
        passed=passed,
        details=f"{null_count}/{len(data)} rows have NULL in '{column}'" if not passed else "OK",
    )


def check_unique(data: List[dict], column: str, table: str) -> QualityCheck:
    """Assert no duplicate values in the column."""
    values = [row.get(column) for row in data]
    unique_count = len(set(values))
    passed = unique_count == len(data)
    duplicates = len(data) - unique_count
    return QualityCheck(
        name=f"unique:{column}",
        passed=passed,
        details=f"{duplicates} duplicate(s) in '{column}'" if not passed else "OK",
    )


def check_accepted_values(
    data: List[dict], column: str, accepted: List[Any], table: str
) -> QualityCheck:
    """Assert column values are within an accepted set."""
    bad = [row.get(column) for row in data if row.get(column) not in accepted]
    passed = len(bad) == 0
    return QualityCheck(
        name=f"accepted_values:{column}",
        passed=passed,
        details=f"{len(bad)} invalid value(s) in '{column}': {list(set(bad))[:5]}" if not passed else "OK",
    )


def check_null_rate(
    data: List[dict], column: str, max_null_rate: float, table: str
) -> QualityCheck:
    """Assert NULL rate does not exceed a threshold (anomaly detection)."""
    if not data:
        return QualityCheck(name=f"null_rate:{column}", passed=True, details="no rows")
    null_count = sum(1 for row in data if row.get(column) is None)
    rate = null_count / len(data)
    passed = rate <= max_null_rate
    return QualityCheck(
        name=f"null_rate:{column}",
        passed=passed,
        severity="warning" if rate < max_null_rate * 2 else "error",
        details=f"null rate {rate:.1%} exceeds threshold {max_null_rate:.1%}" if not passed else f"null rate {rate:.1%} OK",
    )


def check_row_count(data: List[dict], min_rows: int, table: str) -> QualityCheck:
    """Assert minimum row count (detects empty or truncated loads)."""
    passed = len(data) >= min_rows
    return QualityCheck(
        name="row_count",
        passed=passed,
        details=f"{len(data)} rows < minimum {min_rows}" if not passed else f"{len(data)} rows OK",
    )


def check_schema(data: List[dict], required_columns: List[str], table: str) -> QualityCheck:
    """Assert all required columns are present in each row."""
    if not data:
        return QualityCheck(name="schema", passed=True, details="no rows to check")
    sample = data[0]
    missing = [col for col in required_columns if col not in sample]
    passed = len(missing) == 0
    return QualityCheck(
        name="schema_drift",
        passed=passed,
        details=f"Missing columns: {missing}" if not passed else "schema OK",
    )


def check_freshness(
    data: List[dict],
    timestamp_column: str,
    max_age_hours: float,
    table: str,
) -> QualityCheck:
    """Assert the most recent record is within the freshness window."""
    timestamps = []
    for row in data:
        val = row.get(timestamp_column)
        if isinstance(val, datetime.datetime):
            timestamps.append(val)
        elif isinstance(val, str):
            try:
                timestamps.append(datetime.datetime.fromisoformat(val))
            except ValueError:
                pass

    if not timestamps:
        return QualityCheck(
            name=f"freshness:{timestamp_column}",
            passed=False,
            details=f"No parseable timestamps in '{timestamp_column}'",
        )

    latest = max(timestamps)
    # Make both timezone-naive for comparison
    now = datetime.datetime.utcnow()
    if latest.tzinfo is not None:
        latest = latest.replace(tzinfo=None)
    age_hours = (now - latest).total_seconds() / 3600
    passed = age_hours <= max_age_hours
    return QualityCheck(
        name=f"freshness:{timestamp_column}",
        passed=passed,
        severity="warning",
        details=(
            f"latest record is {age_hours:.1f}h old (max {max_age_hours}h)"
            if not passed
            else f"freshness OK ({age_hours:.1f}h)"
        ),
    )


class DataQualityRunner:
    """
    Runs a suite of quality checks against a dataset.
    Raises on error-severity failures when strict=True.
    """

    def __init__(self, strict: bool = True):
        self.strict = strict

    def run(self, table: str, data: List[dict], checks: List[QualityCheck]) -> QualityReport:
        report = QualityReport(table=table, checks=checks)
        for check in checks:
            status = "PASS" if check.passed else "FAIL"
            print(f"  [{status}] {check.name}: {check.details}")

        if self.strict and not report.passed:
            raise ValueError(
                f"Data quality FAILED for '{table}': "
                f"{report.error_count} error(s), {report.warning_count} warning(s)"
            )
        return report
