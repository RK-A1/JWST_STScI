"""
Data-quality checks for the warehouse load.

The check *logic* is pure Python over plain numbers/sets so it can be unit
tested without a live database (see tests/test_dq_checks.py). The DAG gathers
the inputs with SQL, calls these functions, records results to mart.dq_results,
and raises if any check fails — that raise is what turns a silent data problem
into a visible Airflow incident.
"""

from dataclasses import dataclass

# The only labels the LLM is allowed to emit. Mirrors the enum in llm_label.py.
ALLOWED_LABELS = {"galaxy", "nebula", "star_or_cluster", "solar_system", "other"}


@dataclass
class CheckResult:
    check_name: str
    passed: bool
    observed: str
    expected: str


def check_row_count_parity(raw_count: int, warehouse_count: int) -> CheckResult:
    """Every labeled raw photo should appear once in the warehouse."""
    return CheckResult(
        check_name="row_count_parity",
        passed=raw_count == warehouse_count,
        observed=str(warehouse_count),
        expected=str(raw_count),
    )


def check_no_null_labels(null_label_count: int) -> CheckResult:
    """The fact table must not contain NULL labels."""
    return CheckResult(
        check_name="no_null_labels",
        passed=null_label_count == 0,
        observed=str(null_label_count),
        expected="0",
    )


def check_labels_in_enum(observed_labels: set[str]) -> CheckResult:
    """Every label present must be one of the allowed classes."""
    unexpected = sorted(observed_labels - ALLOWED_LABELS)
    return CheckResult(
        check_name="labels_in_enum",
        passed=not unexpected,
        observed=str(unexpected) if unexpected else "none",
        expected=str(sorted(ALLOWED_LABELS)),
    )


def check_no_orphan_facts(orphan_count: int) -> CheckResult:
    """Every warehouse row must trace back to a raw.photos row."""
    return CheckResult(
        check_name="no_orphan_facts",
        passed=orphan_count == 0,
        observed=str(orphan_count),
        expected="0",
    )
