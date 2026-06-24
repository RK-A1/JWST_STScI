"""Unit tests for the data-quality check logic (no DB needed)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from include import dq_checks as dq  # noqa: E402


def test_row_count_parity_pass():
    assert dq.check_row_count_parity(765, 765).passed


def test_row_count_parity_fail():
    res = dq.check_row_count_parity(765, 764)
    assert not res.passed
    assert res.observed == "764"
    assert res.expected == "765"


def test_no_null_labels():
    assert dq.check_no_null_labels(0).passed
    assert not dq.check_no_null_labels(3).passed


def test_labels_in_enum_pass():
    assert dq.check_labels_in_enum({"galaxy", "nebula", "other"}).passed


def test_labels_in_enum_fail():
    res = dq.check_labels_in_enum({"galaxy", "blackhole"})
    assert not res.passed
    assert "blackhole" in res.observed


def test_no_orphan_facts():
    assert dq.check_no_orphan_facts(0).passed
    assert not dq.check_no_orphan_facts(2).passed
