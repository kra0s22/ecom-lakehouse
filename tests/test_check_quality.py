"""Tests for the quality gate (F6)."""
import check_quality


def test_check_ok():
    assert check_quality.check({"freshness_minutes": 10, "tests_failed": 0}) == []


def test_check_empty_is_ok():
    assert check_quality.check({}) == []


def test_check_freshness_triggers_alert():
    violations = check_quality.check({"freshness_minutes": 99999, "tests_failed": 0})
    assert len(violations) == 1
    assert "freshness" in violations[0]


def test_check_failed_tests_triggers_alert():
    violations = check_quality.check({"freshness_minutes": 0, "tests_failed": 2})
    assert len(violations) == 1
    assert "tests" in violations[0]
