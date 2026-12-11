"""Tests for the pure extractor logic (no network, no S3)."""
from datetime import datetime, timezone

from extractor.api_client import _filter_since
from stream_producer import make_event


def test_filter_since_none_returns_everything():
    records = [{"id": 1, "updatedAt": "2026-01-01T00:00:00Z"}]
    assert _filter_since(records, None) == records


def test_filter_since_keeps_only_newer():
    records = [
        {"id": 1, "updatedAt": "2026-01-01T00:00:00Z"},
        {"id": 2, "updatedAt": "2026-02-01T00:00:00Z"},
    ]
    assert [r["id"] for r in _filter_since(records, "2026-01-15T00:00:00Z")] == [2]


def test_filter_since_ignores_records_without_updatedat():
    records = [{"id": 1}, {"id": 2, "updatedAt": "2026-02-01T00:00:00Z"}]
    assert [r["id"] for r in _filter_since(records, "2026-01-01T00:00:00Z")] == [2]


def test_make_event_shape_and_ranges():
    event = make_event(7, datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert set(event) == {
        "event_id", "event_time", "order_id",
        "customer_id", "product_id", "quantity", "unit_price",
    }
    assert event["event_id"] == "000007"
    assert event["order_id"] == 1007
    assert 1 <= event["customer_id"] <= 20
    assert 1 <= event["quantity"] <= 5
    assert 5.0 <= event["unit_price"] <= 100.0
