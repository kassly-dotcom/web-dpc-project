"""Д4.1: перевірка формату CloudEvents."""

from datetime import datetime, timezone

import pytest

from web.backend.event_format import (
    to_cloudevent,
    normalize_event,
)


def test_cloudevent_format():
    row = {
        "id": "event-1",
        "event_type": "cycle.start_requested",
        "entity_id": "42",
        "entity_version": 2,
    }

    payload = {
        "operation_id": "op-42",
        "request_id": "request-42",
    }

    event = to_cloudevent(
        row, payload, datetime.now(timezone.utc)
    )

    assert event["specversion"] == "1.0"
    assert event["id"] == "event-1"
    assert event["source"] == "urn:laundry:web"
    assert event["subject"] == "42"
    assert event["entityversion"] == 2
    assert event["requestid"] == "request-42"
    assert event["data"] == payload


def test_event_normalization():
    event = {
        "specversion": "1.0",
        "id": "event-1",
        "type": "cycle.start_requested",
        "subject": "42",
        "entityversion": 2,
        "time": "2026-12-20T12:00:00Z",
        "data": {"operation_id": "op-42"},
        "requestid": "request-42",
    }

    normalized = normalize_event(event)

    assert normalized["id"] == "event-1"
    assert normalized["entity_id"] == "42"
    assert normalized["payload"]["request_id"] == "request-42"


def test_legacy_event_compatibility():
    event = {
        "id": "old-event",
        "type": "cycle.held",
        "payload": {},
    }

    assert normalize_event(event) == event


def test_unsupported_version():
    with pytest.raises(ValueError):
        normalize_event({"specversion": "2.0"})
