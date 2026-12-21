"""Д4.4: повторні спроби, карантин і відновлення."""

import json
from uuid import uuid4

import pytest

from .test_client_routes import client, TEST_DB

pytestmark = pytest.mark.skipif(
    not TEST_DB,
    reason="TEST_DATABASE_URL is not set",
)


class Message:
    def __init__(self, event):
        self.raw = json.dumps(event).encode()

    def value(self):
        return self.raw

    def topic(self):
        return "domain-events"

    def partition(self):
        return 0

    def offset(self):
        return 42


def test_three_attempts_and_quarantine(client):
    from web.backend.quarantine import (
        handle_message, read_record,
    )

    event = {"id": str(uuid4()), "type": "cycle.start_requested"}
    calls = []
    pauses = []

    def unavailable(data):
        calls.append(data["id"])
        raise RuntimeError("Simulator unavailable")

    message = Message(event)

    result = handle_message(
        message, unavailable, sleep=pauses.append
    )

    assert result == "quarantined"
    assert len(calls) == 3
    assert len(pauses) == 2
    assert all(pause > 0 for pause in pauses)

    row = read_record("event:" + event["id"])

    assert row["attempts"] == 3
    assert row["state"] == "quarantined"
    assert row["event_id"] == event["id"]
    assert row["reason"] == "RuntimeError: Simulator unavailable"

    # Повторна доставка не запускає четверту спробу.
    handle_message(message, unavailable, sleep=pauses.append)

    assert len(calls) == 3


def test_temporary_failure_recovers(client):
    from web.backend.quarantine import (
        handle_message, read_record,
    )

    event = {"id": str(uuid4()), "type": "cycle.start_requested"}
    calls = []

    def process(data):
        calls.append(data["id"])

        if len(calls) == 1:
            raise TimeoutError("Temporary failure")

        return "succeeded"

    result = handle_message(
        Message(event), process, sleep=lambda _: None
    )

    assert result == "succeeded"
    assert calls == [event["id"], event["id"]]
    assert read_record("event:" + event["id"]) is None


def test_replay_preserves_event_id(client):
    from web.backend.quarantine import (
        handle_message, replay, read_record,
    )

    event = {"id": str(uuid4()), "type": "cycle.start_requested"}

    def unavailable(data):
        raise RuntimeError("Unavailable")

    handle_message(
        Message(event), unavailable, sleep=lambda _: None
    )

    received = []

    def recovered(data):
        received.append(data["id"])
        return "succeeded"

    assert replay(event["id"], recovered) == "succeeded"
    assert received == [event["id"]]

    row = read_record("event:" + event["id"])
    assert row["state"] == "resolved"
    assert row["attempts"] == 3

    assert replay(event["id"], recovered) == "resolved"
    assert len(received) == 1


def test_malformed_message_is_quarantined(client):
    from web.backend.quarantine import (
        handle_message, read_record,
    )

    message = Message({})
    message.raw = b"invalid json"

    def process(data):
        pytest.fail("Malformed event reached handler")

    result = handle_message(
        message, process, sleep=lambda _: None
    )

    assert result == "quarantined"

    row = read_record("transport:domain-events:0:42")
    assert row["attempts"] == 3
    assert bytes(row["raw_message"]) == b"invalid json"
