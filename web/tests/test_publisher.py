"""О4.2. Автоматичні тести Transactional Outbox Publisher."""

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from uuid import uuid4

import pytest

from .test_client_routes import TEST_DB, client

pytestmark = pytest.mark.skipif(
    not TEST_DB,
    reason="TEST_DATABASE_URL is not set",
)


class FakeProducer:
    """Імітація Kafka Producer без реального брокера."""

    def __init__(
        self,
        delivery_error=None,
        pending=0,
        entered=None,
        release=None,
    ):
        self.delivery_error = delivery_error
        self.pending = pending
        self.entered = entered
        self.release = release
        self.messages = []
        self.callbacks = []

    def produce(self, topic, key, value, on_delivery, headers=None):
        self.messages.append({
            "topic": topic,
            "key": key,
            "value": value,
        })
        self.callbacks.append(on_delivery)

    def flush(self, timeout):
        if self.entered is not None:
            self.entered.set()
            if not self.release.wait(timeout):
                return 1

        if self.pending:
            return self.pending

        callback = self.callbacks.pop(0)
        callback(self.delivery_error, object())
        return 0


def _engine():
    from web.backend.db import engine
    return engine


def _insert_event():
    event_id = str(uuid4())
    entity_id = f"test-{uuid4()}"

    with _engine().begin() as conn:
        conn.exec_driver_sql(
            """
            INSERT INTO outbox_event
                (id, event_type, entity_id, entity_version, payload)
            VALUES (%s, %s, %s, %s, %s::jsonb)
            """,
            (
                event_id,
                "test.publisher",
                entity_id,
                1,
                json.dumps({"test": True}),
            ),
        )

    return event_id, entity_id


def _published_at(event_id):
    with _engine().connect() as conn:
        return conn.exec_driver_sql(
            "SELECT published_at FROM outbox_event WHERE id = %s",
            (event_id,),
        ).scalar_one()


def _publish(producer):
    from web.backend.publisher import publish_batch

    return publish_batch(
        producer,
        "events",
        batch_size=20,
        timeout=5.0,
    )


def test_publisher_success(client):
    event_id, entity_id = _insert_event()
    producer = FakeProducer()

    assert _publish(producer) == 1
    assert _published_at(event_id) is not None

    message = producer.messages[0]
    event = json.loads(message["value"])

    assert message["topic"] == "events"
    assert message["key"] == entity_id
    assert event["id"] == event_id
    assert event["type"] == "test.publisher"
    assert event["data"] == {"test": True}


def test_kafka_error_does_not_mark_event_published(client):
    event_id, _ = _insert_event()
    producer = FakeProducer(
        delivery_error="broker unavailable"
    )

    with pytest.raises(RuntimeError, match="Kafka delivery failed"):
        _publish(producer)

    assert _published_at(event_id) is None


def test_kafka_timeout_does_not_mark_event_published(client):
    event_id, _ = _insert_event()
    producer = FakeProducer(pending=1)

    with pytest.raises(TimeoutError):
        _publish(producer)

    assert _published_at(event_id) is None


def test_retry_preserves_event_id(client):
    event_id, _ = _insert_event()

    failed = FakeProducer(
        delivery_error="temporary broker error"
    )

    with pytest.raises(RuntimeError):
        _publish(failed)

    successful = FakeProducer()
    assert _publish(successful) == 1

    first_id = json.loads(failed.messages[0]["value"])["id"]
    second_id = json.loads(successful.messages[0]["value"])["id"]

    assert first_id == second_id == event_id
    assert _published_at(event_id) is not None


def test_concurrent_publishers_skip_locked_rows(client):
    event_id, _ = _insert_event()

    entered = Event()
    release = Event()

    first = FakeProducer(
        entered=entered,
        release=release,
    )
    second = FakeProducer()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first_future = pool.submit(_publish, first)

        try:
            assert entered.wait(5), "First publisher did not start"

            second_future = pool.submit(_publish, second)
            second_count = second_future.result(timeout=5)
        finally:
            release.set()

        first_count = first_future.result(timeout=10)

    assert first_count == 1
    assert second_count == 0
    assert len(first.messages) == 1
    assert len(second.messages) == 0
    assert _published_at(event_id) is not None


def test_crash_after_kafka_ack_before_commit(client, monkeypatch):
    from sqlalchemy.engine import Connection

    event_id, _ = _insert_event()
    producer = FakeProducer()

    original = Connection.exec_driver_sql

    def simulate_crash(self, statement, *args, **kwargs):
        if "UPDATE outbox_event" in str(statement):
            raise RuntimeError("simulated crash after Kafka ACK")

        return original(self, statement, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(
            Connection,
            "exec_driver_sql",
            simulate_crash,
        )

        with pytest.raises(RuntimeError, match="simulated crash"):
            _publish(producer)

    # Kafka отримала повідомлення, але транзакція БД відкотилася.
    assert len(producer.messages) == 1
    assert _published_at(event_id) is None

    # Після відновлення та сама подія публікується повторно.
    retry = FakeProducer()
    assert _publish(retry) == 1

    first_id = json.loads(producer.messages[0]["value"])["id"]
    retry_id = json.loads(retry.messages[0]["value"])["id"]

    assert first_id == retry_id == event_id
    assert _published_at(event_id) is not None
