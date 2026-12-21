"""Д4.1: формат подій CloudEvents 1.0."""

from datetime import datetime, timezone


def to_cloudevent(row, payload, occurred_at):
    if isinstance(occurred_at, datetime):
        occurred_at = occurred_at.astimezone(
            timezone.utc
        ).isoformat().replace("+00:00", "Z")

    event = {
        "specversion": "1.0",
        "id": str(row["id"]),
        "source": "urn:laundry:web",
        "type": row["event_type"],
        "subject": str(row["entity_id"]),
        "time": str(occurred_at),
        "datacontenttype": "application/json",
        "entityversion": row["entity_version"],
        "data": payload,
    }

    if payload.get("request_id"):
        event["requestid"] = str(payload["request_id"])

    return event


def normalize_event(event):
    """Перетворення CloudEvents у внутрішній формат обробника."""

    # Сумісність із повідомленнями попередньої версії.
    if "specversion" not in event:
        return event

    if event["specversion"] != "1.0":
        raise ValueError("Unsupported CloudEvents version")

    if not isinstance(event.get("data"), dict):
        raise ValueError("Invalid CloudEvents data")

    payload = dict(event["data"])

    if event.get("requestid"):
        payload.setdefault("request_id", event["requestid"])

    return {
        "id": event["id"],
        "type": event["type"],
        "entity_id": event["subject"],
        "entity_version": event["entityversion"],
        "occurred_at": event["time"],
        "payload": payload,
    }
