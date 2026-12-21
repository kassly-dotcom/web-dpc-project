"""О4.3: клієнт зовнішнього контролера машини."""

import os

import httpx


SIMULATOR_URL = os.getenv(
    "SIMULATOR_URL",
    "http://simulator:8000",
)

TIMEOUT_S = float(
    os.getenv("SIMULATOR_TIMEOUT_S", "8")
)


class TemporaryExternalError(RuntimeError):
    """Тимчасова недоступність зовнішньої системи."""


def start_external(payload: dict) -> dict:
    body = {
        key: payload[key]
        for key in (
            "operation_id",
            "cycle_id",
            "machine_id",
            "program",
            "duration_min",
            "price_kopecks",
            "power_w",
        )
    }

    try:
        response = httpx.post(
            f"{SIMULATOR_URL}/start",
            json=body,
            headers={
                "Idempotency-Key": body["operation_id"],
            },
            timeout=TIMEOUT_S,
        )

        response.raise_for_status()
        result = response.json()

    except (httpx.HTTPError, ValueError) as exc:
        raise TemporaryExternalError(str(exc)) from exc

    if result.get("operation_id") != body["operation_id"]:
        raise TemporaryExternalError(
            "Unexpected operation identifier"
        )

    if result.get("outcome") not in {"succeeded", "declined"}:
        raise TemporaryExternalError("Unknown simulator outcome")

    return result
