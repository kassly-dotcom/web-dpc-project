"""О1.5. Позначки часу: порядок, перша видача, перцентилі з названим інтервалом."""

import time

import pytest

from app import timing


@pytest.fixture(autouse=True)
def clean():
    timing.reset()
    yield
    timing.reset()


def test_no_delivery_mark_before_result_is_final():
    timing.received("1")
    timing.started("1")
    assert timing.delivered("1") is False  # ще обробляється - позначки видачі немає
    assert timing.stages("1")["delivery_wait_ms"] is None


def test_only_first_read_is_delivery():
    timing.received("1")
    timing.started("1")
    timing.finished("1")
    time.sleep(0.02)
    assert timing.delivered("1") is True
    first = timing.stages("1")["delivery_wait_ms"]
    assert first >= 15
    time.sleep(0.02)
    assert timing.delivered("1") is False  # повторний GET не переставляє позначку
    assert timing.stages("1")["delivery_wait_ms"] == first


def test_marks_order_and_intervals():
    timing.received("7")
    time.sleep(0.01)
    timing.started("7")
    time.sleep(0.02)
    timing.finished("7")
    timing.delivered("7")
    s = timing.stages("7")
    assert s["queue_wait_ms"] >= 8 and s["processing_ms"] >= 18
    assert s["service_ms"] == pytest.approx(s["queue_wait_ms"] + s["processing_ms"], abs=0.3)
    assert timing.order_errors == 0


def test_unknown_request_after_restart():
    assert timing.known("42") is False
    assert timing.delivered("42") is False
    assert timing.stages("42") == dict.fromkeys(timing.STAGES)


def test_summary_names_interval_and_sample():
    for n in range(20):
        timing.received(str(n))
        timing.started(str(n))
        timing.finished(str(n))
    summary = timing.summary()
    assert "last" in summary["sample"]
    assert summary["queue_wait_ms"]["interval"] == "received -> started"
    assert summary["processing_ms"]["count"] == 20
    assert summary["delivery_wait_ms"]["count"] == 0  # нічого ще не прочитано
    assert summary["service_ms"]["p50"] is not None
