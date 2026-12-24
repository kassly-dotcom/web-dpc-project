"""Settings from environment variables: one image runs api, ray-head, ray-worker and coordinators."""

import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


INSTANCE = os.environ.get("INSTANCE", "api")

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://app:app@localhost:5432/app")
POOL_MIN = _int("POOL_MIN", 1)
POOL_SIZE = _int("POOL_SIZE", 10)
POOL_TIMEOUT_S = _float("POOL_TIMEOUT_S", 2.0)
STATEMENT_TIMEOUT_MS = _int("STATEMENT_TIMEOUT_MS", 5000)

API_TOKEN = os.environ.get("API_TOKEN", "dev-token")
CLIENT_ORIGIN = os.environ.get("CLIENT_ORIGIN", "http://localhost:8083")

RAY_ADDRESS = os.environ.get("RAY_ADDRESS", "ray://localhost:10001")
RUNNER_URL = os.environ.get("RUNNER_URL", "http://localhost:8000")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9095")
EVENTS_TOPIC = os.environ.get("EVENTS_TOPIC", "machine-telemetry")  # lab 5, card C27
PANEL_DATA_DIR = os.environ.get("PANEL_DATA_DIR", "/data/lr5")  # lab 5: results of panel_batch.py
ETCD_URL = os.environ.get("ETCD_URL", "http://localhost:2379")

# experiment modes: what each value changes is yours to write
QUEUE_CAPACITY = _int("QUEUE_CAPACITY", 50)
WORKERS = _int("WORKERS", 4)
RETRY_AFTER_S = _int("RETRY_AFTER_S", 1)  # O1.2: Retry-After of 429
PAYMENT_MIN_MS = _int("PAYMENT_MIN_MS", 200)  # O1.3: the slow call of card C27 - payment, 200-700 ms
PAYMENT_MAX_MS = _int("PAYMENT_MAX_MS", 700)
PAYMENT_FAIL_RATE = _float("PAYMENT_FAIL_RATE", 0.0)  # O1.3: share of failed payments (state failed)
RESOURCE_MODE = os.environ.get("RESOURCE_MODE", "locked")  # locked | unprotected (O1.4)
EXECUTION = os.environ.get("EXECUTION", "local")  # local | ray (lab 3)
IN_FLIGHT_LIMIT = _int("IN_FLIGHT_LIMIT", 8)  # O3.2
RECEIVER_DELAY_MS = _int("RECEIVER_DELAY_MS", 0)  # D3.4
FENCING = os.environ.get("FENCING", "on") == "on"  # O6.3

# lab 2: P(t) = P0 + P1 sin^2(pi t / 16) of card C27 in kW, the tolerance of O2.1 and the limits of POST /v1/compute
COMPUTE_P0_KW = _float("COMPUTE_P0_KW", 3.0)
COMPUTE_P1_KW = _float("COMPUTE_P1_KW", 9.0)
COMPUTE_TOLERANCE = _float("COMPUTE_TOLERANCE", 1e-6)  # relative error against the antiderivative
COMPUTE_MAX_N = _int("COMPUTE_MAX_N", 200_000_000)
COMPUTE_MAX_WORKERS = _int("COMPUTE_MAX_WORKERS", 8)
COMPUTE_MAX_PARTS = _int("COMPUTE_MAX_PARTS", 256)
COMPUTE_PORTION = _int("COMPUTE_PORTION", 100_000)  # points between cancel checks in mode local (D2.6)
COMPUTE_START_METHOD = os.environ.get("COMPUTE_START_METHOD", "forkserver")  # forkserver | spawn | fork
COMPUTE_JOBS_KEPT = _int("COMPUTE_JOBS_KEPT", 100)  # finished jobs kept in memory for GET /v1/compute/{id}

PROBLEM_BASE = os.environ.get("PROBLEM_BASE", "https://example.edu/problems/")

FAULTS = os.environ.get("FAULTS", "off") == "on"
FAULT_DIR = os.environ.get("FAULT_DIR", "/faults")
