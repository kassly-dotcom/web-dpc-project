"""Координатор ЛР6 (сервіси coordinator-a і coordinator-b): `python main.py`.

Роль картки C27 - балансувальник потужності поверху; захищений запис - дозвіл старту циклу.

О6.1. Роль через оренду etcd:
  1. оренда (lease) зі строком LEASE_TTL_S (типово 5 с);
  2. ключ ролі /roles/floor-balancer створюється з цією орендою лише тоді, коли його немає -
     одна транзакція etcd (compare CREATE == 0, put з lease);
  3. оренда продовжується кожні LEASE_TTL_S / 3 с в окремому потоці; щойно продовження не вдалося
     вчасно або оренда вже минула, координатор вважає роль втраченою й не пише нових дозволів;
  4. без ролі координатор стежить за ключем (watch) і пробує ще раз, коли ключ зникає.
О6.2. Покоління - create_revision ключа ролі (ревізія etcd, монотонна в кластері). Новий власник
  реєструє його на ресурсі (POST /v1/coordinator/generations) і передає з кожним дозволом
  (POST /v1/permits). Перевіряє покоління ресурс, а не координатор: локальна перевірка ролі перед
  записом лишається, але між нею й записом процес може стати на паузу.
О6.3. Пауза: docker compose pause coordinator-a; sleep 9; docker compose unpause coordinator-a.
  Керована затримка hold_before_permit (файл /faults/hold_before_permit, FAULTS=on) утримує вже
  ухвалене рішення HOLD_S с перед записом - щоб пауза гарантовано припала на проміжок між
  перевіркою ролі й записом дозволу.

Робота власника: кожні STEP_S с читає цикли, що чекають на дозвіл (у порядку початку слоту), і
бюджет поверхів (ліміт мінус уже дозволене), бере перший цикл, що вміщується в бюджет свого
поверху, підтверджує команду контролеру машини (CONTROLLER_MIN_MS..CONTROLLER_MAX_MS) і пише
дозвіл зі своїм поколінням. Відхилення через покоління означає, що роль уже в іншого: координатор
одразу складає роль і знову стежить за ключем.
"""

import json
import os
import random
import signal
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from etcd import Etcd, b64

INSTANCE = os.environ.get("INSTANCE", "coordinator")
ETCD_URL = os.environ.get("ETCD_URL", "http://localhost:2379")
API_URL = os.environ.get("API_URL", "http://localhost:8000").rstrip("/")
API_TOKEN = os.environ.get("API_TOKEN", "dev-token")
LEASE_TTL_S = int(os.environ.get("LEASE_TTL_S", "5"))
ROLE_KEY = os.environ.get("ROLE_KEY", "/roles/floor-balancer")
STEP_S = float(os.environ.get("STEP_S", "0.5"))
CONTROLLER_MIN_MS = int(os.environ.get("CONTROLLER_MIN_MS", "200"))
CONTROLLER_MAX_MS = int(os.environ.get("CONTROLLER_MAX_MS", "700"))
HOLD_S = float(os.environ.get("HOLD_S", "3"))
FAULTS = os.environ.get("FAULTS", "off") == "on"
FAULT_DIR = os.environ.get("FAULT_DIR", "/faults")

FENCED = {"stale-generation", "unregistered-generation", "no-registered-generation"}

stop = threading.Event()


def log(event: str, **fields: object) -> None:
    line = {"time": datetime.now(UTC).isoformat(timespec="milliseconds"), "instance": INSTANCE, "event": event}
    sys.stdout.write(json.dumps({**line, **fields}, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def api(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    """Запит до ресурсу; (статус, тіло). Помилки мережі - OSError нагору."""
    request = urllib.request.Request(
        API_URL + path, method=method, data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {API_TOKEN}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as reply:
            return reply.status, json.loads(reply.read() or b"{}")
    except urllib.error.HTTPError as exc:
        try:
            return exc.code, json.loads(exc.read() or b"{}")
        except ValueError:
            return exc.code, {}


def hold(place: str) -> None:
    """Керована затримка (протокол /faults): файл забирається видаленням, тож спрацьовує один раз."""
    if not FAULTS:
        return
    try:
        (Path(FAULT_DIR) / place).unlink()
    except FileNotFoundError:
        return
    log("fault.hit", place=place, hold_s=HOLD_S)
    time.sleep(HOLD_S)


class Role:
    """Роль цього координатора: оренда, покоління й ознака «я власник», яку скидає потік продовження."""

    def __init__(self, client: Etcd) -> None:
        self.client = client
        self.lease: str | None = None
        self.generation: int | None = None
        self.owned = threading.Event()
        self.keeper: threading.Thread | None = None

    def campaign(self) -> bool:
        """Одна спроба взяти роль: ключ створюється з орендою лише тоді, коли його немає."""
        lease = self.client.grant(LEASE_TTL_S)
        reply = self.client.txn(
            compare=[{"key": b64(ROLE_KEY), "target": "CREATE", "create_revision": "0", "result": "EQUAL"}],
            success=[{"request_put": {"key": b64(ROLE_KEY), "value": b64(INSTANCE), "lease": lease}}],
            failure=[{"request_range": {"key": b64(ROLE_KEY)}}],
        )
        if not reply.get("succeeded"):
            self.client.revoke(lease)
            return False

        # ключ створено цією транзакцією, тож його create_revision - ревізія транзакції
        self.lease, self.generation = lease, int(reply["header"]["revision"])
        self.owned.set()
        self.keeper = threading.Thread(target=self._keep, args=(lease,), daemon=True)
        self.keeper.start()
        return True

    def _keep(self, lease: str) -> None:
        """Продовження оренди кожні TTL/3. Роль втрачено, якщо оренда вже минула (TTL 0) або від
        останнього вдалого продовження минуло TTL - тоді ключ ролі міг уже зникнути."""
        last_ok = time.monotonic()
        while self.owned.is_set() and self.lease == lease and not stop.is_set():
            time.sleep(LEASE_TTL_S / 3)
            try:
                ttl = self.client.keepalive(lease)
            except OSError as exc:
                if time.monotonic() - last_ok >= LEASE_TTL_S:
                    self.lose("keepalive-failed", error=str(exc))
                continue
            if ttl <= 0:
                self.lose("lease-expired", since_last_renew_s=round(time.monotonic() - last_ok, 3))
                return
            last_ok = time.monotonic()

    def lose(self, reason: str, **fields: object) -> None:
        if self.owned.is_set():
            self.owned.clear()
            log("role.lost", generation=self.generation, reason=reason, **fields)

    def resign(self, reason: str) -> None:
        """Скласти роль: відкликати оренду, щоб ключ зник одразу (а не через TTL)."""
        lease = self.lease
        self.lose(reason)
        self.lease = None
        if lease:
            try:
                self.client.revoke(lease)
            except OSError:
                pass

    def wait_for_free_role(self) -> None:
        """Чекати, поки ключ ролі зникне. watch починається з ревізії після останньої зміни ключа, тож
        видалення між get і watch не губиться; короткий тайм-аут - щоб помітити й зупинку процесу."""
        current = self.client.get(ROLE_KEY)
        if current is None:
            return
        try:
            for event in self.client.watch(ROLE_KEY, timeout_s=1, start_revision=current["mod_revision"] + 1):
                if event["type"] == "DELETE" or stop.is_set():
                    return
        except OSError:  # тайм-аут читання потоку (подій не було) - перевіримо ключ знову
            return


def register(role: Role) -> bool:
    """О6.2: зареєструвати покоління на ресурсі; поки ресурс недоступний - повторювати, доки є роль."""
    while role.owned.is_set() and not stop.is_set():
        try:
            status, body = api("POST", "/v1/coordinator/generations",
                               {"owner": INSTANCE, "generation": role.generation})
        except OSError as exc:
            log("generation.register_retry", generation=role.generation, error=str(exc))
            time.sleep(0.5)
            continue
        if status in (200, 201):
            log("generation.registered", generation=role.generation, previous=body.get("previous_generation"))
            return True
        log("generation.register_rejected", generation=role.generation, status=status,
            reason=body.get("type", "").rsplit("/", 1)[-1], current=body.get("current_generation"))
        return False
    return False


def work_step(role: Role) -> None:
    """Один крок балансувальника: вибрати цикл, що вміщується в бюджет поверху, і дати дозвіл."""
    try:
        status, data = api("GET", "/v1/permit-requests?state=waiting")
    except OSError as exc:
        log("resource.unreachable", error=str(exc))
        time.sleep(STEP_S)
        return
    if status != 200:
        time.sleep(STEP_S)
        return

    free = {f["floor_id"]: f["free_w"] for f in data["floors"]}
    choice = next((r for r in data["requests"] if r["power_w"] <= free.get(r["floor_id"], 0)), None)
    if choice is None:
        time.sleep(STEP_S)
        return

    log("permit.decided", generation=role.generation, cycle_id=choice["cycle_id"], floor_id=choice["floor_id"],
        power_w=choice["power_w"], free_w=free[choice["floor_id"]])
    if not role.owned.is_set():  # локальна перевірка: роль уже втрачено - нічого не пишемо
        log("permit.skipped", cycle_id=choice["cycle_id"], reason="role-lost")
        return

    # команда контролеру машини (повільний виклик) і керована затримка перед записом дозволу
    time.sleep(random.uniform(CONTROLLER_MIN_MS, CONTROLLER_MAX_MS) / 1000)
    hold("hold_before_permit")

    try:
        status, body = api("POST", "/v1/permits",
                           {"cycle_id": choice["cycle_id"], "owner": INSTANCE, "generation": role.generation})
    except OSError as exc:
        log("permit.unknown", cycle_id=choice["cycle_id"], error=str(exc))  # повтор безпечний: той самий дозвіл
        return
    reason = body.get("type", "").rsplit("/", 1)[-1]
    if status in (200, 201):
        log("permit.granted", generation=role.generation, cycle_id=choice["cycle_id"], seq=body.get("seq"),
            repeated=body.get("repeated", False))
    elif status == 409 and reason in FENCED:
        log("permit.fenced", generation=role.generation, cycle_id=choice["cycle_id"], reason=reason,
            current=body.get("current_generation"), seq=body.get("seq"))
        role.resign("fenced-by-resource")
    else:
        log("permit.rejected", generation=role.generation, cycle_id=choice["cycle_id"], status=status, reason=reason)


def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    client = Etcd(ETCD_URL)
    while not stop.is_set():
        try:
            client.get("/health-probe")
            break
        except OSError:
            time.sleep(1)

    role = Role(client)
    log("coordinator.started", lease_ttl_s=LEASE_TTL_S, key=ROLE_KEY)
    waiting_since = time.monotonic()

    while not stop.is_set():
        try:
            if not role.owned.is_set():
                role.wait_for_free_role()
                if stop.is_set() or not role.campaign():
                    continue
                log("role.acquired", generation=role.generation, lease=role.lease,
                    waited_s=round(time.monotonic() - waiting_since, 3))
                if not register(role):
                    role.resign("generation-not-registered")
                    time.sleep(1)
                continue
            work_step(role)
            if not role.owned.is_set():
                waiting_since = time.monotonic()
        except OSError as exc:  # etcd недоступний: без ролі нічого не пишемо, пробуємо знову
            log("etcd.unreachable", error=str(exc))
            time.sleep(1)

    if role.owned.is_set():
        role.resign("shutdown")  # штатна зупинка: ключ зникає одразу, інший координатор бере роль
    log("coordinator.stopped")


if __name__ == "__main__":
    main()
