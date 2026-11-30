"""C27. Сценарій навантаження для О1.3/О1.5: Web просить дозвіл на запуск циклу й чекає результату.

Кожен запуск сценарію: POST /v1/cycle-starts (202 або 429), далі опитування GET /v1/cycle-starts/{id}
до кінцевого стану. Перший GET із кінцевим станом - це «видача» (позначка delivered, О1.5).
cycle_id = run * 1_000_000 + номер запуску, тож повторний дослід із іншим --set run=... не
перетинається з попереднім. Поверх 3 - тестовий з великим лімітом (усі запуски done),
поверх 2 - малий ліміт (після двох запусків - rejected).

З кореня проєкту (сервіс api запущено через docker compose):

    uv run --no-project --python 3.14 python tools/workload/run.py tools/workload/cycle_starts.py \\
        --base api=http://localhost:8000 --env token=API_TOKEN --set run=1 --set floor_id=3 \\
        --duration 30 --rate 10 --concurrency 20 --out runs/o15-run1
"""


def validate(bases, settings):
    if "api" not in bases or not settings.get("token") or not settings.get("run"):
        raise ValueError("supply --base api=..., --env token=..., --set run=N")


def scenario(ctx):
    headers = {"Authorization": f"Bearer {ctx.settings['token']}"}
    cycle_id = int(ctx.settings["run"]) * 1_000_000 + ctx.index
    floor_id = ctx.settings.get("floor_id", "3")

    accepted = ctx.request(
        "POST",
        "/v1/cycle-starts",
        body={
            "cycle_id": str(cycle_id),
            "machine_id": str(1 + ctx.index % 10),
            "floor_id": str(floor_id),
            "power_w": 2000,
        },
        headers=headers,
        expected=(202, 429),
        label="submit",
    )
    if accepted.status == 429:
        ctx.check("retry-after" in accepted.headers)
        return

    final = ctx.poll(
        f"/v1/cycle-starts/{accepted.json()['id']}",
        lambda response: response.json()["state"] in {"done", "rejected", "failed"},
        interval=float(ctx.settings.get("poll_s", "0.2")),
        headers=headers,
        label="state",
    )
    ctx.check(final.json()["state"] != "failed")
