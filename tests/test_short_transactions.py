import asyncio
import secrets
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import httpx
import pytest
from pydantic import SecretStr
from sqlalchemy import delete, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import QueuePool

from app.config import Settings
from app.domain import RemoteStream
from app.keitaro import Keitaro
from app.main import create_app
from app.models import Campaign, Operation, Stream
from tests.conftest import Tracker

JSON = dict[str, Any]


def _checked_out(engine: AsyncEngine) -> int:
    assert isinstance(engine.pool, QueuePool)
    return engine.pool.checkedout()


class ObservingKeitaro(Keitaro):
    """Keitaro gateway subclass that inspects DB pool and pg_locks during every HTTP call."""

    def __init__(
        self,
        settings: Settings,
        transport: httpx.AsyncBaseTransport,
        observer_engine: AsyncEngine,
    ) -> None:
        super().__init__(settings, transport=transport)
        self.app_engine: AsyncEngine | None = None
        self.observer_engine = observer_engine
        self.observations: list[tuple[str, str, int, int]] = []

    async def _record(self, method_name: str, detail: str) -> None:
        assert self.app_engine is not None
        checked_out = _checked_out(self.app_engine)
        async with self.observer_engine.connect() as conn:
            row_locks = await conn.scalar(
                text(
                    """
                    SELECT count(*)
                    FROM pg_locks l
                    JOIN pg_stat_activity a ON a.pid = l.pid
                    WHERE a.datname = current_database()
                      AND a.pid <> pg_backend_pid()
                      AND (
                          l.locktype = 'tuple'
                          OR (
                              l.locktype = 'relation'
                              AND l.mode IN ('RowExclusiveLock', 'RowShareLock')
                              AND l.relation::regclass::text IN ('campaigns', 'streams', 'operations')
                          )
                      )
                    """
                )
            )
        self.observations.append((method_name, detail, checked_out, int(row_locks or 0)))

    async def request(self, method: str, path: str, **kwargs: Any) -> Any:
        await self._record("request", f"{method} {path}")
        return await super().request(method, path, **kwargs)

    async def streams(self, campaign_id: int) -> list[RemoteStream]:
        await self._record("streams", f"campaign={campaign_id}")
        return await super().streams(campaign_id)

    async def stream(self, stream_id: int) -> RemoteStream:
        await self._record("stream", f"stream={stream_id}")
        return await super().stream(stream_id)


@asynccontextmanager
async def _test_app_client(
    test_database: str,
    gateway: Keitaro,
) -> AsyncIterator[tuple[httpx.AsyncClient, AsyncEngine]]:
    settings = Settings().model_copy(
        update={
            "database_url": SecretStr(test_database),
            "keitaro_base_url": "https://keitaro.example",
            "keitaro_api_key": SecretStr(secrets.token_urlsafe(32)),
            "app_token": SecretStr(secrets.token_urlsafe(32)),
            "campaign_prefix": "test_skudarnov_",
        }
    )
    app = create_app(settings, gateway)
    engine: AsyncEngine = app.state.engine
    if isinstance(gateway, ObservingKeitaro):
        gateway.app_engine = engine
    async with app.router.lifespan_context(app):
        async with app.state.factory.begin() as session:
            for model in [Operation, Stream, Campaign]:
                await session.execute(delete(model))
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app),
            base_url="http://testserver",
            headers={"Authorization": f"Bearer {settings.app_token.get_secret_value()}"},
        ) as test_client:
            yield test_client, engine


def _settings_for(test_database: str) -> Settings:
    return Settings().model_copy(
        update={
            "database_url": SecretStr(test_database),
            "keitaro_base_url": "https://keitaro.example",
            "keitaro_api_key": SecretStr(secrets.token_urlsafe(32)),
            "app_token": SecretStr(secrets.token_urlsafe(32)),
            "campaign_prefix": "test_skudarnov_",
        }
    )


async def test_no_db_connection_or_row_lock_held_across_keitaro_calls(
    test_database: str,
) -> None:
    tracker = Tracker()
    observer_engine = create_async_engine(test_database, pool_pre_ping=True)
    gateway = ObservingKeitaro(
        _settings_for(test_database),
        transport=httpx.MockTransport(tracker.handle),
        observer_engine=observer_engine,
    )
    try:
        async with _test_app_client(test_database, gateway) as (client, _engine):
            # 1. fetch (sync_campaign)
            fetched = await client.post(
                "/api/v1/campaigns/101/fetch", headers={"Idempotency-Key": str(uuid4())}
            )
            assert fetched.status_code == 200, fetched.text
            stream = fetched.json()["streams"][1]

            # 2. edit: add (calls GET offers/{offer_id})
            added = await client.patch(
                "/api/v1/streams/502/offers",
                json={"revision": stream["revision"], "action": "add", "offer_id": 14},
                headers={"Idempotency-Key": str(uuid4())},
            )
            assert added.status_code == 200, added.text

            # 3. edit: remove + restore (restore calls GET offers/{offer_id})
            removed = await client.patch(
                "/api/v1/streams/502/offers",
                json={"revision": added.json()["revision"], "action": "remove", "offer_id": 12},
                headers={"Idempotency-Key": str(uuid4())},
            )
            assert removed.status_code == 200, removed.text
            restored = await client.patch(
                "/api/v1/streams/502/offers",
                json={"revision": removed.json()["revision"], "action": "restore", "offer_id": 12},
                headers={"Idempotency-Key": str(uuid4())},
            )
            assert restored.status_code == 200, restored.text

            # 4. push (publish)
            pushed = await client.post(
                "/api/v1/streams/502/push",
                json={"revision": restored.json()["revision"]},
                headers={"Idempotency-Key": str(uuid4())},
            )
            assert pushed.status_code == 200, pushed.text

            # 5. create_campaign (including final sync)
            created = await client.post(
                "/api/v1/campaigns",
                json={
                    "name": "short_tx_sample",
                    "country": "AU",
                    "offer_id": 11,
                    "domain_id": 1,
                    "group_id": 1,
                    "traffic_source_id": 1,
                },
                headers={"Idempotency-Key": str(uuid4())},
            )
            assert created.status_code == 201, created.text
    finally:
        await observer_engine.dispose()

    observed_methods = {method for method, _, _, _ in gateway.observations}
    assert {"request", "stream", "streams"} <= observed_methods
    violations = [obs for obs in gateway.observations if obs[2] != 0 or obs[3] != 0]
    assert not violations, f"DB connection or row lock held during Keitaro call: {violations}"


@pytest.mark.parametrize("mode", ["fetch", "push"])
async def test_benchmark_local_endpoints_stay_fast_under_20_slow_requests(
    test_database: str, mode: str
) -> None:
    tracker = Tracker()
    for cid in range(201, 221):
        tracker.campaigns[cid] = {"id": cid, "name": f"test_skudarnov_c{cid}", "state": "active"}
        tracker.streams[1000 + cid] = {
            "id": 1000 + cid,
            "campaign_id": cid,
            "name": "Offers",
            "schema": "landings",
            "offers": [
                {"offer_id": 11, "share": 50, "state": "active"},
                {"offer_id": 12, "share": 50, "state": "active"},
            ],
        }

    delay_active = False
    in_flight = 0
    all_in_flight = asyncio.Event()
    original_handle = tracker.handle

    async def slow_handle(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight
        path = request.url.path.removeprefix("/admin_api/v1/")
        should_delay = delay_active and (
            (mode == "fetch" and request.method == "GET" and path.startswith("campaigns/2"))
            or (mode == "push" and request.method == "PUT" and path.startswith("streams/12"))
        )
        if should_delay:
            in_flight += 1
            if in_flight >= 20:
                all_in_flight.set()
            await asyncio.sleep(2.0)
            in_flight -= 1
        return await original_handle(request)

    gateway = Keitaro(_settings_for(test_database), transport=httpx.MockTransport(slow_handle))
    async with _test_app_client(test_database, gateway) as (client, engine):
        # Seed campaign 101 and leave stream 502 with a local draft for cancel.
        seeded = await client.post(
            "/api/v1/campaigns/101/fetch", headers={"Idempotency-Key": str(uuid4())}
        )
        assert seeded.status_code == 200
        draft = await client.patch(
            "/api/v1/streams/502/offers",
            json={
                "revision": seeded.json()["streams"][1]["revision"],
                "action": "remove",
                "offer_id": 12,
            },
            headers={"Idempotency-Key": str(uuid4())},
        )
        assert draft.status_code == 200
        draft_rev = draft.json()["revision"]

        slow_revisions: dict[int, int] = {}
        if mode == "push":
            for cid in range(201, 221):
                f_resp = await client.post(
                    f"/api/v1/campaigns/{cid}/fetch", headers={"Idempotency-Key": str(uuid4())}
                )
                assert f_resp.status_code == 200
                sid = 1000 + cid
                e_resp = await client.patch(
                    f"/api/v1/streams/{sid}/offers",
                    json={
                        "revision": f_resp.json()["streams"][0]["revision"],
                        "action": "remove",
                        "offer_id": 12,
                    },
                    headers={"Idempotency-Key": str(uuid4())},
                )
                assert e_resp.status_code == 200
                slow_revisions[sid] = e_resp.json()["revision"]

        delay_active = True
        if mode == "fetch":
            slow_tasks = [
                asyncio.create_task(
                    client.post(
                        f"/api/v1/campaigns/{cid}/fetch",
                        headers={"Idempotency-Key": str(uuid4())},
                    )
                )
                for cid in range(201, 221)
            ]
        else:
            slow_tasks = [
                asyncio.create_task(
                    client.post(
                        f"/api/v1/streams/{sid}/push",
                        json={"revision": rev},
                        headers={"Idempotency-Key": str(uuid4())},
                    )
                )
                for sid, rev in slow_revisions.items()
            ]

        await asyncio.wait_for(all_in_flight.wait(), timeout=5.0)
        await asyncio.sleep(0.05)

        checked_out = _checked_out(engine)
        assert checked_out == 0

        t0 = time.perf_counter()
        read_resp = await client.get("/api/v1/campaigns/101")
        read_ms = (time.perf_counter() - t0) * 1000

        t1 = time.perf_counter()
        cancel_resp = await client.post(
            "/api/v1/streams/502/cancel",
            json={"revision": draft_rev},
            headers={"Idempotency-Key": str(uuid4())},
        )
        cancel_ms = (time.perf_counter() - t1) * 1000

        assert read_resp.status_code == 200
        assert cancel_resp.status_code == 200
        assert read_ms < 50.0, f"read_campaign took {read_ms:.1f}ms during 20 slow {mode} calls"
        assert cancel_ms < 50.0, f"cancel took {cancel_ms:.1f}ms during 20 slow {mode} calls"

        slow_responses = await asyncio.gather(*slow_tasks)
        assert all(resp.status_code == 200 for resp in slow_responses)


async def test_concurrent_pushes_to_same_stream_do_not_race_on_keitaro_put(
    test_database: str,
) -> None:
    tracker = Tracker()
    original_handle = tracker.handle

    async def delayed_put(request: httpx.Request) -> httpx.Response:
        if request.method == "PUT" and request.url.path.endswith("/streams/502"):
            await asyncio.sleep(0.05)
        return await original_handle(request)

    gateway = Keitaro(_settings_for(test_database), transport=httpx.MockTransport(delayed_put))
    async with _test_app_client(test_database, gateway) as (client, _engine):
        fetched = await client.post(
            "/api/v1/campaigns/101/fetch", headers={"Idempotency-Key": str(uuid4())}
        )
        assert fetched.status_code == 200
        draft = await client.patch(
            "/api/v1/streams/502/offers",
            json={
                "revision": fetched.json()["streams"][1]["revision"],
                "action": "remove",
                "offer_id": 12,
            },
            headers={"Idempotency-Key": str(uuid4())},
        )
        assert draft.status_code == 200
        rev = draft.json()["revision"]

        one, two = await asyncio.gather(
            client.post(
                "/api/v1/streams/502/push",
                json={"revision": rev},
                headers={"Idempotency-Key": str(uuid4())},
            ),
            client.post(
                "/api/v1/streams/502/push",
                json={"revision": rev},
                headers={"Idempotency-Key": str(uuid4())},
            ),
        )
        assert sorted([one.status_code, two.status_code]) == [200, 409]
        assert sum(method == "PUT" for method, _, _ in tracker.calls) == 1


async def test_concurrent_replay_with_mismatched_payload_returns_409(
    test_database: str,
) -> None:
    tracker = Tracker()
    in_flight = asyncio.Event()
    release = asyncio.Event()
    original_handle = tracker.handle

    async def gated_offer(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/offers/14"):
            in_flight.set()
            await release.wait()
        return await original_handle(request)

    gateway = Keitaro(_settings_for(test_database), transport=httpx.MockTransport(gated_offer))
    async with _test_app_client(test_database, gateway) as (client, _engine):
        fetched = await client.post(
            "/api/v1/campaigns/101/fetch", headers={"Idempotency-Key": str(uuid4())}
        )
        rev = fetched.json()["streams"][1]["revision"]
        key = str(uuid4())

        first = asyncio.create_task(
            client.patch(
                "/api/v1/streams/502/offers",
                json={"revision": rev, "action": "add", "offer_id": 14},
                headers={"Idempotency-Key": key},
            )
        )
        await asyncio.wait_for(in_flight.wait(), timeout=2.0)
        conflict = await client.patch(
            "/api/v1/streams/502/offers",
            json={"revision": rev, "action": "remove", "offer_id": 11},
            headers={"Idempotency-Key": key},
        )
        release.set()
        first_resp = await first
        assert first_resp.status_code == 200
        assert conflict.status_code == 409
        assert conflict.json()["detail"] == "Idempotency-Key уже использован для другого запроса."


async def test_discard_during_slow_edit_causes_phase3_revision_conflict(
    test_database: str,
) -> None:
    tracker = Tracker()
    in_flight = asyncio.Event()
    release = asyncio.Event()
    original_handle = tracker.handle

    async def gated_offer(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/offers/14"):
            in_flight.set()
            await release.wait()
        return await original_handle(request)

    gateway = Keitaro(_settings_for(test_database), transport=httpx.MockTransport(gated_offer))
    async with _test_app_client(test_database, gateway) as (client, _engine):
        fetched = await client.post(
            "/api/v1/campaigns/101/fetch", headers={"Idempotency-Key": str(uuid4())}
        )
        # First create a draft so cancel will mutate and bump revision.
        draft = await client.patch(
            "/api/v1/streams/502/offers",
            json={
                "revision": fetched.json()["streams"][1]["revision"],
                "action": "remove",
                "offer_id": 12,
            },
            headers={"Idempotency-Key": str(uuid4())},
        )
        rev = draft.json()["revision"]

        slow_edit = asyncio.create_task(
            client.patch(
                "/api/v1/streams/502/offers",
                json={"revision": rev, "action": "add", "offer_id": 14},
                headers={"Idempotency-Key": str(uuid4())},
            )
        )
        await asyncio.wait_for(in_flight.wait(), timeout=2.0)

        cancelled = await client.post(
            "/api/v1/streams/502/cancel",
            json={"revision": rev},
            headers={"Idempotency-Key": str(uuid4())},
        )
        assert cancelled.status_code == 200
        assert not cancelled.json()["dirty"]

        release.set()
        edit_resp = await slow_edit
        assert edit_resp.status_code == 409

        refreshed = (await client.get("/api/v1/campaigns/101")).json()["streams"][1]
        assert not refreshed["dirty"]
        assert all(o["offer_id"] != 14 for o in refreshed["offers"])
