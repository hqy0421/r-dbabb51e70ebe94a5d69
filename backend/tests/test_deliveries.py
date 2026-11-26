"""The notification outbox: atomic enqueue, per-channel retries, ordering.

Every test drives the same path the scheduler uses after a restart —
``notifications.deliver_due`` — because pending deliveries are rows, not
in-memory state. Webhook HTTP is captured by a mock transport; the mock also
serves the monitor's own /demo target, so no real socket is ever opened.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import timedelta

import httpx
import pytest
from fastapi.testclient import TestClient

from app.core.config import settings
from app.db.base import utcnow
from app.db.session import SessionLocal
from app.models import (
    CheckOutcome,
    DeliveryStatus,
    Incident,
    Monitor,
    NotificationDelivery,
)
from app.schemas.common import utc_iso
from app.services import notifications
from app.services import incidents as incident_engine
from app.services.checker import CheckResult
from app.services.http_client import set_transport, stop_client
from tests.conftest import DEMO_BASE

DOWN = CheckResult(CheckOutcome.DOWN, status_code=500, error="Expected 200, got 500")
UP = CheckResult(CheckOutcome.UP, status_code=200, response_ms=12)


class Wire:
    """A mock transport that answers monitor checks and records webhook posts."""

    def __init__(self) -> None:
        self.posts: list[httpx.Request] = []
        # Webhook path → the status it answers with. Anything else POSTing to
        # a /demo/ path is a webhook too; GETs are monitor checks (500 = down).
        self.behavior: dict[str, int] = {}

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            self.posts.append(request)
            return httpx.Response(self.behavior.get(request.url.path, 200))
        return httpx.Response(500 if "error" in request.url.path else 200)

    def posts_to(self, path: str) -> list[httpx.Request]:
        return [request for request in self.posts if request.url.path == path]


@pytest.fixture
async def wire() -> AsyncIterator[Wire]:
    """Real sends against a mock transport, dry-run off."""
    tap = Wire()
    original = settings.notifications_dry_run
    settings.notifications_dry_run = False
    set_transport(httpx.MockTransport(tap.handler))
    await stop_client()  # rebuild the shared client on the mock transport
    try:
        yield tap
    finally:
        settings.notifications_dry_run = original


def _add_channel(client: TestClient, name: str, path: str) -> dict:
    response = client.post(
        "/api/channels",
        json={"name": name, "type": "webhook", "config": {"url": f"{DEMO_BASE}{path}"}},
    )
    assert response.status_code == 201, response.text
    return response.json()


def _drive(monitor_id: int, result: CheckResult, times: int = 1) -> None:
    """Run record_check directly — no HTTP, no scheduler, just the engine."""
    with SessionLocal() as db:
        monitor = db.get(Monitor, monitor_id)
        for _ in range(times):
            incident_engine.record_check(db, monitor, result)


def _deliveries(kind: str | None = None) -> list[NotificationDelivery]:
    with SessionLocal() as db:
        query = db.query(NotificationDelivery).order_by(NotificationDelivery.id)
        if kind is not None:
            query = query.filter(NotificationDelivery.kind == kind)
        return query.all()


def _make_due(delivery_id: int) -> None:
    with SessionLocal() as db:
        delivery = db.get(NotificationDelivery, delivery_id)
        delivery.next_attempt_at = utcnow() - timedelta(seconds=1)
        db.commit()


def _open_incident(client: TestClient, make_monitor, name: str = "API") -> dict:
    monitor = make_monitor("/demo/error", failure_threshold=1, name=name)
    _drive(monitor["id"], DOWN)
    return monitor


def test_opening_an_incident_queues_one_delivery_per_channel_atomically(
    auth_client: TestClient, make_monitor
) -> None:
    """The accepted transition and its pending notifications are one commit."""
    _add_channel(auth_client, "ok", "/demo/hook-ok")
    _add_channel(auth_client, "also-ok", "/demo/hook-also")

    monitor = _open_incident(auth_client, make_monitor)

    rows = _deliveries()
    assert len(rows) == 2
    assert {row.kind for row in rows} == {"down"}
    assert {row.status for row in rows} == {DeliveryStatus.PENDING}
    # The alert is frozen on the row, dedup keys minted once and distinct.
    assert all(row.title == "🔴 API is DOWN" for row in rows)
    assert len({row.dedup_key for row in rows}) == 2

    with SessionLocal() as db:
        incident = db.query(Incident).one()
        assert incident.status == "open"
        assert {row.incident_id for row in incident.deliveries} == {incident.id}
    assert monitor["id"] is not None  # the monitor itself is untouched


def test_resolving_queues_the_recovery_alongside_the_resolution(
    auth_client: TestClient, make_monitor
) -> None:
    _add_channel(auth_client, "ok", "/demo/hook-ok")
    monitor = _open_incident(auth_client, make_monitor)
    _drive(monitor["id"], UP)

    rows = _deliveries()
    assert [row.kind for row in rows] == ["down", "recovered"]
    assert rows[1].status == DeliveryStatus.PENDING
    assert rows[0].dedup_key != rows[1].dedup_key


async def test_a_restart_retries_only_the_channels_that_still_owe_a_delivery(
    auth_client: TestClient, make_monitor, wire: Wire
) -> None:
    """One channel confirms, the other is down: only the latter is retried."""
    _add_channel(auth_client, "works", "/demo/hook-works")
    _add_channel(auth_client, "broken", "/demo/hook-broken")
    wire.behavior["/demo/hook-broken"] = 500
    monitor = _open_incident(auth_client, make_monitor)

    # The first pass — e.g. right before the process died. One side confirms.
    await notifications.deliver_due()
    assert len(wire.posts_to("/demo/hook-works")) == 1
    assert len(wire.posts_to("/demo/hook-broken")) == 1

    rows = {row.channel_id: row for row in _deliveries()}
    by_status = {row.status for row in rows.values()}
    assert by_status == {DeliveryStatus.DELIVERED, DeliveryStatus.PENDING}

    # The process "restarts": a fresh pass finds only the pending row. The
    # confirmed channel must not be sent the alert again.
    wire.behavior["/demo/hook-broken"] = 200  # it recovers
    broken = next(row for row in rows.values() if row.status == DeliveryStatus.PENDING)
    _make_due(broken.id)
    await notifications.deliver_due()

    assert len(wire.posts_to("/demo/hook-works")) == 1  # not resent
    assert len(wire.posts_to("/demo/hook-broken")) == 2  # retried, now through
    assert {row.status for row in _deliveries()} == {DeliveryStatus.DELIVERED}
    assert monitor["id"] is not None


async def test_a_retry_keeps_the_same_delivery_identity_on_the_wire(
    auth_client: TestClient, make_monitor, wire: Wire
) -> None:
    """The receiver can recognise a repeat of a delivery we never saw confirmed."""
    _add_channel(auth_client, "flaky", "/demo/hook-flaky")
    wire.behavior["/demo/hook-flaky"] = 500
    _open_incident(auth_client, make_monitor)

    await notifications.deliver_due()
    wire.behavior["/demo/hook-flaky"] = 200
    _make_due(_deliveries()[0].id)
    await notifications.deliver_due()

    posts = wire.posts_to("/demo/hook-flaky")
    assert len(posts) == 2
    keys = [request.headers["X-PulseWatch-Delivery"] for request in posts]
    assert keys[0] == keys[1]  # stable across the retry
    bodies = [request.content for request in posts]
    assert bodies[0] == bodies[1]  # identical content, too


    assert json.loads(bodies[0])["delivery_id"] == keys[0]


async def test_recovery_never_overtakes_a_pending_outage_on_the_same_channel(
    auth_client: TestClient, make_monitor, wire: Wire
) -> None:
    _add_channel(auth_client, "slow", "/demo/hook-slow")
    wire.behavior["/demo/hook-slow"] = 500  # the channel is down
    monitor = _open_incident(auth_client, make_monitor)

    await notifications.deliver_due()  # the outage alert fails, backs off
    assert len(wire.posts) == 1

    # The monitor recovers while the outage alert is still undelivered.
    _drive(monitor["id"], UP)
    await notifications.deliver_due()
    assert len(wire.posts) == 1  # the all-clear waited

    # The channel comes back; the next pass sends outage first, then recovery.
    wire.behavior["/demo/hook-slow"] = 200
    for row in _deliveries():
        _make_due(row.id)
    await notifications.deliver_due()

    assert len(wire.posts) == 3

    events = [json.loads(request.content)["event"] for request in wire.posts[1:]]
    assert events == ["monitor.down", "monitor.recovered"]
    assert {row.status for row in _deliveries()} == {DeliveryStatus.DELIVERED}


async def test_recovery_goes_out_once_the_outage_alert_is_final(
    auth_client: TestClient, make_monitor, wire: Wire
) -> None:
    """A dead outage alert no longer blocks: it is final, not pending."""
    _add_channel(auth_client, "dead", "/demo/hook-dead")
    wire.behavior["/demo/hook-dead"] = 500
    original = settings.notifications_max_attempts
    settings.notifications_max_attempts = 1
    try:
        monitor = _open_incident(auth_client, make_monitor)
        await notifications.deliver_due()  # one attempt, budget spent
        _drive(monitor["id"], UP)
        wire.behavior["/demo/hook-dead"] = 200
        await notifications.deliver_due()
    finally:
        settings.notifications_max_attempts = original


    events = [json.loads(request.content)["event"] for request in wire.posts]
    assert events == ["monitor.down", "monitor.recovered"]
    rows = _deliveries()
    assert rows[0].status == DeliveryStatus.FAILED
    assert rows[1].status == DeliveryStatus.DELIVERED


async def test_retries_back_off_and_the_final_failure_is_recorded(
    auth_client: TestClient, make_monitor, wire: Wire
) -> None:
    _add_channel(auth_client, "down", "/demo/hook-down")
    wire.behavior["/demo/hook-down"] = 500
    original = settings.notifications_max_attempts
    settings.notifications_max_attempts = 2
    try:
        _open_incident(auth_client, make_monitor)

        await notifications.deliver_due()
        assert len(wire.posts) == 1
        (row,) = _deliveries()
        assert row.attempts == 1
        assert row.status == DeliveryStatus.PENDING
        # Backed off: not due yet, so a pass right now leaves it alone.
        assert utc_iso(row.next_attempt_at) > utc_iso(utcnow())
        await notifications.deliver_due()
        assert len(wire.posts) == 1

        # Due again: the second attempt spends the budget.
        _make_due(row.id)
        await notifications.deliver_due()
        assert len(wire.posts) == 2
        (row,) = _deliveries()
        assert row.attempts == 2
        assert row.status == DeliveryStatus.FAILED
        assert row.last_error == "rejected with 500"

        # Final means final: later passes leave it alone.
        await notifications.deliver_due()
        assert len(wire.posts) == 2

        with SessionLocal() as db:
            incident = db.query(Incident).one()
            kinds = [entry["kind"] for entry in incident.timeline]
            assert "notification_failed" in kinds
            channel_row = db.query(NotificationDelivery).one()
            assert channel_row.delivered_at is None
    finally:
        settings.notifications_max_attempts = original


async def test_a_manual_check_delivers_end_to_end(
    auth_client: TestClient, make_monitor, wire: Wire
) -> None:
    """The "Run check now" button drives the same outbox as the scheduler."""
    _add_channel(auth_client, "ops", "/demo/hook-ops")
    monitor = make_monitor("/demo/error", failure_threshold=1)

    response = auth_client.post(f"/api/monitors/{monitor['id']}/check")
    assert response.status_code == 200, response.text

    posts = wire.posts_to("/demo/hook-ops")
    assert len(posts) == 1

    body = json.loads(posts[0].content)
    assert body["event"] == "monitor.down"
    assert body["delivery_id"]
    (row,) = _deliveries()
    assert row.status == DeliveryStatus.DELIVERED

    with SessionLocal() as db:
        incident = db.query(Incident).one()
        assert incident.timeline[-1]["kind"] == "notified"


def test_a_monitor_without_channels_opens_an_incident_without_deliveries(
    auth_client: TestClient, make_monitor
) -> None:
    _open_incident(auth_client, make_monitor)
    assert _deliveries() == []
    with SessionLocal() as db:
        assert db.query(Incident).count() == 1
