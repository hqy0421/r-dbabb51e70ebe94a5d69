"""Alert delivery: an outbox with per-channel retries.

One incident transition becomes one ``NotificationDelivery`` row per enabled
channel, written in the same transaction as the transition itself. Every send
goes through :func:`deliver_due`, which the scheduler calls after each
transition, on every tick, and therefore after a restart — so a channel that
was down when the alert first went out is retried later, while a channel that
already confirmed is never sent the same alert twice.

Three details matter more than the loop itself:

* **One commit per delivery.** A confirmed success is durable before the next
  channel is attempted, so a crash can never resend to a channel that worked.
* **A stable delivery key.** The ``dedup_key`` is minted at enqueue time and
  sent on every attempt, so a receiver can recognise a retry of a delivery
  whose response never reached us.
* **Order per channel.** A "recovered" alert is never sent while the "down"
  alert for the same incident is still pending on that channel.

Credentials are decrypted here and nowhere else, and never appear in a log
line or an error message.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

import httpx
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.net import UnsafeTargetError, validate_target
from app.core.security import decrypt_secret
from app.db.base import utcnow
from app.db.session import SessionLocal
from app.models import (
    ChannelType,
    DeliveryStatus,
    Incident,
    Monitor,
    NotificationChannel,
    NotificationDelivery,
)
from app.services.http_client import get_client
from app.services.incidents import format_duration
from app.services.incidents import note as incident_note

logger = logging.getLogger("pulsewatch.notifications")

TELEGRAM_API = "https://api.telegram.org"

# How many deliveries one pass may attempt; the rest wait for the next tick.
DELIVERY_BATCH_SIZE = 100


@dataclass(slots=True)
class Alert:
    kind: str  # "down" | "recovered"
    title: str
    body: str
    payload: dict[str, Any]
    # The outbox row's stable identifier, sent on the wire so the receiver can
    # deduplicate retries. None only for alerts sent outside the outbox (the
    # channel test button).
    delivery_key: str | None = None


def build_alert(monitor: Monitor, incident: Incident, *, recovered: bool) -> Alert:
    """Render an alert.

    Timestamps fall back to "now" because this is also called with an
    in-memory incident — the channel test endpoint builds one that is never
    written, and a None here would crash the very button meant to prove a
    channel works.
    """
    started_at = incident.started_at or utcnow()
    resolved_at = incident.resolved_at or utcnow()
    if recovered:
        downtime = format_duration(incident.duration_seconds)
        return Alert(
            kind="recovered",
            title=f"🟢 {monitor.name} recovered",
            body=(
                f"**Monitor:** {monitor.name}\n"
                f"**URL:** {monitor.url}\n"
                f"**Downtime:** {downtime}\n"
                f"**Recovered:** {resolved_at.isoformat()}"
            ),
            payload={
                "event": "monitor.recovered",
                "monitor": {"id": monitor.id, "name": monitor.name, "url": monitor.url},
                "incident_id": incident.id,
                "downtime_seconds": incident.duration_seconds,
            },
        )
    return Alert(
        kind="down",
        title=f"🔴 {monitor.name} is DOWN",
        body=(
            f"**Monitor:** {monitor.name}\n"
            f"**URL:** {monitor.url}\n"
            f"**Reason:** {incident.reason}\n"
            f"**Failed checks:** {incident.failure_count}\n"
            f"**Detected:** {started_at.isoformat()}"
        ),
        payload={
            "event": "monitor.down",
            "monitor": {"id": monitor.id, "name": monitor.name, "url": monitor.url},
            "incident_id": incident.id,
            "reason": incident.reason,
            "failure_count": incident.failure_count,
        },
    )


# -- the outbox --------------------------------------------------------------
def enqueue_pending(db: Session, monitor: Monitor, incident: Incident, *, recovered: bool) -> int:
    """Queue one pending delivery per enabled channel.

    Called inside the incident engine's transaction: the transition and its
    notifications commit together, so a restart can never find one without
    the other. The alert is rendered now and frozen on the row — retries send
    identical content no matter how the monitor changes afterwards.
    """
    alert = build_alert(monitor, incident, recovered=recovered)
    channels = db.execute(
        select(NotificationChannel).where(
            NotificationChannel.user_id == monitor.user_id,
            NotificationChannel.enabled.is_(True),
        )
    ).scalars().all()

    now = utcnow()
    for channel in channels:
        db.add(
            NotificationDelivery(
                incident_id=incident.id,
                channel_id=channel.id,
                kind=alert.kind,
                dedup_key=uuid4().hex,
                status=DeliveryStatus.PENDING,
                next_attempt_at=now,
                title=alert.title,
                body=alert.body,
                payload=alert.payload,
            )
        )
    return len(channels)


async def deliver_due(*, limit: int = DELIVERY_BATCH_SIZE) -> list[str]:
    """Attempt every delivery that is due. Returns human-readable results.

    This is the only place queued alerts are sent. Passes do not overlap: a
    second caller while one pass is in flight simply waits for the next tick —
    everything due will still be found.
    """
    lock = _delivery_lock()
    if lock.locked():
        logger.debug("Delivery pass already in flight; deferring to the next tick")
        return []
    async with lock:
        now = utcnow()
        results: list[str] = []
        with SessionLocal() as db:
            due = db.execute(
                select(NotificationDelivery)
                .where(
                    NotificationDelivery.status == DeliveryStatus.PENDING,
                    NotificationDelivery.next_attempt_at <= now,
                )
                .order_by(NotificationDelivery.created_at, NotificationDelivery.id)
                .limit(limit)
            ).scalars().all()
            if len(due) == limit:
                logger.info("Delivery batch full (%s); the rest waits for the next pass", limit)
            for delivery in due:
                try:
                    result = await _attempt(db, delivery, now)
                except Exception:  # noqa: BLE001 - one bad row must not stop the pass
                    logger.exception("Delivery %s attempt failed", delivery.id)
                    db.rollback()
                    continue
                if result is not None:
                    results.append(result)
        return results


async def _attempt(db: Session, delivery: NotificationDelivery, now: datetime) -> str | None:
    """One delivery attempt, committed by itself.

    The per-delivery commit is what makes "already confirmed" durable: a
    crash after this commit can never cause a resend to this channel.
    """
    channel = db.get(NotificationChannel, delivery.channel_id)
    if channel is None or not channel.enabled:
        delivery.status = DeliveryStatus.FAILED
        delivery.last_error = "channel disabled or removed"
        db.commit()
        return None

    if delivery.kind == "recovered":
        blocker = db.execute(
            select(NotificationDelivery.id).where(
                NotificationDelivery.incident_id == delivery.incident_id,
                NotificationDelivery.channel_id == delivery.channel_id,
                NotificationDelivery.kind == "down",
                NotificationDelivery.status == DeliveryStatus.PENDING,
            )
        ).first()
        if blocker is not None:
            # The outage alert is still queued on this channel; the all-clear
            # must not overtake it.
            return None

    alert = Alert(
        kind=delivery.kind,
        title=delivery.title,
        body=delivery.body,
        payload=dict(delivery.payload or {}),
        delivery_key=delivery.dedup_key,
    )
    ok, detail = await _send(channel, alert)

    delivery.attempts += 1
    channel.last_used_at = now
    if ok:
        delivery.status = DeliveryStatus.DELIVERED
        delivery.delivered_at = now
        delivery.last_error = None
        channel.delivered_count += 1
        channel.last_error = None
        _note(db, delivery, "notified", f"Alert sent — {channel.name}: {detail}")
    else:
        delivery.last_error = detail[:255]
        channel.failed_count += 1
        channel.last_error = detail[:255]
        if delivery.attempts >= settings.notifications_max_attempts:
            # The budget is spent: a final result, on the row and the timeline.
            delivery.status = DeliveryStatus.FAILED
            _note(
                db,
                delivery,
                "notification_failed",
                f"{channel.name}: gave up after {delivery.attempts} attempts — {detail}",
            )
        else:
            delivery.next_attempt_at = now + timedelta(
                seconds=_retry_delay(delivery.attempts)
            )
    db.commit()
    return f"{channel.name}: {detail}"


def _retry_delay(attempts: int) -> float:
    """Exponential backoff in seconds: base, 2×base, 4×base … capped."""
    return min(
        settings.notifications_retry_base_seconds * 2 ** (attempts - 1),
        settings.notifications_retry_max_seconds,
    )


def _note(db: Session, delivery: NotificationDelivery, kind: str, message: str) -> None:
    incident = db.get(Incident, delivery.incident_id)
    if incident is not None:
        incident_note(incident, kind, message)


# One pass per event loop: the scheduler's loop, its workers and manual checks
# all deliver, and overlapping passes would send the same row twice.
_delivery_locks: dict[int, asyncio.Lock] = {}


def _delivery_lock() -> asyncio.Lock:
    try:
        key = id(asyncio.get_running_loop())
    except RuntimeError:  # no running loop — a sync caller, effectively serial
        key = 0
    return _delivery_locks.setdefault(key, asyncio.Lock())


# -- sending -----------------------------------------------------------------
async def _send(channel: NotificationChannel, alert: Alert) -> tuple[bool, str]:
    if settings.notifications_dry_run:
        # Rendered and recorded, never sent: used by demos and the test suite.
        logger.info("[dry-run] %s → %s: %s", channel.type, channel.name, alert.title)
        return True, "dry-run (not sent)"

    try:
        return await _deliver(channel, alert)
    except UnsafeTargetError as exc:
        return False, str(exc)
    except httpx.HTTPError as exc:
        # The URL may embed a token, so the type is reported, never the URL.
        return False, f"Network error: {type(exc).__name__}"
    except Exception as exc:  # noqa: BLE001 - a broken channel must not stop the engine
        logger.exception("Notification failed for channel %s", channel.id)
        return False, f"Delivery error: {type(exc).__name__}"


async def _deliver(channel: NotificationChannel, alert: Alert) -> tuple[bool, str]:
    client = get_client()
    config = channel.config or {}

    if channel.type == ChannelType.DISCORD:
        url = _secret(config, "webhook_url")
        if not url:
            return False, "No webhook URL configured"
        validate_target(url, require_https=True)
        response = await client.post(
            url,
            json={"content": _tagged(f"{alert.title}\n\n{alert.body}", alert)},
            timeout=10.0,
        )
        return _http_result(response, (200, 204))

    if channel.type == ChannelType.TELEGRAM:
        token = _secret(config, "bot_token")
        chat_id = config.get("chat_id")
        if not token or not chat_id:
            return False, "Bot token or chat ID missing"
        # The token is part of the URL, so the URL itself is a credential and
        # is never logged or returned.
        response = await client.post(
            f"{TELEGRAM_API}/bot{token}/sendMessage",
            json={
                "chat_id": chat_id,
                "text": _tagged(f"{alert.title}\n\n{_plain(alert.body)}", alert),
            },
            timeout=10.0,
        )
        return _http_result(response, (200,))

    if channel.type == ChannelType.WEBHOOK:
        url = _secret(config, "url")
        if not url:
            return False, "No URL configured"
        validate_target(url)
        payload = dict(alert.payload)
        headers = {
            key: str(value) for key, value in (config.get("headers") or {}).items()
        }
        if alert.delivery_key:
            # In the body and in a header: the receiver can deduplicate a
            # retry of a delivery whose response we never saw.
            payload["delivery_id"] = alert.delivery_key
            headers["X-PulseWatch-Delivery"] = alert.delivery_key
        response = await client.post(url, json=payload, headers=headers, timeout=10.0)
        return _http_result(response, tuple(range(200, 300)))

    return False, f"Unknown channel type '{channel.type}'"


def _tagged(text: str, alert: Alert) -> str:
    """Append the stable delivery reference, so the receiver can recognise a
    retry of a delivery whose response never reached us."""
    if alert.delivery_key:
        return f"{text}\n\nref: {alert.delivery_key}"
    return text


def _secret(config: dict[str, Any], key: str) -> str | None:
    value = config.get(key)
    if isinstance(value, dict) and "__enc__" in value:
        return decrypt_secret(value["__enc__"])
    return value if isinstance(value, str) else None


def _http_result(response: httpx.Response, accepted: tuple[int, ...]) -> tuple[bool, str]:
    if response.status_code in accepted:
        return True, f"delivered ({response.status_code})"
    return False, f"rejected with {response.status_code}"


def _plain(markdown: str) -> str:
    return markdown.replace("**", "")
