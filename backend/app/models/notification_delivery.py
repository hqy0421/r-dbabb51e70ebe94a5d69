"""One alert, one channel, one row: the delivery outbox.

A row is created in the same transaction as the incident transition it
belongs to, so the two are never lost separately. The scheduler drains the
outbox — right after a transition, on every tick, and therefore also after a
restart — retrying only the channels that have not confirmed yet.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from sqlalchemy import JSON, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin

if TYPE_CHECKING:
    from app.models.incident import Incident
    from app.models.notification_channel import NotificationChannel


class DeliveryStatus(StrEnum):
    PENDING = "pending"      # waiting to be sent or retried
    DELIVERED = "delivered"  # the channel confirmed; never sent again
    FAILED = "failed"        # final result: the retry budget is spent


class NotificationDelivery(Base, TimestampMixin):
    __tablename__ = "notification_deliveries"
    __table_args__ = (
        # One row per alert per channel — the backstop against double enqueue.
        UniqueConstraint("incident_id", "channel_id", "kind", name="uq_delivery_once"),
        Index("ix_deliveries_due", "status", "next_attempt_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    incident_id: Mapped[int] = mapped_column(
        ForeignKey("incidents.id", ondelete="CASCADE"), index=True
    )
    channel_id: Mapped[int] = mapped_column(
        ForeignKey("notification_channels.id", ondelete="CASCADE"), index=True
    )

    kind: Mapped[str] = mapped_column(String(16))  # "down" | "recovered"
    # Stable across every retry: the receiver uses it to recognise a repeat of
    # a delivery whose response never reached us.
    dedup_key: Mapped[str] = mapped_column(String(32))

    status: Mapped[str] = mapped_column(String(16), default=DeliveryStatus.PENDING, index=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(String(255), default=None)
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)

    # The rendered alert, frozen at enqueue time: retries send identical
    # content no matter how the monitor or incident changes afterwards.
    title: Mapped[str] = mapped_column(String(255))
    body: Mapped[str] = mapped_column(Text)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)

    incident: Mapped["Incident"] = relationship(back_populates="deliveries")
    channel: Mapped["NotificationChannel"] = relationship(back_populates="deliveries")
