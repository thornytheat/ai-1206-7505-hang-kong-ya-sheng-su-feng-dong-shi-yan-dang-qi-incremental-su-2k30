from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable

from .contracts import (
    AbortRollbackReceipt,
    BalanceAbortOrder,
    SlotWindowView,
    TombstoneEntry,
    WindowConflictCheck,
    compute_tombstone_digest,
)


def parse_utc_epoch_seconds(raw_ts: str) -> int:
    text = raw_ts.strip()
    if not text:
        raise ValueError("empty timestamp")
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return int(dt.timestamp())


def check_half_open_overlap(
    start_a: int,
    end_a: int,
    start_b: int,
    end_b: int,
    slot_a: str = "A",
    slot_b: str = "B",
) -> WindowConflictCheck:
    """Check overlap of two half-open intervals [start_a, end_a) and [start_b, end_b)."""
    if start_a >= end_a or start_b >= end_b:
        raise ValueError(
            f"invalid half-open interval(s): [{start_a}, {end_a}) vs [{start_b}, {end_b})"
        )
    overlap_start = max(start_a, start_b)
    overlap_end = min(end_a, end_b)
    overlap_seconds = max(0, overlap_end - overlap_start)
    overlaps = start_a < end_b and start_b < end_a
    boundary_touch = (not overlaps) and (end_a == start_b or end_b == start_a)
    return WindowConflictCheck(
        overlaps=overlaps,
        boundary_touch_only=boundary_touch,
        slot_a=slot_a,
        slot_b=slot_b,
        overlap_seconds=overlap_seconds,
    )


class BalanceAbortService:
    """Manages strain-gauge balance abort tombstones, half-open UTC booking checks, and epoch rollback."""

    def __init__(self) -> None:
        self._active_tombstones: dict[str, TombstoneEntry] = {}
        self._epoch_checkpoints: dict[str, dict[str, TombstoneEntry]] = {}
        self._order_history: list[BalanceAbortOrder] = []

    def active_tombstones(self) -> dict[str, TombstoneEntry]:
        return {k: v for k, v in self._active_tombstones.items() if v.active}

    def is_slot_revoked(self, slot_id: str) -> bool:
        entry = self._active_tombstones.get(slot_id)
        return bool(entry and entry.active)

    def tombstone_digest(self) -> str:
        return compute_tombstone_digest(list(self._active_tombstones.values()))

    def save_checkpoint(self, epoch_id: str) -> None:
        self._epoch_checkpoints[epoch_id] = dict(self._active_tombstones)

    def has_checkpoint(self, epoch_id: str) -> bool:
        return epoch_id in self._epoch_checkpoints

    def restore_checkpoint(self, epoch_id: str) -> int:
        if epoch_id not in self._epoch_checkpoints:
            raise KeyError(f"no tombstone checkpoint found for epoch {epoch_id!r}")
        self._active_tombstones = dict(self._epoch_checkpoints[epoch_id])
        return len(self.active_tombstones())

    def detect_unit_booking_conflicts(
        self, slots: Iterable[SlotWindowView]
    ) -> list[WindowConflictCheck]:
        """Sweep-line conflict detection per tunnel_unit using strict [start, end) semantics."""
        by_unit: dict[str, list[SlotWindowView]] = {}
        for slot in slots:
            if self.is_slot_revoked(slot.slot_id):
                continue
            by_unit.setdefault(slot.tunnel_unit, []).append(slot)

        conflicts: list[WindowConflictCheck] = []
        for unit in sorted(by_unit):
            ordered = sorted(
                by_unit[unit],
                key=lambda s: (s.start_epoch_s, s.end_epoch_s, s.slot_id),
            )
            for idx, current in enumerate(ordered):
                for nxt in ordered[idx + 1 :]:
                    if nxt.start_epoch_s >= current.end_epoch_s:
                        break
                    chk = check_half_open_overlap(
                        current.start_epoch_s,
                        current.end_epoch_s,
                        nxt.start_epoch_s,
                        nxt.end_epoch_s,
                        slot_a=current.slot_id,
                        slot_b=nxt.slot_id,
                    )
                    if chk.overlaps:
                        conflicts.append(chk)
        return conflicts

    def apply_abort_order(
        self,
        order: BalanceAbortOrder,
        slots: Iterable[SlotWindowView],
    ) -> AbortRollbackReceipt:
        """Apply balance fault abort over [revoke_start, revoke_end), preserving adjacent non-overlapping slots."""
        rev_start = parse_utc_epoch_seconds(order.revoke_start_utc)
        rev_end = parse_utc_epoch_seconds(order.revoke_end_utc)
        if rev_start >= rev_end:
            raise ValueError(
                f"abort revocation window must satisfy start < end: "
                f"{order.revoke_start_utc} >= {order.revoke_end_utc}"
            )

        revoked: list[str] = []
        preserved_adjacent: list[str] = []

        for slot in sorted(slots, key=lambda s: s.slot_id):
            if slot.balance_id != order.balance_id:
                continue
            chk = check_half_open_overlap(
                slot.start_epoch_s,
                slot.end_epoch_s,
                rev_start,
                rev_end,
                slot_a=slot.slot_id,
                slot_b=order.abort_id,
            )
            if chk.overlaps:
                self._active_tombstones[slot.slot_id] = TombstoneEntry(
                    slot_id=slot.slot_id,
                    balance_id=slot.balance_id,
                    abort_id=order.abort_id,
                    revoke_start_s=rev_start,
                    revoke_end_s=rev_end,
                    severity=order.severity,
                    epoch_id=order.target_epoch or "pending",
                    active=True,
                )
                revoked.append(slot.slot_id)
            elif chk.boundary_touch_only:
                preserved_adjacent.append(slot.slot_id)

        self._order_history.append(order)
        if order.target_epoch:
            self.save_checkpoint(order.target_epoch)

        receipt = AbortRollbackReceipt(
            abort_id=order.abort_id,
            balance_id=order.balance_id,
            revoked_slot_ids=tuple(revoked),
            preserved_adjacent_ids=tuple(preserved_adjacent),
            active_tombstone_count=len(self.active_tombstones()),
            restored_epoch=order.rollback_to_epoch,
            receipt_digest=self.tombstone_digest(),
        )
        return receipt

    def rollback_abort_to_epoch(self, rollback_to_epoch: str, abort_id: str) -> AbortRollbackReceipt:
        """Restore tombstone state to an earlier saved epoch checkpoint."""
        active_count = self.restore_checkpoint(rollback_to_epoch)
        return AbortRollbackReceipt(
            abort_id=abort_id,
            balance_id="ROLLBACK",
            revoked_slot_ids=(),
            preserved_adjacent_ids=(),
            active_tombstone_count=active_count,
            restored_epoch=rollback_to_epoch,
            receipt_digest=self.tombstone_digest(),
        )

    def clear_slot_tombstone(self, slot_id: str) -> bool:
        entry = self._active_tombstones.get(slot_id)
        if entry is None or not entry.active:
            return False
        self._active_tombstones[slot_id] = TombstoneEntry(
            slot_id=entry.slot_id,
            balance_id=entry.balance_id,
            abort_id=entry.abort_id,
            revoke_start_s=entry.revoke_start_s,
            revoke_end_s=entry.revoke_end_s,
            severity=entry.severity,
            epoch_id=entry.epoch_id,
            active=False,
        )
        return True
