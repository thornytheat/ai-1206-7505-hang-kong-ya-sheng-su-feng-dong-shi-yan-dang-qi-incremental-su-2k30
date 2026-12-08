from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from typing import Any, Iterable

from .contracts import (
    AbortRollbackReceipt,
    AdjudicationReceipt,
    BalanceAbortOrder,
    DecisionReason,
    IsolationDecision,
    IsolationRecord,
    RetrievalReconciliation,
    SlotIsolationDecision,
    SlotWindowView,
    TombstoneEntry,
    VersionedRollbackResult,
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


def _now_utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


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
    """Manages strain-gauge balance abort tombstones, half-open UTC booking checks, epoch rollback,
    and balance-aware adjudication of late-arriving fault records.

    Consistency invariant: the active tombstone map is the single source of truth used by retrieval.
    Every receipt emitted here reports the isolation set derived from that same map, so the receipt
    can always be reconciled against the retrieval view.
    """

    def __init__(self) -> None:
        self._active_tombstones: dict[str, TombstoneEntry] = {}
        self._epoch_checkpoints: dict[str, dict[str, TombstoneEntry]] = {}
        self._order_history: list[BalanceAbortOrder] = []
        # Append-only isolation ledger ("the isolation record captured at that time").
        self._isolation_records: dict[str, IsolationRecord] = {}
        # Every fault/abort order known to the adjudicator, keyed by abort id.
        self._fault_records: dict[str, BalanceAbortOrder] = {}
        self._adjudications: dict[str, AdjudicationReceipt] = {}
        self._adjudication_counter = 0

    # ------------------------------------------------------------------ retrieval view

    def active_tombstones(self) -> dict[str, TombstoneEntry]:
        return {k: v for k, v in self._active_tombstones.items() if v.active}

    def is_slot_revoked(self, slot_id: str) -> bool:
        entry = self._active_tombstones.get(slot_id)
        return bool(entry and entry.active)

    def retrieval_isolated_slot_ids(self) -> tuple[str, ...]:
        """Exact slot-id set that retrieval must exclude (active tombstones)."""
        return tuple(sorted(k for k, v in self._active_tombstones.items() if v.active))

    def isolation_view(self) -> dict[str, Any]:
        ids = self.retrieval_isolated_slot_ids()
        return {
            "isolated_slot_ids": list(ids),
            "retrieval_excluded_slot_ids": list(ids),
            "active_tombstone_count": len(ids),
            "tombstone_digest": self.tombstone_digest(),
        }

    def tombstone_digest(self) -> str:
        return compute_tombstone_digest(list(self._active_tombstones.values()))

    def reconcile_isolation(self, reported_isolated_ids: Iterable[str]) -> RetrievalReconciliation:
        reported = tuple(sorted({str(s) for s in reported_isolated_ids if s}))
        retrieval = self.retrieval_isolated_slot_ids()
        reported_set = set(reported)
        retrieval_set = set(retrieval)
        return RetrievalReconciliation(
            consistent=reported_set == retrieval_set,
            reported_isolated_slot_ids=reported,
            retrieval_isolated_slot_ids=retrieval,
            only_in_receipt=tuple(sorted(reported_set - retrieval_set)),
            only_in_retrieval=tuple(sorted(retrieval_set - reported_set)),
        )

    def reconcile_receipt(self, receipt: AbortRollbackReceipt | AdjudicationReceipt) -> RetrievalReconciliation:
        reported = tuple(getattr(receipt, "isolated_slot_ids", ()) or ())
        if not reported:
            reported = tuple(getattr(receipt, "continued_isolation_ids", ()) or ())
        if not reported and isinstance(receipt, AbortRollbackReceipt):
            reported = tuple(receipt.revoked_slot_ids)
        return self.reconcile_isolation(reported)

    def verify_receipt_matches_retrieval(
        self, receipt: AbortRollbackReceipt | AdjudicationReceipt
    ) -> bool:
        return self.reconcile_receipt(receipt).consistent

    # ------------------------------------------------------------------ checkpoints

    def save_checkpoint(self, epoch_id: str) -> None:
        self._epoch_checkpoints[epoch_id] = dict(self._active_tombstones)

    def has_checkpoint(self, epoch_id: str) -> bool:
        return epoch_id in self._epoch_checkpoints

    def restore_checkpoint(self, epoch_id: str) -> int:
        if epoch_id not in self._epoch_checkpoints:
            raise KeyError(f"no tombstone checkpoint found for epoch {epoch_id!r}")
        self._active_tombstones = dict(self._epoch_checkpoints[epoch_id])
        return len(self.active_tombstones())

    def _save_isolation_checkpoint(self, order: BalanceAbortOrder) -> str:
        """Persist the current isolation state under the order's effective version and aliases.

        An order without an explicit target version still gets a deterministic version
        (``abort-<abort_id>``), plus an ``<abort_id>`` alias, so switching back to that
        version restores exactly the isolation record captured when the order arrived.
        """
        effective = order.effective_epoch
        snapshot = dict(self._active_tombstones)
        self._epoch_checkpoints[effective] = dict(snapshot)
        self._epoch_checkpoints[order.abort_id] = dict(snapshot)
        if order.target_epoch and order.target_epoch != effective:
            self._epoch_checkpoints[order.target_epoch] = dict(snapshot)
        return effective

    # ------------------------------------------------------------------ ledger

    def get_isolation_record(self, abort_id: str) -> IsolationRecord | None:
        return self._isolation_records.get(abort_id)

    def list_isolation_records(self) -> tuple[IsolationRecord, ...]:
        return tuple(self._isolation_records.values())

    def get_adjudication(self, adjudication_id: str) -> AdjudicationReceipt | None:
        return self._adjudications.get(adjudication_id) or self._adjudications.get(
            f"ADJ-{adjudication_id}"
        )

    def list_adjudications(self) -> tuple[AdjudicationReceipt, ...]:
        return tuple(self._adjudications.values())

    def registered_fault_records(self) -> tuple[BalanceAbortOrder, ...]:
        return tuple(self._fault_records.values())

    # ------------------------------------------------------------------ conflict sweep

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

    # ------------------------------------------------------------------ abort apply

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

        self._fault_records[order.abort_id] = order
        if order not in self._order_history:
            self._order_history.append(order)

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
                existing = self._active_tombstones.get(slot.slot_id)
                source_ids = tuple(
                    dict.fromkeys(
                        [
                            *(existing.source_abort_ids if existing and existing.active else ()),
                            order.abort_id,
                        ]
                    )
                )
                reason_codes = tuple(
                    dict.fromkeys(
                        [
                            *(existing.reason_codes if existing and existing.active else ()),
                            order.severity.value,
                        ]
                    )
                )
                self._active_tombstones[slot.slot_id] = TombstoneEntry(
                    slot_id=slot.slot_id,
                    balance_id=slot.balance_id,
                    abort_id=order.abort_id,
                    revoke_start_s=rev_start,
                    revoke_end_s=rev_end,
                    severity=order.severity,
                    epoch_id=order.effective_epoch,
                    active=True,
                    source_abort_ids=source_ids,
                    reason_codes=reason_codes,
                    detail=f"overlap {chk.overlap_seconds}s with {order.abort_id} window",
                )
                revoked.append(slot.slot_id)
            elif chk.boundary_touch_only:
                preserved_adjacent.append(slot.slot_id)

        # Every order leaves a restorable isolation snapshot, even without an explicit version.
        effective_epoch = self._save_isolation_checkpoint(order)

        all_active = self.retrieval_isolated_slot_ids()
        reconciliation = self.reconcile_isolation(all_active)
        digest = self.tombstone_digest()

        record = IsolationRecord(
            abort_id=order.abort_id,
            epoch_id=effective_epoch,
            balance_id=order.balance_id,
            severity=order.severity.value,
            reason=order.reason,
            revoke_start_s=rev_start,
            revoke_end_s=rev_end,
            issued_utc=order.issued_utc,
            arrived_utc=order.arrived_utc,
            isolated_slot_ids=tuple(revoked),
            preserved_adjacent_ids=tuple(preserved_adjacent),
            late_arrival=order.is_late_arrival,
            receipt_digest=digest,
            recorded_utc=_now_utc_stamp(),
        )
        self._isolation_records[order.abort_id] = record

        receipt = AbortRollbackReceipt(
            abort_id=order.abort_id,
            balance_id=order.balance_id,
            revoked_slot_ids=tuple(revoked),
            preserved_adjacent_ids=tuple(preserved_adjacent),
            active_tombstone_count=len(all_active),
            restored_epoch=order.rollback_to_epoch,
            receipt_digest=digest,
            isolated_slot_ids=all_active,
            restored_slot_ids=(),
            continued_isolation_ids=all_active,
            version_status="OK",
            state_preserved=False,
            retrieval_consistent=reconciliation.consistent,
            reconciliation=reconciliation.to_dict(),
        )
        return receipt

    # ------------------------------------------------------------------ rollback

    def rollback_abort_to_epoch(self, rollback_to_epoch: str, abort_id: str) -> AbortRollbackReceipt:
        """Restore tombstone state to an earlier saved epoch checkpoint.

        The receipt reports exactly the post-restore isolation set (which is what retrieval
        excludes) plus the windows released by the rollback and the isolations still in force.
        """
        before = set(self.retrieval_isolated_slot_ids())
        active_count = self.restore_checkpoint(rollback_to_epoch)
        after = set(self.retrieval_isolated_slot_ids())
        restored_ids = tuple(sorted(before - after))
        continued_ids = tuple(sorted(after))
        reconciliation = self.reconcile_isolation(continued_ids)
        return AbortRollbackReceipt(
            abort_id=abort_id,
            balance_id="ROLLBACK",
            revoked_slot_ids=(),
            preserved_adjacent_ids=(),
            active_tombstone_count=active_count,
            restored_epoch=rollback_to_epoch,
            receipt_digest=self.tombstone_digest(),
            isolated_slot_ids=tuple(sorted(after)),
            restored_slot_ids=restored_ids,
            continued_isolation_ids=continued_ids,
            version_status="OK",
            state_preserved=False,
            retrieval_consistent=reconciliation.consistent,
            reconciliation=reconciliation.to_dict(),
        )

    def rollback_abort_to_epoch_versioned(
        self,
        rollback_to_epoch: str,
        abort_id: str,
        expected_version: int | None = None,
        current_version: int | None = None,
    ) -> VersionedRollbackResult:
        """Version-guarded rollback.

        When ``expected_version`` is stale relative to ``current_version`` the rollback is refused
        and the current (old-version) abort isolation state is left untouched. Retrieval and the
        audit chain keep operating on that preserved state.
        """
        current_ids = self.retrieval_isolated_slot_ids()
        if (
            expected_version is not None
            and current_version is not None
            and expected_version != current_version
        ):
            return VersionedRollbackResult(
                accepted=False,
                error_code="STALE_EPOCH_CONFLICT",
                rollback_receipt=None,
                current_isolated_slot_ids=current_ids,
                state_preserved=True,
            )
        if not self.has_checkpoint(rollback_to_epoch):
            return VersionedRollbackResult(
                accepted=False,
                error_code="UNKNOWN_ROLLBACK_EPOCH",
                rollback_receipt=None,
                current_isolated_slot_ids=current_ids,
                state_preserved=True,
            )
        receipt = self.rollback_abort_to_epoch(rollback_to_epoch, abort_id)
        return VersionedRollbackResult(
            accepted=True,
            error_code="OK",
            rollback_receipt=receipt,
            current_isolated_slot_ids=receipt.isolated_slot_ids,
            state_preserved=False,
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
            source_abort_ids=entry.source_abort_ids,
            reason_codes=entry.reason_codes,
            detail=entry.detail,
        )
        return True

    # ------------------------------------------------------------------ late-fault adjudication

    @staticmethod
    def _release_reason_for_slot(
        slot: SlotWindowView,
        entry: TombstoneEntry,
        faults: list[BalanceAbortOrder],
    ) -> tuple[str, str]:
        """Classify why an existing isolation no longer applies to the current slot view."""
        if entry.balance_id != slot.balance_id:
            return (
                DecisionReason.BALANCE_REPLACED_HEALTHY.value,
                f"slot {slot.slot_id} now uses balance {slot.balance_id} (healthy); "
                f"isolation was recorded against {entry.balance_id}",
            )
        source_ids = set(entry.source_abort_ids or (entry.abort_id,))
        for fault in faults:
            if fault.abort_id not in source_ids and fault.abort_id != entry.abort_id:
                continue
            try:
                fs = parse_utc_epoch_seconds(fault.revoke_start_utc)
                fe = parse_utc_epoch_seconds(fault.revoke_end_utc)
                chk = check_half_open_overlap(
                    slot.start_epoch_s,
                    slot.end_epoch_s,
                    fs,
                    fe,
                    slot_a=slot.slot_id,
                    slot_b=fault.abort_id,
                )
            except ValueError:
                continue
            if chk.boundary_touch_only:
                return (
                    DecisionReason.BOUNDARY_TOUCH_ONLY.value,
                    f"slot {slot.slot_id} only touches fault {fault.abort_id} at a half-open boundary",
                )
            if not chk.overlaps:
                return (
                    DecisionReason.FAULT_WINDOW_NO_OVERLAP.value,
                    f"slot {slot.slot_id} window no longer overlaps fault {fault.abort_id}",
                )
        return (
            DecisionReason.FAULT_WINDOW_NO_OVERLAP.value,
            f"no active fault window overlaps the current view of slot {slot.slot_id}",
        )

    def adjudicate_schedule(
        self,
        slots: Iterable[SlotWindowView],
        fault_records: Iterable[BalanceAbortOrder] | None = None,
        *,
        apply: bool = True,
        adjudication_id: str = "",
        late_record: BalanceAbortOrder | None = None,
    ) -> AdjudicationReceipt:
        """Adjudicate every window against the current schedule view and all known fault records.

        Unlike blindly restoring the old schedule (which would release windows still on the
        faulting balance) or freezing the whole segment (which would block windows already
        re-equipped with a healthy balance), this produces a per-slot verdict:

        * windows whose CURRENT balance is the faulting one and whose half-open window overlaps
          a fault stay isolated (``continued_isolation``);
        * windows that moved to a healthy replacement balance, only touch a boundary, or no longer
          overlap any active fault are restored (``restored_slot_ids``);
        * isolations caused by other still-active faults are preserved.
        """
        slot_list = list(slots)

        if fault_records is None:
            faults = list(self._fault_records.values())
        else:
            faults = list(fault_records)

        if late_record is not None:
            self._fault_records[late_record.abort_id] = late_record
            if late_record not in self._order_history:
                self._order_history.append(late_record)
            if fault_records is None:
                faults = list(self._fault_records.values())
            elif late_record not in faults:
                faults.append(late_record)

        self._adjudication_counter += 1
        adj_id = adjudication_id or (
            f"ADJ-{late_record.abort_id}" if late_record is not None
            else f"ADJ-{self._adjudication_counter:04d}"
        )
        late_id = late_record.abort_id if late_record is not None else ""
        fault_balance = late_record.balance_id if late_record is not None else ""
        if late_record is not None:
            fault_start = parse_utc_epoch_seconds(late_record.revoke_start_utc)
            fault_end = parse_utc_epoch_seconds(late_record.revoke_end_utc)
            if fault_start >= fault_end:
                raise ValueError(
                    f"late fault window must satisfy start < end: "
                    f"{late_record.revoke_start_utc} >= {late_record.revoke_end_utc}"
                )
            arrived_utc = late_record.arrived_utc or late_record.issued_utc
        else:
            fault_start = fault_end = 0
            arrived_utc = ""

        known_fault_ids = {f.abort_id for f in faults}
        decisions: list[SlotIsolationDecision] = []
        planned_map: dict[str, TombstoneEntry] = dict(self._active_tombstones)
        restored_ids: list[str] = []
        continued_ids: list[str] = []
        newly_ids: list[str] = []
        evaluated_ids: set[str] = set()

        for slot in sorted(slot_list, key=lambda s: s.slot_id):
            evaluated_ids.add(slot.slot_id)
            current = self._active_tombstones.get(slot.slot_id)
            was_active = bool(current and current.active)
            matches = self._match_faults_for_slot(slot, faults)

            if matches:
                primary, overlap_seconds = matches[0]
                source_ids = tuple(
                    dict.fromkeys(
                        [m.abort_id for m, _ in matches]
                        + list(current.source_abort_ids if current and current.active else ())
                    )
                )
                reason_codes = tuple(sorted({m.severity.value for m, _ in matches}))
                entry = TombstoneEntry(
                    slot_id=slot.slot_id,
                    balance_id=slot.balance_id,
                    abort_id=primary.abort_id,
                    revoke_start_s=parse_utc_epoch_seconds(primary.revoke_start_utc),
                    revoke_end_s=parse_utc_epoch_seconds(primary.revoke_end_utc),
                    severity=primary.severity,
                    epoch_id=primary.effective_epoch,
                    active=True,
                    source_abort_ids=source_ids,
                    reason_codes=reason_codes,
                    detail=(
                        f"adjudicated: current balance {slot.balance_id} overlaps "
                        f"{primary.abort_id} by {overlap_seconds}s"
                    ),
                )
                planned_map[slot.slot_id] = entry
                if not was_active:
                    verdict = IsolationDecision.ISOLATE.value
                    newly_ids.append(slot.slot_id)
                else:
                    verdict = IsolationDecision.KEEP_ISOLATED.value
                other_fault_only = late_id and late_id not in source_ids and all(
                    m.abort_id != late_id for m, _ in matches
                )
                reason_code = (
                    DecisionReason.OTHER_ACTIVE_FAULT.value
                    if other_fault_only
                    else DecisionReason.FAULTY_BALANCE_OVERLAP.value
                )
                decisions.append(
                    SlotIsolationDecision(
                        slot_id=slot.slot_id,
                        decision=verdict,
                        reason_code=reason_code,
                        reason=(
                            f"slot {slot.slot_id} stays isolated: current balance "
                            f"{slot.balance_id} is faulting and its window overlaps "
                            f"fault record(s) {','.join(source_ids)}"
                        ),
                        balance_id=entry.balance_id,
                        current_balance_id=slot.balance_id,
                        fault_balance_id=primary.balance_id,
                        overlap_seconds=overlap_seconds,
                        abort_id=primary.abort_id,
                        epoch_id=entry.epoch_id,
                        was_active=was_active,
                        now_active=True,
                        source_abort_ids=source_ids,
                    )
                )
                continued_ids.append(slot.slot_id)
                continue

            # No registered fault matches the slot's CURRENT balance/window.
            if was_active and current is not None:
                source_ids = tuple(
                    current.source_abort_ids or (current.abort_id,)
                )
                unresolved = [sid for sid in source_ids if sid not in known_fault_ids]
                if unresolved:
                    # Safety-first: cannot prove the old isolation is obsolete; keep it.
                    decisions.append(
                        SlotIsolationDecision(
                            slot_id=slot.slot_id,
                            decision=IsolationDecision.KEEP_ISOLATED.value,
                            reason_code=DecisionReason.EXISTING_ISOLATION_UNRESOLVED.value,
                            reason=(
                                f"slot {slot.slot_id} keeps its existing isolation; source fault(s) "
                                f"{','.join(unresolved)} are not available for re-adjudication"
                            ),
                            balance_id=current.balance_id,
                            current_balance_id=slot.balance_id,
                            fault_balance_id=fault_balance or current.balance_id,
                            overlap_seconds=0,
                            abort_id=current.abort_id,
                            epoch_id=current.epoch_id,
                            was_active=True,
                            now_active=True,
                            source_abort_ids=source_ids,
                        )
                    )
                    continued_ids.append(slot.slot_id)
                    continue

                code, text = self._release_reason_for_slot(slot, current, faults)
                released_entry = replace(
                    current,
                    active=False,
                    detail=f"adjudicated restore: {code}",
                )
                planned_map[slot.slot_id] = released_entry
                decisions.append(
                    SlotIsolationDecision(
                        slot_id=slot.slot_id,
                        decision=IsolationDecision.RESTORE.value,
                        reason_code=code,
                        reason=text,
                        balance_id=current.balance_id,
                        current_balance_id=slot.balance_id,
                        fault_balance_id=fault_balance or current.balance_id,
                        overlap_seconds=0,
                        abort_id=current.abort_id,
                        epoch_id=current.epoch_id,
                        was_active=True,
                        now_active=False,
                        source_abort_ids=source_ids,
                    )
                )
                restored_ids.append(slot.slot_id)
                continue

            # Never isolated and unaffected.
            boundary = any(
                check_half_open_overlap(
                    slot.start_epoch_s,
                    slot.end_epoch_s,
                    parse_utc_epoch_seconds(f.revoke_start_utc),
                    parse_utc_epoch_seconds(f.revoke_end_utc),
                    slot_a=slot.slot_id,
                    slot_b=f.abort_id,
                ).boundary_touch_only
                and f.balance_id == slot.balance_id
                for f in faults
            )
            code = (
                DecisionReason.BOUNDARY_TOUCH_ONLY.value
                if boundary
                else (
                    DecisionReason.OTHER_BALANCE_UNAFFECTED.value
                    if any(f.balance_id != slot.balance_id for f in faults)
                    else DecisionReason.NO_MATCHING_FAULT.value
                )
            )
            decisions.append(
                SlotIsolationDecision(
                    slot_id=slot.slot_id,
                    decision=IsolationDecision.AVAILABLE.value,
                    reason_code=code,
                    reason=f"slot {slot.slot_id} is safe under the current fault records",
                    balance_id=slot.balance_id,
                    current_balance_id=slot.balance_id,
                    fault_balance_id=fault_balance,
                    overlap_seconds=0,
                    abort_id=late_id,
                    epoch_id=(
                        late_record.effective_epoch if late_record is not None else ""
                    ),
                    was_active=False,
                    now_active=False,
                )
            )

        # Carry forward active tombstones for slots absent from the current schedule view.
        for sid, entry in self._active_tombstones.items():
            if sid in evaluated_ids or not entry.active:
                continue
            decisions.append(
                SlotIsolationDecision(
                    slot_id=sid,
                    decision=IsolationDecision.KEEP_ISOLATED.value,
                    reason_code=DecisionReason.NO_CURRENT_SLOT_VIEW.value,
                    reason=f"slot {sid} has no current schedule view; carrying isolation forward",
                    balance_id=entry.balance_id,
                    current_balance_id=entry.balance_id,
                    fault_balance_id=fault_balance or entry.balance_id,
                    overlap_seconds=0,
                    abort_id=entry.abort_id,
                    epoch_id=entry.epoch_id,
                    was_active=True,
                    now_active=True,
                    source_abort_ids=entry.source_abort_ids or (entry.abort_id,),
                )
            )
            continued_ids.append(sid)

        planned_active = tuple(
            sorted(sid for sid, e in planned_map.items() if e.active)
        )
        reconciliation = RetrievalReconciliation(
            consistent=set(continued_ids) == set(planned_active),
            reported_isolated_slot_ids=tuple(sorted(continued_ids)),
            retrieval_isolated_slot_ids=planned_active,
            only_in_receipt=tuple(sorted(set(continued_ids) - set(planned_active))),
            only_in_retrieval=tuple(sorted(set(planned_active) - set(continued_ids))),
        )
        digest = compute_tombstone_digest(list(planned_map.values()))
        stamp = _now_utc_stamp()

        receipt = AdjudicationReceipt(
            adjudication_id=adj_id,
            late_record_id=late_id or adj_id,
            fault_balance_id=fault_balance,
            fault_revoke_start_s=fault_start,
            fault_revoke_end_s=fault_end,
            arrived_utc=arrived_utc,
            decisions=tuple(decisions),
            restored_slot_ids=tuple(sorted(restored_ids)),
            continued_isolation_ids=tuple(sorted(continued_ids)),
            newly_isolated_slot_ids=tuple(sorted(newly_ids)),
            active_tombstone_count=len(planned_active),
            whole_segment_frozen=False,
            receipt_digest=digest,
            reconciliation=reconciliation,
            recorded_utc=stamp,
        )

        if apply:
            self._active_tombstones = planned_map
            # Snapshot the adjudicated state under the late record's version (R2) and adj id.
            if late_record is not None:
                self._save_isolation_checkpoint(late_record)
            else:
                self._epoch_checkpoints[adj_id] = dict(self._active_tombstones)
            self._adjudications[adj_id] = receipt
            if late_record is not None:
                self._adjudications[f"ADJ-{late_record.abort_id}"] = receipt
                self._isolation_records[late_record.abort_id] = IsolationRecord(
                    abort_id=late_record.abort_id,
                    epoch_id=late_record.effective_epoch,
                    balance_id=late_record.balance_id,
                    severity=late_record.severity.value,
                    reason=late_record.reason,
                    revoke_start_s=fault_start,
                    revoke_end_s=fault_end,
                    issued_utc=late_record.issued_utc,
                    arrived_utc=late_record.arrived_utc or late_record.issued_utc,
                    isolated_slot_ids=receipt.continued_isolation_ids,
                    preserved_adjacent_ids=receipt.restored_slot_ids,
                    late_arrival=True,
                    receipt_digest=digest,
                    recorded_utc=stamp,
                )
        return receipt

    def adjudicate_late_fault(
        self,
        order: BalanceAbortOrder,
        slots: Iterable[SlotWindowView],
        *,
        apply: bool = True,
        adjudication_id: str = "",
    ) -> AdjudicationReceipt:
        """Receive a late-arriving fault record and adjudicate recoverable vs. continuing isolations."""
        return self.adjudicate_schedule(
            slots,
            late_record=order,
            apply=apply,
            adjudication_id=adjudication_id,
        )

    def receive_late_fault_record(
        self,
        payload: dict[str, Any],
        slots: Iterable[SlotWindowView],
        *,
        apply: bool = True,
        adjudication_id: str = "",
    ) -> AdjudicationReceipt:
        """Parse a raw late-fault record payload (same contract as an abort order) and adjudicate."""
        order = BalanceAbortOrder.from_dict(payload)
        return self.adjudicate_late_fault(
            order,
            slots,
            apply=apply,
            adjudication_id=adjudication_id,
        )

    def adjudicate_late_fault_record(
        self,
        record: BalanceAbortOrder | dict[str, Any],
        slots: Iterable[SlotWindowView],
        *,
        apply: bool = True,
        adjudication_id: str = "",
    ) -> AdjudicationReceipt:
        """Accept either a parsed order or a raw payload dict for the late-fault adjudication."""
        if isinstance(record, BalanceAbortOrder):
            return self.adjudicate_late_fault(
                record, slots, apply=apply, adjudication_id=adjudication_id
            )
        return self.receive_late_fault_record(
            record, slots, apply=apply, adjudication_id=adjudication_id
        )

    def adjudicate(
        self,
        slots: Iterable[SlotWindowView],
        fault_record: BalanceAbortOrder | dict[str, Any] | None = None,
        *,
        apply: bool = True,
        adjudication_id: str = "",
    ) -> AdjudicationReceipt:
        """Generic adjudication entry point: reconcile the current schedule against known faults,
        or against a single supplied late fault record (order or raw dict)."""
        if fault_record is None:
            return self.adjudicate_schedule(
                slots, apply=apply, adjudication_id=adjudication_id
            )
        return self.adjudicate_late_fault_record(
            fault_record, slots, apply=apply, adjudication_id=adjudication_id
        )

    def _match_faults_for_slot(
        self, slot: SlotWindowView, faults: list[BalanceAbortOrder]
    ) -> list[tuple[BalanceAbortOrder, int]]:
        matches: list[tuple[BalanceAbortOrder, int]] = []
        for fault in faults:
            if fault.balance_id != slot.balance_id:
                continue
            try:
                f_start = parse_utc_epoch_seconds(fault.revoke_start_utc)
                f_end = parse_utc_epoch_seconds(fault.revoke_end_utc)
            except ValueError:
                continue
            chk = check_half_open_overlap(
                slot.start_epoch_s,
                slot.end_epoch_s,
                f_start,
                f_end,
                slot_a=slot.slot_id,
                slot_b=fault.abort_id,
            )
            if chk.overlaps:
                matches.append((fault, chk.overlap_seconds))
        return matches
