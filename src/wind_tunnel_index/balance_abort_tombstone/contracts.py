from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import hashlib
import json
from typing import Any


class FaultSeverity(str, Enum):
    CALIBRATION_DRIFT = "CALIBRATION_DRIFT"
    BRIDGE_OPEN = "BRIDGE_OPEN"
    OVERLOAD_ABORT = "OVERLOAD_ABORT"
    SCHEDULE_REVOKE = "SCHEDULE_REVOKE"


class IsolationDecision(str, Enum):
    """Adjudication verdict for a single schedule window under a fault record."""

    ISOLATE = "ISOLATE"
    """The window is subject to an active fault on its current balance: isolate it."""

    KEEP_ISOLATED = "KEEP_ISOLATED"
    """The window was already isolated and the isolation still applies."""

    RESTORE = "RESTORE"
    """The window can be released back to the retrievable schedule."""

    AVAILABLE = "AVAILABLE"
    """The window is unaffected and stays available."""


class DecisionReason(str, Enum):
    """Stable machine-readable reasons explaining an adjudication verdict."""

    FAULTY_BALANCE_OVERLAP = "FAULTY_BALANCE_OVERLAP"
    """Current balance is the faulting balance and the half-open windows overlap."""

    STILL_ON_FAULTY_BALANCE = "STILL_ON_FAULTY_BALANCE"
    """Alias-ish explicit marker used by late-fault receipts."""

    BALANCE_REPLACED_HEALTHY = "BALANCE_REPLACED_HEALTHY"
    """The slot has been re-equipped with a different, healthy balance."""

    OTHER_ACTIVE_FAULT = "OTHER_ACTIVE_FAULT"
    """Another registered fault still isolates the slot."""

    BOUNDARY_TOUCH_ONLY = "BOUNDARY_TOUCH_ONLY"
    """Windows only touch at a half-open boundary, so no conflict."""

    FAULT_WINDOW_NO_OVERLAP = "FAULT_WINDOW_NO_OVERLAP"
    """The slot window does not overlap the fault window."""

    OTHER_BALANCE_UNAFFECTED = "OTHER_BALANCE_UNAFFECTED"
    """The slot currently uses a balance different from the faulting one."""

    EXISTING_ISOLATION_UNRESOLVED = "EXISTING_ISOLATION_UNRESOLVED"
    """An existing tombstone has no re-evaluable source fault; isolation is kept conservatively."""

    NO_CURRENT_SLOT_VIEW = "NO_CURRENT_SLOT_VIEW"
    """The slot disappeared from the current schedule snapshot; its tombstone is carried forward."""

    NO_MATCHING_FAULT = "NO_MATCHING_FAULT"


# Receipt-facing verdict vocabularies (lowercase/short aliases used by JSON consumers).
DECISION_STATUS_ALIASES: dict[str, str] = {
    IsolationDecision.ISOLATE.value: "isolated",
    IsolationDecision.KEEP_ISOLATED.value: "still_isolated",
    IsolationDecision.RESTORE.value: "restored",
    IsolationDecision.AVAILABLE.value: "available",
}


@dataclass(frozen=True)
class SlotWindowView:
    slot_id: str
    tunnel_unit: str
    balance_id: str
    start_epoch_s: int
    end_epoch_s: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "tunnel_unit": self.tunnel_unit,
            "balance_id": self.balance_id,
            "start_epoch_s": self.start_epoch_s,
            "end_epoch_s": self.end_epoch_s,
        }


@dataclass(frozen=True)
class BalanceAbortOrder:
    abort_id: str
    balance_id: str
    severity: FaultSeverity
    reason: str
    revoke_start_utc: str
    revoke_end_utc: str
    issued_utc: str
    target_epoch: str
    rollback_to_epoch: str = ""
    # Late-arriving fault record metadata (all optional so existing payloads stay valid).
    arrived_utc: str = ""
    record_kind: str = ""
    source_schedule_epoch: str = ""
    late_arrival: bool = False

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> BalanceAbortOrder:
        sev_raw = str(payload.get("severity", "SCHEDULE_REVOKE")).strip().upper()
        arrived = (
            payload.get("arrived_utc")
            or payload.get("received_utc")
            or payload.get("late_arrived_utc")
            or payload.get("recorded_utc")
            or ""
        )
        record_kind = str(
            payload.get("record_kind")
            or payload.get("record_type")
            or payload.get("fault_record_type")
            or ""
        ).strip()
        late_flag = bool(
            payload.get("late_arrival")
            or payload.get("is_late")
            or payload.get("late")
            or record_kind.upper() in {"LATE_FAULT_RECORD", "LATE_FAULT", "LATE_ABORT"}
            or (isinstance(arrived, str) and bool(arrived.strip()) and str(payload.get("late", False)))
        )
        return cls(
            abort_id=str(payload["abort_id"]).strip(),
            balance_id=str(payload["balance_id"]).strip(),
            severity=FaultSeverity(sev_raw),
            reason=str(payload.get("reason", "")).strip(),
            revoke_start_utc=str(payload["revoke_start_utc"]).strip(),
            revoke_end_utc=str(payload["revoke_end_utc"]).strip(),
            issued_utc=str(payload.get("issued_utc", payload["revoke_start_utc"])).strip(),
            target_epoch=str(payload.get("target_epoch", "")).strip(),
            rollback_to_epoch=str(payload.get("rollback_to_epoch", "")).strip(),
            arrived_utc=str(arrived).strip() if arrived else "",
            record_kind=record_kind,
            source_schedule_epoch=str(
                payload.get("source_schedule_epoch")
                or payload.get("source_epoch")
                or payload.get("schedule_epoch")
                or ""
            ).strip(),
            late_arrival=late_flag,
        )

    @property
    def effective_epoch(self) -> str:
        """Version key under which this order's isolation snapshot is persisted.

        Orders that omit an explicit version still get a deterministic, replayable
        version derived from the abort id, so switching back to that version restores
        the isolation record captured at issue time.
        """
        return self.target_epoch or f"abort-{self.abort_id}"

    @property
    def is_late_arrival(self) -> bool:
        return self.late_arrival or bool(self.arrived_utc) or self.record_kind.upper().startswith("LATE")


@dataclass(frozen=True)
class TombstoneEntry:
    slot_id: str
    balance_id: str
    abort_id: str
    revoke_start_s: int
    revoke_end_s: int
    severity: FaultSeverity
    epoch_id: str
    active: bool = True
    # Provenance for multi-fault adjudication: every fault record that keeps this slot isolated.
    source_abort_ids: tuple[str, ...] = ()
    reason_codes: tuple[str, ...] = ()
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "balance_id": self.balance_id,
            "abort_id": self.abort_id,
            "revoke_start_s": self.revoke_start_s,
            "revoke_end_s": self.revoke_end_s,
            "severity": self.severity.value,
            "epoch_id": self.epoch_id,
            "active": self.active,
            "source_abort_ids": list(self.source_abort_ids or (self.abort_id,)),
            "reason_codes": list(self.reason_codes or (self.severity.value,)),
            "detail": self.detail,
        }


@dataclass(frozen=True)
class WindowConflictCheck:
    overlaps: bool
    boundary_touch_only: bool
    slot_a: str
    slot_b: str
    overlap_seconds: int


@dataclass(frozen=True)
class IsolationRecord:
    """Immutable 'isolation at that time' ledger entry for one abort/fault order."""

    abort_id: str
    epoch_id: str
    balance_id: str
    severity: str
    reason: str
    revoke_start_s: int
    revoke_end_s: int
    issued_utc: str
    arrived_utc: str
    isolated_slot_ids: tuple[str, ...]
    preserved_adjacent_ids: tuple[str, ...]
    late_arrival: bool
    receipt_digest: str
    recorded_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "abort_id": self.abort_id,
            "epoch_id": self.epoch_id,
            "balance_id": self.balance_id,
            "severity": self.severity,
            "reason": self.reason,
            "revoke_start_s": self.revoke_start_s,
            "revoke_end_s": self.revoke_end_s,
            "issued_utc": self.issued_utc,
            "arrived_utc": self.arrived_utc,
            "isolated_slot_ids": list(self.isolated_slot_ids),
            "preserved_adjacent_ids": list(self.preserved_adjacent_ids),
            "late_arrival": self.late_arrival,
            "receipt_digest": self.receipt_digest,
            "recorded_utc": self.recorded_utc,
        }


@dataclass(frozen=True)
class RetrievalReconciliation:
    """Proof that a receipt's isolation set equals the set retrieval excludes."""

    consistent: bool
    reported_isolated_slot_ids: tuple[str, ...]
    retrieval_isolated_slot_ids: tuple[str, ...]
    only_in_receipt: tuple[str, ...]
    only_in_retrieval: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "consistent": self.consistent,
            "reported_isolated_slot_ids": list(self.reported_isolated_slot_ids),
            "retrieval_isolated_slot_ids": list(self.retrieval_isolated_slot_ids),
            "only_in_receipt": list(self.only_in_receipt),
            "only_in_retrieval": list(self.only_in_retrieval),
        }


@dataclass(frozen=True)
class SlotIsolationDecision:
    slot_id: str
    decision: str
    reason_code: str
    reason: str
    balance_id: str
    current_balance_id: str
    fault_balance_id: str
    overlap_seconds: int
    abort_id: str
    epoch_id: str
    was_active: bool
    now_active: bool
    source_abort_ids: tuple[str, ...] = ()

    @property
    def restored(self) -> bool:
        return self.decision in {IsolationDecision.RESTORE.value, "RESTORED"}

    @property
    def still_isolated(self) -> bool:
        return self.now_active

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "decision": self.decision,
            "status": DECISION_STATUS_ALIASES.get(self.decision, self.decision.lower()),
            "action": self.decision,
            "reason_code": self.reason_code,
            "reason": self.reason,
            "balance_id": self.current_balance_id,
            "isolated_balance_id": self.balance_id,
            "current_balance_id": self.current_balance_id,
            "fault_balance_id": self.fault_balance_id,
            "overlap_seconds": self.overlap_seconds,
            "abort_id": self.abort_id,
            "epoch_id": self.epoch_id,
            "was_active": self.was_active,
            "now_active": self.now_active,
            "restored": self.restored,
            "still_isolated": self.still_isolated,
            "source_abort_ids": list(self.source_abort_ids),
        }


@dataclass(frozen=True)
class AdjudicationReceipt:
    """Verdict of a late-fault reconciliation: which windows recover and which isolations persist."""

    adjudication_id: str
    late_record_id: str
    fault_balance_id: str
    fault_revoke_start_s: int
    fault_revoke_end_s: int
    arrived_utc: str
    decisions: tuple[SlotIsolationDecision, ...] = field(default_factory=tuple)
    restored_slot_ids: tuple[str, ...] = field(default_factory=tuple)
    continued_isolation_ids: tuple[str, ...] = field(default_factory=tuple)
    newly_isolated_slot_ids: tuple[str, ...] = field(default_factory=tuple)
    active_tombstone_count: int = 0
    whole_segment_frozen: bool = False
    adjudication_policy: str = "balance-aware-half-open-adjudication-v1"
    receipt_digest: str = ""
    reconciliation: RetrievalReconciliation | None = None
    recorded_utc: str = ""

    @property
    def released_slot_ids(self) -> tuple[str, ...]:
        return self.restored_slot_ids

    @property
    def still_isolated_slot_ids(self) -> tuple[str, ...]:
        return self.continued_isolation_ids

    @property
    def continued_isolation(self) -> tuple[SlotIsolationDecision, ...]:
        return tuple(d for d in self.decisions if d.now_active)

    @property
    def restored_decisions(self) -> tuple[SlotIsolationDecision, ...]:
        return tuple(d for d in self.decisions if d.restored)

    def to_dict(self) -> dict[str, Any]:
        continued = [d.to_dict() for d in self.decisions if d.now_active]
        restored_details = [d.to_dict() for d in self.decisions if d.restored]
        return {
            "adjudication_id": self.adjudication_id,
            "late_record_id": self.late_record_id,
            "abort_id": self.late_record_id,
            "fault_balance_id": self.fault_balance_id,
            "fault_revoke_start_s": self.fault_revoke_start_s,
            "fault_revoke_end_s": self.fault_revoke_end_s,
            "arrived_utc": self.arrived_utc,
            "decision_count": len(self.decisions),
            "decisions": [d.to_dict() for d in self.decisions],
            "restored_slot_ids": list(self.restored_slot_ids),
            "released_slot_ids": list(self.restored_slot_ids),
            "recoverable_slot_ids": list(self.restored_slot_ids),
            "restored_details": restored_details,
            "continued_isolation_ids": list(self.continued_isolation_ids),
            "still_isolated_slot_ids": list(self.continued_isolation_ids),
            "isolated_slot_ids": list(self.continued_isolation_ids),
            "continued_isolation": continued,
            "newly_isolated_slot_ids": list(self.newly_isolated_slot_ids),
            "active_tombstone_count": self.active_tombstone_count,
            "whole_segment_frozen": self.whole_segment_frozen,
            "segment_freeze_avoided": not self.whole_segment_frozen,
            "adjudication_policy": self.adjudication_policy,
            "receipt_digest": self.receipt_digest,
            "retrieval_consistent": bool(self.reconciliation and self.reconciliation.consistent),
            "reconciliation": self.reconciliation.to_dict() if self.reconciliation else None,
            "recorded_utc": self.recorded_utc,
        }


@dataclass(frozen=True)
class AbortRollbackReceipt:
    abort_id: str
    balance_id: str
    revoked_slot_ids: tuple[str, ...] = field(default_factory=tuple)
    preserved_adjacent_ids: tuple[str, ...] = field(default_factory=tuple)
    active_tombstone_count: int = 0
    restored_epoch: str = ""
    receipt_digest: str = ""
    # Authoritative post-operation isolation set, exactly what retrieval excludes.
    isolated_slot_ids: tuple[str, ...] = field(default_factory=tuple)
    restored_slot_ids: tuple[str, ...] = field(default_factory=tuple)
    continued_isolation_ids: tuple[str, ...] = field(default_factory=tuple)
    version_status: str = "OK"
    state_preserved: bool = False
    retrieval_consistent: bool = True
    reconciliation: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "abort_id": self.abort_id,
            "balance_id": self.balance_id,
            "revoked_slot_ids": list(self.revoked_slot_ids),
            "preserved_adjacent_ids": list(self.preserved_adjacent_ids),
            "active_tombstone_count": self.active_tombstone_count,
            "restored_epoch": self.restored_epoch,
            "receipt_digest": self.receipt_digest,
            "isolated_slot_ids": list(self.isolated_slot_ids),
            "retrieval_isolated_slot_ids": list(self.isolated_slot_ids),
            "restored_slot_ids": list(self.restored_slot_ids),
            "released_slot_ids": list(self.restored_slot_ids),
            "continued_isolation_ids": list(self.continued_isolation_ids),
            "still_isolated_slot_ids": list(self.continued_isolation_ids),
            "version_status": self.version_status,
            "accepted": self.version_status in {"OK", "ACCEPTED", "RESTORED"},
            "state_preserved": self.state_preserved,
            "retrieval_consistent": self.retrieval_consistent,
            "reconciliation": self.reconciliation,
        }


@dataclass(frozen=True)
class VersionedRollbackResult:
    """Outcome of a version-guarded tombstone rollback (service-level analog of the WAL lock)."""

    accepted: bool
    error_code: str
    rollback_receipt: AbortRollbackReceipt | None
    current_isolated_slot_ids: tuple[str, ...]
    state_preserved: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "error_code": self.error_code,
            "state_preserved": self.state_preserved,
            "current_isolated_slot_ids": list(self.current_isolated_slot_ids),
            "rollback_receipt": self.rollback_receipt.to_dict() if self.rollback_receipt else None,
        }


def compute_tombstone_digest(entries: list[TombstoneEntry]) -> str:
    payload = [e.to_dict() for e in sorted(entries, key=lambda x: (x.slot_id, x.abort_id))]
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


# Naming aliases for scheduler/audit consumers that refer to the late-fault verdict by name.
LateFaultAdjudicationReceipt = AdjudicationReceipt
BalanceAdjudicationReceipt = AdjudicationReceipt
LateFaultRecord = BalanceAbortOrder
