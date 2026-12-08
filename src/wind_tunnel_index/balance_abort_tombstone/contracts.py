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

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> BalanceAbortOrder:
        sev_raw = str(payload.get("severity", "SCHEDULE_REVOKE")).strip().upper()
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
        )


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
        }


@dataclass(frozen=True)
class WindowConflictCheck:
    overlaps: bool
    boundary_touch_only: bool
    slot_a: str
    slot_b: str
    overlap_seconds: int


@dataclass(frozen=True)
class AbortRollbackReceipt:
    abort_id: str
    balance_id: str
    revoked_slot_ids: tuple[str, ...] = field(default_factory=tuple)
    preserved_adjacent_ids: tuple[str, ...] = field(default_factory=tuple)
    active_tombstone_count: int = 0
    restored_epoch: str = ""
    receipt_digest: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "abort_id": self.abort_id,
            "balance_id": self.balance_id,
            "revoked_slot_ids": list(self.revoked_slot_ids),
            "preserved_adjacent_ids": list(self.preserved_adjacent_ids),
            "active_tombstone_count": self.active_tombstone_count,
            "restored_epoch": self.restored_epoch,
            "receipt_digest": self.receipt_digest,
        }


def compute_tombstone_digest(entries: list[TombstoneEntry]) -> str:
    payload = [e.to_dict() for e in sorted(entries, key=lambda x: (x.slot_id, x.abort_id))]
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()
