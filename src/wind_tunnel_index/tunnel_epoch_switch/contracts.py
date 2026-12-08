from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from typing import Any


@dataclass(frozen=True)
class EpochState:
    epoch_id: str
    epoch_version: int
    config_hash: str
    active_segment_id: str
    slot_count: int
    tombstone_count: int
    status: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "epoch_version": self.epoch_version,
            "config_hash": self.config_hash,
            "active_segment_id": self.active_segment_id,
            "slot_count": self.slot_count,
            "tombstone_count": self.tombstone_count,
            "status": self.status,
        }


@dataclass(frozen=True)
class EpochSwitchRequest:
    target_epoch_id: str
    expected_version: int
    segment_id: str
    segment_digest: str
    tombstone_digest: str
    slot_count: int
    tombstone_count: int
    policy_params: dict[str, Any] = field(default_factory=dict)
    actor: str = "aero-scheduler"
    reason: str = "incremental-publish"


@dataclass(frozen=True)
class EpochRollbackRequest:
    rollback_to_epoch_id: str
    expected_version: int
    abort_id: str
    actor: str = "balance-safety-guard"
    reason: str = "balance-fault-rollback"


@dataclass(frozen=True)
class InvalidationBroadcast:
    epoch_id: str
    new_config_hash: str
    acks: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "new_config_hash": self.new_config_hash,
            "acks": list(self.acks),
        }


@dataclass(frozen=True)
class EpochSwitchOutcome:
    accepted: bool
    state: EpochState
    broadcast: InvalidationBroadcast | None
    error_code: str
    degraded_wal_fallback: bool = False
    wal_degraded_reason: str = ""
    # Coordinated balance-tombstone rollback receipt attached by the pipeline entry point.
    balance_rollback: dict[str, Any] | None = None
    # True when a version/epoch rejection left the previous abort isolation state untouched.
    tombstone_state_preserved: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "state": self.state.to_dict(),
            "broadcast": self.broadcast.to_dict() if self.broadcast else None,
            "error_code": self.error_code,
            "degraded_wal_fallback": self.degraded_wal_fallback,
            "wal_degraded_reason": self.wal_degraded_reason,
            "balance_rollback": self.balance_rollback,
            "tombstone_state_preserved": self.tombstone_state_preserved,
        }


def compute_epoch_config_hash(
    code_version: str,
    epoch_id: str,
    segment_digest: str,
    tombstone_digest: str,
    policy_params: dict[str, Any],
) -> str:
    canonical = {
        "code_version": code_version,
        "epoch_id": epoch_id,
        "segment_digest": segment_digest,
        "tombstone_digest": tombstone_digest,
        "policy_params": policy_params,
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()
