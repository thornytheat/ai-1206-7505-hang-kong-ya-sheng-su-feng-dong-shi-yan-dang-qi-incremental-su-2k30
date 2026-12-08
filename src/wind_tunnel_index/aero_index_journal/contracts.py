from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import hashlib
import json
from typing import Any


class JournalAction(str, Enum):
    EPOCH_PUBLISH = "EPOCH_PUBLISH"
    BALANCE_ABORT_ROLLBACK = "BALANCE_ABORT_ROLLBACK"
    BALANCE_ADJUDICATION = "BALANCE_ADJUDICATION"
    SEGMENT_MERGE = "SEGMENT_MERGE"
    POLICY_UPDATE = "POLICY_UPDATE"


@dataclass(frozen=True)
class JournalEntry:
    seq_no: int
    epoch_id: str
    action: JournalAction
    config_hash: str
    prev_entry_hash: str
    entry_hash: str
    payload_summary: dict[str, Any]
    recorded_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq_no": self.seq_no,
            "epoch_id": self.epoch_id,
            "action": self.action.value,
            "config_hash": self.config_hash,
            "prev_entry_hash": self.prev_entry_hash,
            "entry_hash": self.entry_hash,
            "payload_summary": self.payload_summary,
            "recorded_utc": self.recorded_utc,
        }


@dataclass(frozen=True)
class JournalVerification:
    valid: bool
    checked_entries: int
    broken_seq: int | None
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "checked_entries": self.checked_entries,
            "broken_seq": self.broken_seq,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class ExportReceipt:
    export_path: str
    sha256_hex: str
    byte_size: int
    epoch_id: str
    config_hash: str
    degraded_fallback: bool
    status_code: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "export_path": self.export_path,
            "sha256_hex": self.sha256_hex,
            "byte_size": self.byte_size,
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "degraded_fallback": self.degraded_fallback,
            "status_code": self.status_code,
        }


@dataclass(frozen=True)
class JournalCacheAck:
    module_name: str
    previous_config_hash: str
    new_config_hash: str
    evicted_entries: int
    epoch_id: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "module_name": self.module_name,
            "previous_config_hash": self.previous_config_hash,
            "new_config_hash": self.new_config_hash,
            "evicted_entries": self.evicted_entries,
            "epoch_id": self.epoch_id,
        }


def compute_journal_entry_hash(
    seq_no: int,
    epoch_id: str,
    action: JournalAction,
    config_hash: str,
    prev_entry_hash: str,
    payload_summary: dict[str, Any],
    recorded_utc: str,
) -> str:
    canonical = {
        "seq_no": seq_no,
        "epoch_id": epoch_id,
        "action": action.value,
        "config_hash": config_hash,
        "prev_entry_hash": prev_entry_hash,
        "payload_summary": payload_summary,
        "recorded_utc": recorded_utc,
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()
