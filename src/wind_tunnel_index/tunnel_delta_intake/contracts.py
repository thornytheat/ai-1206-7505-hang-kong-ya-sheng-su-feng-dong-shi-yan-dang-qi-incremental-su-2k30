from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import hashlib
import json
from typing import Any


class DeltaOperation(str, Enum):
    UPSERT = "UPSERT"
    EXTEND_WINDOW = "EXTEND_WINDOW"
    REVOKE_SLOT = "REVOKE_SLOT"


class DeltaRejectionCode(str, Enum):
    INVALID_MACH_RANGE = "INVALID_MACH_RANGE"
    INVALID_REYNOLDS = "INVALID_REYNOLDS"
    INVALID_DYNAMIC_PRESSURE = "INVALID_DYNAMIC_PRESSURE"
    INVALID_TURBULENCE = "INVALID_TURBULENCE"
    INVALID_TIME_WINDOW = "INVALID_TIME_WINDOW"
    UNKNOWN_TEST_SECTION = "UNKNOWN_TEST_SECTION"
    UNKNOWN_STING_MOUNT = "UNKNOWN_STING_MOUNT"
    DUPLICATE_SEQUENCE_CONFLICT = "DUPLICATE_SEQUENCE_CONFLICT"
    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
    INVALID_OPERATION = "INVALID_OPERATION"


@dataclass(frozen=True)
class TunnelPolicyBounds:
    mach_min_limit: float = 0.15
    mach_max_limit: float = 0.85
    reynolds_min_limit: float = 0.5
    reynolds_max_limit: float = 18.0
    dynamic_pressure_min: float = 1.5
    dynamic_pressure_max: float = 85.0
    turbulence_min: float = 0.02
    turbulence_max: float = 4.5
    valid_test_sections: tuple[str, ...] = (
        "2.4m-closed",
        "1.8m-slotted",
        "3.0m-low-turb",
    )
    valid_sting_mounts: tuple[str, ...] = (
        "rear-sting",
        "belly-strut",
        "half-model-wall",
        "wire-suspension",
    )

    @classmethod
    def from_policy_dict(cls, policy: dict[str, Any]) -> TunnelPolicyBounds:
        mach_range = policy.get("subsonic_mach_range", [0.15, 0.85])
        re_range = policy.get("reynolds_million_range", [0.5, 18.0])
        q_range = policy.get("dynamic_pressure_kpa_range", [1.5, 85.0])
        turb_range = policy.get("turbulence_pct_range", [0.02, 4.5])
        sections = tuple(policy.get("valid_test_sections", (
            "2.4m-closed", "1.8m-slotted", "3.0m-low-turb",
        )))
        mounts = tuple(policy.get("valid_sting_mounts", (
            "rear-sting", "belly-strut", "half-model-wall", "wire-suspension",
        )))
        return cls(
            mach_min_limit=float(mach_range[0]),
            mach_max_limit=float(mach_range[1]),
            reynolds_min_limit=float(re_range[0]),
            reynolds_max_limit=float(re_range[1]),
            dynamic_pressure_min=float(q_range[0]),
            dynamic_pressure_max=float(q_range[1]),
            turbulence_min=float(turb_range[0]),
            turbulence_max=float(turb_range[1]),
            valid_test_sections=sections,
            valid_sting_mounts=mounts,
        )


@dataclass(frozen=True)
class BlowdownDeltaEvent:
    event_id: str
    sequence_no: int
    slot_id: str
    op: str
    tunnel_unit: str
    test_section: str
    sting_mount: str
    balance_id: str
    mach_min: float
    mach_max: float
    reynolds_m: float
    dynamic_pressure_kpa: float
    turbulence_pct: float
    acoustic_tags: tuple[str, ...]
    start_utc: str
    end_utc: str
    source_ts_utc: str
    exposure_pos: int = 1

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> BlowdownDeltaEvent:
        tags = tuple(str(t).strip().lower() for t in payload.get("acoustic_tags", []) if str(t).strip())
        return cls(
            event_id=str(payload.get("event_id", "")).strip(),
            sequence_no=int(payload.get("sequence_no", -1)),
            slot_id=str(payload.get("slot_id", "")).strip(),
            op=str(payload.get("op", "UPSERT")).strip().upper(),
            tunnel_unit=str(payload.get("tunnel_unit", "")).strip(),
            test_section=str(payload.get("test_section", "")).strip(),
            sting_mount=str(payload.get("sting_mount", "")).strip(),
            balance_id=str(payload.get("balance_id", "")).strip(),
            mach_min=float(payload.get("mach_min", 0.0)),
            mach_max=float(payload.get("mach_max", 0.0)),
            reynolds_m=float(payload.get("reynolds_m", 0.0)),
            dynamic_pressure_kpa=float(payload.get("dynamic_pressure_kpa", 0.0)),
            turbulence_pct=float(payload.get("turbulence_pct", 0.0)),
            acoustic_tags=tags,
            start_utc=str(payload.get("start_utc", "")).strip(),
            end_utc=str(payload.get("end_utc", "")).strip(),
            source_ts_utc=str(payload.get("source_ts_utc", "")).strip(),
            exposure_pos=max(1, int(payload.get("exposure_pos", 1))),
        )


@dataclass(frozen=True)
class NormalizedSlotRecord:
    slot_id: str
    sequence_no: int
    op: DeltaOperation
    tunnel_unit: str
    test_section: str
    sting_mount: str
    balance_id: str
    mach_min: float
    mach_max: float
    mach_mid: float
    mach_band: str
    reynolds_m: float
    dynamic_pressure_kpa: float
    turbulence_pct: float
    acoustic_tags: tuple[str, ...]
    start_epoch_s: int
    end_epoch_s: int
    start_utc: str
    end_utc: str
    source_epoch_s: int
    exposure_pos: int
    payload_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "sequence_no": self.sequence_no,
            "op": self.op.value,
            "tunnel_unit": self.tunnel_unit,
            "test_section": self.test_section,
            "sting_mount": self.sting_mount,
            "balance_id": self.balance_id,
            "mach_min": self.mach_min,
            "mach_max": self.mach_max,
            "mach_mid": self.mach_mid,
            "mach_band": self.mach_band,
            "reynolds_m": self.reynolds_m,
            "dynamic_pressure_kpa": self.dynamic_pressure_kpa,
            "turbulence_pct": self.turbulence_pct,
            "acoustic_tags": list(self.acoustic_tags),
            "start_epoch_s": self.start_epoch_s,
            "end_epoch_s": self.end_epoch_s,
            "start_utc": self.start_utc,
            "end_utc": self.end_utc,
            "source_epoch_s": self.source_epoch_s,
            "exposure_pos": self.exposure_pos,
            "payload_digest": self.payload_digest,
        }


@dataclass(frozen=True)
class DeltaRejection:
    event_id: str
    sequence_no: int
    slot_id: str
    code: DeltaRejectionCode
    detail: str


@dataclass(frozen=True)
class DeltaBatchReport:
    accepted: tuple[NormalizedSlotRecord, ...] = field(default_factory=tuple)
    dedup_replayed: tuple[str, ...] = field(default_factory=tuple)
    rejected: tuple[DeltaRejection, ...] = field(default_factory=tuple)
    conflicts: tuple[DeltaRejection, ...] = field(default_factory=tuple)
    high_watermark_seq: int = 0
    batch_digest: str = ""

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "accepted_count": len(self.accepted),
            "dedup_replayed_count": len(self.dedup_replayed),
            "rejected_count": len(self.rejected),
            "conflict_count": len(self.conflicts),
            "high_watermark_seq": self.high_watermark_seq,
            "batch_digest": self.batch_digest,
            "rejection_codes": [r.code.value for r in self.rejected],
            "conflict_codes": [c.code.value for c in self.conflicts],
        }


def compute_canonical_digest(data: dict[str, Any]) -> str:
    encoded = json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()
