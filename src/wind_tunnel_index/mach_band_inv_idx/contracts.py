from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from typing import Any

from wind_tunnel_index.tunnel_delta_intake.contracts import NormalizedSlotRecord


@dataclass(frozen=True)
class SegmentPosting:
    slot_id: str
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
    exposure_pos: int
    sequence_no: int

    @classmethod
    def from_slot_record(cls, record: NormalizedSlotRecord) -> SegmentPosting:
        return cls(
            slot_id=record.slot_id,
            tunnel_unit=record.tunnel_unit,
            test_section=record.test_section,
            sting_mount=record.sting_mount,
            balance_id=record.balance_id,
            mach_min=record.mach_min,
            mach_max=record.mach_max,
            mach_mid=record.mach_mid,
            mach_band=record.mach_band,
            reynolds_m=record.reynolds_m,
            dynamic_pressure_kpa=record.dynamic_pressure_kpa,
            turbulence_pct=record.turbulence_pct,
            acoustic_tags=record.acoustic_tags,
            start_epoch_s=record.start_epoch_s,
            end_epoch_s=record.end_epoch_s,
            exposure_pos=record.exposure_pos,
            sequence_no=record.sequence_no,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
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
            "exposure_pos": self.exposure_pos,
            "sequence_no": self.sequence_no,
        }


@dataclass(frozen=True)
class InvertedSegment:
    segment_id: str
    epoch_id: str
    config_hash: str
    postings_by_slot: dict[str, SegmentPosting]
    mach_bucket_postings: dict[str, tuple[str, ...]]
    band_postings: dict[str, tuple[str, ...]]
    section_postings: dict[str, tuple[str, ...]]
    mount_postings: dict[str, tuple[str, ...]]
    tag_postings: dict[str, tuple[str, ...]]
    segment_digest: str


@dataclass(frozen=True)
class InvQuerySpec:
    mach_target: float
    reynolds_min: float = 0.0
    test_section: str = ""
    sting_mount: str = ""
    required_tags: tuple[str, ...] = ()
    window_start_s: int | None = None
    window_end_s: int | None = None

    def cache_key_payload(self) -> dict[str, Any]:
        return {
            "mach_target": round(self.mach_target, 6),
            "reynolds_min": round(self.reynolds_min, 6),
            "test_section": self.test_section,
            "sting_mount": self.sting_mount,
            "required_tags": sorted(set(self.required_tags)),
            "window_start_s": self.window_start_s,
            "window_end_s": self.window_end_s,
        }


@dataclass(frozen=True)
class MachMatchHit:
    slot_id: str
    mach_bm25_score: float
    mach_overlap_ratio: float
    matched_terms: tuple[str, ...]
    segment_id: str


@dataclass(frozen=True)
class SegmentMergeSummary:
    segment_id: str
    epoch_id: str
    config_hash: str
    total_postings: int
    upserted_count: int
    purged_count: int
    segment_digest: str


@dataclass(frozen=True)
class CacheInvalidationAck:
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


def compute_segment_digest(postings: dict[str, SegmentPosting]) -> str:
    serialized = [postings[k].to_dict() for k in sorted(postings)]
    encoded = json.dumps(serialized, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()
