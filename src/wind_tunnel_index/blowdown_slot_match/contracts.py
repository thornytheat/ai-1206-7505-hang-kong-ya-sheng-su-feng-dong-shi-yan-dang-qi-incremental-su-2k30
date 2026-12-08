from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class RrfFusionPolicy:
    rrf_k: int = 60
    mach_weight: float = 1.0
    acoustic_weight: float = 1.0
    ips_decay: float = 0.85
    ips_min_propensity: float = 0.20
    code_version: str = "wind-tunnel-index/1.0.0"

    @classmethod
    def from_policy_dict(cls, policy: dict[str, Any]) -> RrfFusionPolicy:
        return cls(
            rrf_k=max(1, int(policy.get("rrf_k", 60))),
            mach_weight=float(policy.get("mach_weight", 1.0)),
            acoustic_weight=float(policy.get("acoustic_weight", 1.0)),
            ips_decay=float(policy.get("ips_decay", 0.85)),
            ips_min_propensity=float(policy.get("ips_min_propensity", 0.20)),
            code_version=str(policy.get("code_version", "wind-tunnel-index/1.0.0")),
        )


@dataclass(frozen=True)
class RetrievalQuery:
    query_id: str
    mach_target: float
    reynolds_min: float = 0.0
    test_section: str = ""
    sting_mount: str = ""
    acoustic_tags: tuple[str, ...] = ()
    window_start_utc: str = ""
    window_end_utc: str = ""
    top_k: int = 5
    mach_score_scale: float = 1.0
    acoustic_score_scale: float = 1.0

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> RetrievalQuery:
        tags = tuple(
            str(t).strip().lower()
            for t in payload.get("acoustic_tags", [])
            if str(t).strip()
        )
        return cls(
            query_id=str(payload.get("query_id", "Q-ANON")).strip(),
            mach_target=float(payload["mach_target"]),
            reynolds_min=float(payload.get("reynolds_min", 0.0)),
            test_section=str(payload.get("test_section", "")).strip(),
            sting_mount=str(payload.get("sting_mount", "")).strip(),
            acoustic_tags=tags,
            window_start_utc=str(payload.get("window_start_utc", "")).strip(),
            window_end_utc=str(payload.get("window_end_utc", "")).strip(),
            top_k=max(1, int(payload.get("top_k", 5))),
            mach_score_scale=float(payload.get("mach_score_scale", 1.0)),
            acoustic_score_scale=float(payload.get("acoustic_score_scale", 1.0)),
        )

    def cache_fingerprint_dict(self) -> dict[str, Any]:
        return {
            "mach_target": round(self.mach_target, 6),
            "reynolds_min": round(self.reynolds_min, 6),
            "test_section": self.test_section,
            "sting_mount": self.sting_mount,
            "acoustic_tags": sorted(set(self.acoustic_tags)),
            "window_start_utc": self.window_start_utc,
            "window_end_utc": self.window_end_utc,
            "top_k": self.top_k,
        }


@dataclass(frozen=True)
class RetrieverSignal:
    slot_id: str
    mach_raw_score: float
    acoustic_raw_score: float
    mach_rank: int | None
    acoustic_rank: int | None
    ips_weight: float
    rrf_score: float
    calibrated_prob: float
    free_energy: float
    is_ood: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "mach_raw_score": round(self.mach_raw_score, 6),
            "acoustic_raw_score": round(self.acoustic_raw_score, 6),
            "mach_rank": self.mach_rank,
            "acoustic_rank": self.acoustic_rank,
            "ips_weight": round(self.ips_weight, 6),
            "rrf_score": round(self.rrf_score, 8),
            "calibrated_prob": round(self.calibrated_prob, 8),
            "free_energy": round(self.free_energy, 6),
            "is_ood": self.is_ood,
        }


@dataclass(frozen=True)
class MatchResponse:
    query_id: str
    epoch_id: str
    config_hash: str
    results: tuple[RetrieverSignal, ...] = field(default_factory=tuple)
    rejected_ood: bool = False
    ood_reason: str = ""
    cache_hit: bool = False
    status_code: str = "OK"

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "results": [r.to_dict() for r in self.results],
            "rejected_ood": self.rejected_ood,
            "ood_reason": self.ood_reason,
            "cache_hit": self.cache_hit,
            "status_code": self.status_code,
        }


@dataclass(frozen=True)
class MatchCacheAck:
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
