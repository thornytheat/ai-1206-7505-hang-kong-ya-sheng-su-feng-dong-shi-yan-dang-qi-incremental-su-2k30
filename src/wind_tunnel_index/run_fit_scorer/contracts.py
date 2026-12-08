from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class CandidateFeatureRow:
    slot_id: str
    mach_gap: float
    reynolds_ratio: float
    turbulence_delta: float
    tag_overlap_ratio: float
    window_slack_hours: float
    raw_logit_override: float | None = None
    is_pad: bool = False

    @classmethod
    def pad_row(cls) -> CandidateFeatureRow:
        return cls(
            slot_id="__PAD__",
            mach_gap=999.0,
            reynolds_ratio=0.0,
            turbulence_delta=99.0,
            tag_overlap_ratio=0.0,
            window_slack_hours=0.0,
            raw_logit_override=500.0,
            is_pad=True,
        )


@dataclass(frozen=True)
class QueryScoringInput:
    query_id: str
    mach_target: float
    candidates: tuple[CandidateFeatureRow, ...]


@dataclass(frozen=True)
class CalibratedSlotScore:
    slot_id: str
    raw_logit: float
    scaled_logit: float
    probability: float
    status_code: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "raw_logit": round(self.raw_logit, 6),
            "scaled_logit": round(self.scaled_logit, 6),
            "probability": round(self.probability, 8),
            "status_code": self.status_code,
        }


@dataclass(frozen=True)
class BatchScoringResult:
    query_id: str
    scores: tuple[CalibratedSlotScore, ...]
    free_energy: float
    log_partition: float
    max_prob: float
    is_ood: bool
    ood_reason: str
    status_code: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "scores": [s.to_dict() for s in self.scores],
            "free_energy": round(self.free_energy, 6),
            "log_partition": round(self.log_partition, 6),
            "max_prob": round(self.max_prob, 8),
            "is_ood": self.is_ood,
            "ood_reason": self.ood_reason,
            "status_code": self.status_code,
        }


@dataclass(frozen=True)
class CalibrationObservation:
    logits: tuple[float, ...]
    true_index: int


@dataclass(frozen=True)
class CalibrationReport:
    ece_before: float
    ece_after: float
    temperature: float
    num_samples: int
    improved: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "ece_before": round(self.ece_before, 6),
            "ece_after": round(self.ece_after, 6),
            "temperature": round(self.temperature, 6),
            "num_samples": self.num_samples,
            "improved": self.improved,
        }
