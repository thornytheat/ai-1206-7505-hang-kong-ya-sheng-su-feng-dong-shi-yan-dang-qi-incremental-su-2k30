from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class QueryEvalStatus(str, Enum):
    OK = "OK"
    EMPTY_RELEVANT_SET = "EMPTY_RELEVANT_SET"
    EMPTY_PREDICTIONS = "EMPTY_PREDICTIONS"
    ALL_NEGATIVE_BUCKET = "ALL_NEGATIVE_BUCKET"


@dataclass(frozen=True)
class QueryEvalCase:
    query_id: str
    predicted_slot_ids: tuple[str, ...]
    relevant_slot_ids: tuple[str, ...]
    relevance_grades: dict[str, float] = field(default_factory=dict)
    bucket_name: str = "default"

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> QueryEvalCase:
        preds = tuple(str(x).strip() for x in payload.get("predicted_slot_ids", []) if str(x).strip())
        rels = tuple(str(x).strip() for x in payload.get("relevant_slot_ids", []) if str(x).strip())
        grades_raw = payload.get("relevance_grades") or {}
        grades = {str(k).strip(): float(v) for k, v in grades_raw.items() if str(k).strip()}
        return cls(
            query_id=str(payload["query_id"]).strip(),
            predicted_slot_ids=preds,
            relevant_slot_ids=rels,
            relevance_grades=grades,
            bucket_name=str(payload.get("bucket_name", "default")).strip() or "default",
        )


@dataclass(frozen=True)
class QueryMetricResult:
    query_id: str
    status: QueryEvalStatus
    mrr: float
    ndcg_at_k: float
    recall_at_k: float
    first_hit_rank: int | None
    hit_count: int
    relevant_count: int
    bucket_name: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "status": self.status.value,
            "mrr": round(self.mrr, 6),
            "ndcg_at_k": round(self.ndcg_at_k, 6),
            "recall_at_k": round(self.recall_at_k, 6),
            "first_hit_rank": self.first_hit_rank,
            "hit_count": self.hit_count,
            "relevant_count": self.relevant_count,
            "bucket_name": self.bucket_name,
        }


@dataclass(frozen=True)
class BucketMetricStats:
    bucket_name: str
    query_count: int
    positive_query_count: int
    all_negative_only: bool
    mean_mrr: float
    mean_ndcg_at_k: float
    mean_recall_at_k: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket_name": self.bucket_name,
            "query_count": self.query_count,
            "positive_query_count": self.positive_query_count,
            "all_negative_only": self.all_negative_only,
            "mean_mrr": round(self.mean_mrr, 6),
            "mean_ndcg_at_k": round(self.mean_ndcg_at_k, 6),
            "mean_recall_at_k": round(self.mean_recall_at_k, 6),
        }


@dataclass(frozen=True)
class EvalSuiteSummary:
    k: int
    total_queries: int
    evaluated_queries: int
    empty_relevant_count: int
    empty_prediction_count: int
    all_negative_bucket_count: int
    mean_mrr: float
    mean_ndcg_at_k: float
    mean_recall_at_k: float
    bucket_breakdown: tuple[BucketMetricStats, ...]
    per_query: tuple[QueryMetricResult, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "k": self.k,
            "total_queries": self.total_queries,
            "evaluated_queries": self.evaluated_queries,
            "empty_relevant_count": self.empty_relevant_count,
            "empty_prediction_count": self.empty_prediction_count,
            "all_negative_bucket_count": self.all_negative_bucket_count,
            "mean_mrr": round(self.mean_mrr, 6),
            "mean_ndcg_at_k": round(self.mean_ndcg_at_k, 6),
            "mean_recall_at_k": round(self.mean_recall_at_k, 6),
            "bucket_breakdown": [b.to_dict() for b in self.bucket_breakdown],
            "per_query": [q.to_dict() for q in self.per_query],
        }
