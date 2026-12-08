from __future__ import annotations

import math
from typing import Any, Iterable

from .contracts import (
    BucketMetricStats,
    EvalSuiteSummary,
    QueryEvalCase,
    QueryEvalStatus,
    QueryMetricResult,
)


def _dedupe_preserve_order(items: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            result.append(item)
    return result


def _dcg_at_k(ranked_gains: list[float], k: int) -> float:
    total = 0.0
    for idx, gain in enumerate(ranked_gains[:k], start=1):
        if gain > 0.0:
            total += ((2.0 ** gain) - 1.0) / math.log2(idx + 1.0)
    return total


class TunnelHitMetricsService:
    """Offline retrieval evaluation (MRR, NDCG@k, Recall@k) with safe empty/all-negative bucket handling."""

    def evaluate_query(
        self,
        case: QueryEvalCase,
        k: int = 5,
        bucket_has_positives: bool = True,
    ) -> QueryMetricResult:
        if k <= 0:
            raise ValueError(f"k must be positive, got {k}")

        unique_relevant = set(case.relevant_slot_ids)
        unique_preds = _dedupe_preserve_order(case.predicted_slot_ids)

        if not unique_relevant:
            status = (
                QueryEvalStatus.ALL_NEGATIVE_BUCKET
                if not bucket_has_positives
                else QueryEvalStatus.EMPTY_RELEVANT_SET
            )
            return QueryMetricResult(
                query_id=case.query_id,
                status=status,
                mrr=0.0,
                ndcg_at_k=0.0,
                recall_at_k=0.0,
                first_hit_rank=None,
                hit_count=0,
                relevant_count=0,
                bucket_name=case.bucket_name,
            )

        if not unique_preds:
            return QueryMetricResult(
                query_id=case.query_id,
                status=QueryEvalStatus.EMPTY_PREDICTIONS,
                mrr=0.0,
                ndcg_at_k=0.0,
                recall_at_k=0.0,
                first_hit_rank=None,
                hit_count=0,
                relevant_count=len(unique_relevant),
                bucket_name=case.bucket_name,
            )

        grades: dict[str, float] = {}
        for slot_id in unique_relevant:
            grade = float(case.relevance_grades.get(slot_id, 1.0))
            grades[slot_id] = max(0.0, grade)

        first_hit_rank: int | None = None
        for rank, slot_id in enumerate(unique_preds, start=1):
            if slot_id in unique_relevant and grades.get(slot_id, 0.0) > 0.0:
                first_hit_rank = rank
                break
        mrr = (1.0 / first_hit_rank) if first_hit_rank is not None else 0.0

        top_k_preds = unique_preds[:k]
        hits_at_k = sum(1 for sid in top_k_preds if sid in unique_relevant)
        recall_at_k = hits_at_k / float(len(unique_relevant))

        pred_gains = [grades.get(sid, 0.0) for sid in top_k_preds]
        ideal_gains = sorted(grades.values(), reverse=True)
        idcg = _dcg_at_k(ideal_gains, k)
        ndcg_at_k = (_dcg_at_k(pred_gains, k) / idcg) if idcg > 0.0 else 0.0

        return QueryMetricResult(
            query_id=case.query_id,
            status=QueryEvalStatus.OK,
            mrr=mrr,
            ndcg_at_k=ndcg_at_k,
            recall_at_k=recall_at_k,
            first_hit_rank=first_hit_rank,
            hit_count=hits_at_k,
            relevant_count=len(unique_relevant),
            bucket_name=case.bucket_name,
        )

    def evaluate_suite(
        self, cases: Iterable[QueryEvalCase], k: int = 5
    ) -> EvalSuiteSummary:
        if k <= 0:
            raise ValueError(f"k must be positive, got {k}")

        case_list = list(cases)
        if not case_list:
            return EvalSuiteSummary(
                k=k,
                total_queries=0,
                evaluated_queries=0,
                empty_relevant_count=0,
                empty_prediction_count=0,
                all_negative_bucket_count=0,
                mean_mrr=0.0,
                mean_ndcg_at_k=0.0,
                mean_recall_at_k=0.0,
                bucket_breakdown=(),
                per_query=(),
            )

        bucket_positives: dict[str, bool] = {}
        for case in case_list:
            has_pos = len(case.relevant_slot_ids) > 0
            bucket_positives[case.bucket_name] = (
                bucket_positives.get(case.bucket_name, False) or has_pos
            )

        per_query: list[QueryMetricResult] = []
        for case in case_list:
            res = self.evaluate_query(
                case,
                k=k,
                bucket_has_positives=bucket_positives.get(case.bucket_name, False),
            )
            per_query.append(res)

        evaluable = [
            r
            for r in per_query
            if r.status in {QueryEvalStatus.OK, QueryEvalStatus.EMPTY_PREDICTIONS}
        ]
        empty_rel = sum(
            1 for r in per_query if r.status == QueryEvalStatus.EMPTY_RELEVANT_SET
        )
        empty_pred = sum(
            1 for r in per_query if r.status == QueryEvalStatus.EMPTY_PREDICTIONS
        )

        if evaluable:
            mean_mrr = sum(r.mrr for r in evaluable) / len(evaluable)
            mean_ndcg = sum(r.ndcg_at_k for r in evaluable) / len(evaluable)
            mean_recall = sum(r.recall_at_k for r in evaluable) / len(evaluable)
        else:
            mean_mrr = 0.0
            mean_ndcg = 0.0
            mean_recall = 0.0

        by_bucket: dict[str, list[QueryMetricResult]] = {}
        for r in per_query:
            by_bucket.setdefault(r.bucket_name, []).append(r)

        bucket_stats: list[BucketMetricStats] = []
        all_negative_bucket_count = 0
        for bucket_name in sorted(by_bucket):
            rows = by_bucket[bucket_name]
            pos_rows = [
                r
                for r in rows
                if r.status in {QueryEvalStatus.OK, QueryEvalStatus.EMPTY_PREDICTIONS}
            ]
            all_neg = len(pos_rows) == 0
            if all_neg:
                all_negative_bucket_count += 1
                b_mrr, b_ndcg, b_rec = 0.0, 0.0, 0.0
            else:
                b_mrr = sum(r.mrr for r in pos_rows) / len(pos_rows)
                b_ndcg = sum(r.ndcg_at_k for r in pos_rows) / len(pos_rows)
                b_rec = sum(r.recall_at_k for r in pos_rows) / len(pos_rows)
            bucket_stats.append(
                BucketMetricStats(
                    bucket_name=bucket_name,
                    query_count=len(rows),
                    positive_query_count=len(pos_rows),
                    all_negative_only=all_neg,
                    mean_mrr=b_mrr,
                    mean_ndcg_at_k=b_ndcg,
                    mean_recall_at_k=b_rec,
                )
            )

        return EvalSuiteSummary(
            k=k,
            total_queries=len(case_list),
            evaluated_queries=len(evaluable),
            empty_relevant_count=empty_rel,
            empty_prediction_count=empty_pred,
            all_negative_bucket_count=all_negative_bucket_count,
            mean_mrr=mean_mrr,
            mean_ndcg_at_k=mean_ndcg,
            mean_recall_at_k=mean_recall,
            bucket_breakdown=tuple(bucket_stats),
            per_query=tuple(per_query),
        )

    def evaluate_raw_dicts(
        self, raw_cases: Iterable[dict[str, Any]], k: int = 5
    ) -> EvalSuiteSummary:
        cases = [QueryEvalCase.from_dict(item) for item in raw_cases]
        return self.evaluate_suite(cases, k=k)
