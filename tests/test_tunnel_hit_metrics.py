from __future__ import annotations

import math
import unittest

from wind_tunnel_index.tunnel_hit_metrics import (
    QueryEvalCase,
    QueryEvalStatus,
    TunnelHitMetricsService,
)


class TestTunnelHitMetrics(unittest.TestCase):
    def test_mrr_ndcg_recall_exact_computation(self) -> None:
        svc = TunnelHitMetricsService()
        case = QueryEvalCase(
            query_id="Q1",
            predicted_slot_ids=("S_MISS", "S_REL1", "S_REL2"),
            relevant_slot_ids=("S_REL1", "S_REL2"),
            relevance_grades={"S_REL1": 2.0, "S_REL2": 1.0},
            bucket_name="high-subsonic",
        )
        res = svc.evaluate_query(case, k=3)
        self.assertEqual(res.status, QueryEvalStatus.OK)
        self.assertAlmostEqual(res.mrr, 0.5, places=6)
        self.assertAlmostEqual(res.recall_at_k, 1.0, places=6)
        dcg = (3.0 / math.log2(3.0)) + (1.0 / math.log2(4.0))
        idcg = (3.0 / math.log2(2.0)) + (1.0 / math.log2(3.0))
        self.assertAlmostEqual(res.ndcg_at_k, dcg / idcg, places=6)

    def test_empty_relevant_empty_pred_and_all_negative_bucket(self) -> None:
        svc = TunnelHitMetricsService()
        cases = [
            QueryEvalCase("Q-OK", ("S1", "S2"), ("S1",), {"S1": 1.0}, "subsonic-ok"),
            QueryEvalCase("Q-EMPTY-REL", ("S1", "S2"), (), {}, "subsonic-ok"),
            QueryEvalCase("Q-EMPTY-PRED", (), ("S9",), {"S9": 1.0}, "subsonic-ok"),
            QueryEvalCase("Q-ALL-NEG-1", ("S1",), (), {}, "all-neg"),
            QueryEvalCase("Q-ALL-NEG-2", ("S2",), (), {}, "all-neg"),
        ]
        summary = svc.evaluate_suite(cases, k=3)
        self.assertEqual(summary.total_queries, 5)
        self.assertEqual(summary.evaluated_queries, 2)
        self.assertEqual(summary.empty_relevant_count, 1)
        self.assertEqual(summary.empty_prediction_count, 1)
        self.assertEqual(summary.all_negative_bucket_count, 1)
        self.assertAlmostEqual(summary.mean_mrr, 0.5, places=6)
        self.assertAlmostEqual(summary.mean_recall_at_k, 0.5, places=6)

        by_status = {q.query_id: q.status for q in summary.per_query}
        self.assertEqual(by_status["Q-EMPTY-REL"], QueryEvalStatus.EMPTY_RELEVANT_SET)
        self.assertEqual(by_status["Q-EMPTY-PRED"], QueryEvalStatus.EMPTY_PREDICTIONS)
        self.assertEqual(by_status["Q-ALL-NEG-1"], QueryEvalStatus.ALL_NEGATIVE_BUCKET)

    def test_duplicate_predictions_do_not_inflate_recall_or_ndcg(self) -> None:
        svc = TunnelHitMetricsService()
        case = QueryEvalCase(
            query_id="Q-DUP",
            predicted_slot_ids=("S1", "S1", "S1"),
            relevant_slot_ids=("S1", "S2"),
            relevance_grades={"S1": 1.0, "S2": 1.0},
        )
        res = svc.evaluate_query(case, k=3)
        self.assertAlmostEqual(res.recall_at_k, 0.5, places=6)
        self.assertLessEqual(res.ndcg_at_k, 1.0)

    def test_all_negative_suite_returns_zero_means_without_division_by_zero(self) -> None:
        svc = TunnelHitMetricsService()
        cases = [
            QueryEvalCase("N1", ("S1",), (), {}, "neg-bucket"),
            QueryEvalCase("N2", (), (), {}, "neg-bucket"),
        ]
        summary = svc.evaluate_suite(cases, k=5)
        self.assertEqual(summary.evaluated_queries, 0)
        self.assertEqual(summary.all_negative_bucket_count, 1)
        self.assertEqual(summary.mean_mrr, 0.0)
        self.assertEqual(summary.mean_ndcg_at_k, 0.0)
        self.assertEqual(summary.mean_recall_at_k, 0.0)

    def test_empty_suite_returns_zero_summary(self) -> None:
        svc = TunnelHitMetricsService()
        summary = svc.evaluate_suite([], k=3)
        self.assertEqual(summary.total_queries, 0)
        self.assertEqual(summary.mean_mrr, 0.0)

    def test_invalid_k_raises_value_error(self) -> None:
        svc = TunnelHitMetricsService()
        with self.assertRaises(ValueError):
            svc.evaluate_query(QueryEvalCase("Q", ("S1",), ("S1",)), k=0)
        with self.assertRaises(ValueError):
            svc.evaluate_suite([], k=-2)

    def test_cutoff_k_truncates_hits_beyond_k(self) -> None:
        svc = TunnelHitMetricsService()
        case = QueryEvalCase(
            query_id="Q-CUTOFF",
            predicted_slot_ids=("X1", "X2", "X3", "S_REL"),
            relevant_slot_ids=("S_REL",),
        )
        res = svc.evaluate_query(case, k=2)
        self.assertEqual(res.recall_at_k, 0.0)
        self.assertEqual(res.ndcg_at_k, 0.0)
        self.assertEqual(res.first_hit_rank, 4)
        self.assertAlmostEqual(res.mrr, 0.25, places=6)


if __name__ == "__main__":
    unittest.main()
