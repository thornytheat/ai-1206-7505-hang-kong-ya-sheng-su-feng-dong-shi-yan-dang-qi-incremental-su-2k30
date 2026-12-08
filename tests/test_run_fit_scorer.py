from __future__ import annotations

import math
import unittest

from wind_tunnel_index.run_fit_scorer import (
    CalibrationObservation,
    CandidateFeatureRow,
    QueryScoringInput,
    RunFitScorerService,
    decimal_logsumexp_softmax_reference,
    shifted_logsumexp,
    shifted_softmax,
)


def _cand(slot_id: str, mach_gap: float, tag_ratio: float = 0.8, logit: float | None = None) -> CandidateFeatureRow:
    return CandidateFeatureRow(
        slot_id=slot_id,
        mach_gap=mach_gap,
        reynolds_ratio=1.1,
        turbulence_delta=0.05,
        tag_overlap_ratio=tag_ratio,
        window_slack_hours=2.0,
        raw_logit_override=logit,
        is_pad=False,
    )


class TestRunFitScorer(unittest.TestCase):
    def test_extreme_logits_plus_minus_500_decimal_parity(self) -> None:
        logits = [500.0, 498.5, -500.0, 495.0]
        lse = shifted_logsumexp(logits)
        probs = shifted_softmax(logits)
        ref_lse, ref_probs = decimal_logsumexp_softmax_reference(logits, precision=50)
        self.assertTrue(math.isfinite(lse))
        self.assertLess(abs(lse - ref_lse), 1e-6)
        self.assertAlmostEqual(sum(probs), 1.0, places=9)
        for p, rp in zip(probs, ref_probs):
            self.assertTrue(math.isfinite(p))
            self.assertLess(abs(p - rp), 1e-6)

    def test_negative_extreme_logits_underflow_protection(self) -> None:
        logits = [-500.0, -501.0, -505.0]
        lse = shifted_logsumexp(logits)
        probs = shifted_softmax(logits)
        ref_lse, ref_probs = decimal_logsumexp_softmax_reference(logits, precision=50)
        self.assertLess(abs(lse - ref_lse), 1e-6)
        self.assertAlmostEqual(sum(probs), 1.0, places=9)
        for p, rp in zip(probs, ref_probs):
            self.assertLess(abs(p - rp), 1e-6)

    def test_batch_1_equals_mixed_length_padded_batch_8(self) -> None:
        scorer = RunFitScorerService(temperature=1.35, energy_threshold=-1.0)
        queries = [
            QueryScoringInput("Q0", 0.65, (_cand("A0", 0.02, 0.9),)),
            QueryScoringInput("Q1", 0.68, (_cand("B0", 0.01, 0.8), _cand("B1", 0.08, 0.4))),
            QueryScoringInput("Q2", 0.50, (_cand("C0", 0.03), _cand("C1", 0.10), _cand("C2", 0.20))),
            QueryScoringInput("Q3", 0.72, (_cand("D0", 0.02), _cand("D1", 0.05), _cand("D2", 0.09), _cand("D3", 0.15))),
            QueryScoringInput("Q4", 0.30, (_cand("E0", 0.01), _cand("E1", 0.04))),
            QueryScoringInput("Q5", 0.42, (_cand("F0", 0.06), _cand("F1", 0.07), _cand("F2", 0.12))),
            QueryScoringInput("Q6", 0.77, (_cand("G0", 0.02),)),
            QueryScoringInput("Q7", 0.58, (_cand("H0", 0.01), _cand("H1", 0.03), _cand("H2", 0.07), _cand("H3", 0.11), _cand("H4", 0.19))),
        ]
        single_outputs = [scorer.score_single(q) for q in queries]
        padded_batch = scorer.pad_batch_inputs(queries, pad_width=8)
        self.assertTrue(all(len(item.candidates) == 8 for item in padded_batch))
        batch_outputs = scorer.score_batch(padded_batch)

        for single_res, batch_res in zip(single_outputs, batch_outputs):
            self.assertEqual(len(single_res.scores), len(batch_res.scores))
            self.assertLess(abs(single_res.free_energy - batch_res.free_energy), 1e-9)
            for s1, s2 in zip(single_res.scores, batch_res.scores):
                self.assertEqual(s1.slot_id, s2.slot_id)
                self.assertLess(abs(s1.probability - s2.probability), 1e-9)

    def test_temperature_calibration_reduces_ece_on_overconfident_logits(self) -> None:
        scorer = RunFitScorerService(temperature=2.2)
        observations = [
            CalibrationObservation(logits=(2.8, 0.2, -0.5), true_index=0),
            CalibrationObservation(logits=(2.6, 0.4, -0.1), true_index=1),
            CalibrationObservation(logits=(3.1, 0.1, -0.8), true_index=0),
            CalibrationObservation(logits=(2.9, 0.5, 0.0), true_index=1),
            CalibrationObservation(logits=(2.5, 0.3, -0.2), true_index=0),
            CalibrationObservation(logits=(2.7, 0.4, -0.3), true_index=0),
        ]
        report = scorer.evaluate_temperature_calibration(observations)
        self.assertTrue(report.improved)
        self.assertLess(report.ece_after, report.ece_before)

    def test_ood_free_energy_rejects_despite_high_softmax_prob(self) -> None:
        scorer = RunFitScorerService(temperature=1.35, energy_threshold=-2.0)
        # Logit difference yields softmax ~0.99, yet absolute energy E(x) > -2.0 triggers OOD
        ood_query = QueryScoringInput(
            query_id="Q-ENERGY-OOD",
            mach_target=0.68,
            candidates=(
                _cand("S1", 0.01, logit=0.5),
                _cand("S2", 0.25, logit=-4.5),
            ),
        )
        res = scorer.score_single(ood_query)
        self.assertGreater(res.max_prob, 0.95)
        self.assertTrue(res.is_ood)
        self.assertEqual(res.status_code, "OOD_REJECTED")

    def test_ood_mach_envelope_violation_rejected(self) -> None:
        scorer = RunFitScorerService(temperature=1.35, energy_threshold=10.0)
        supersonic = QueryScoringInput(
            query_id="Q-SUP",
            mach_target=1.25,
            candidates=(_cand("S1", 0.01, logit=5.0),),
        )
        res = scorer.score_single(supersonic)
        self.assertTrue(res.is_ood)
        self.assertIn("MACH_OUT_OF_SUBSONIC_ENVELOPE", res.ood_reason)

    def test_all_pad_candidates_returns_safe_ood_rejection(self) -> None:
        scorer = RunFitScorerService()
        q = QueryScoringInput(
            query_id="Q-PAD-ONLY",
            mach_target=0.50,
            candidates=(CandidateFeatureRow.pad_row(), CandidateFeatureRow.pad_row()),
        )
        res = scorer.score_single(q)
        self.assertTrue(res.is_ood)
        self.assertEqual(res.status_code, "OOD_REJECTED")
        self.assertEqual(res.scores, ())

    def test_non_finite_logit_rejected_explicitly(self) -> None:
        with self.assertRaises(ValueError):
            shifted_logsumexp([1.0, float("inf")])
        with self.assertRaises(ValueError):
            RunFitScorerService(temperature=0.0)


if __name__ == "__main__":
    unittest.main()
