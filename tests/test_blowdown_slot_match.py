from __future__ import annotations

import unittest

from wind_tunnel_index.balance_abort_tombstone import FaultSeverity, TombstoneEntry
from wind_tunnel_index.blowdown_slot_match import (
    BlowdownSlotMatchService,
    RetrievalQuery,
    RrfFusionPolicy,
)
from wind_tunnel_index.mach_band_inv_idx import MachBandIndexService
from wind_tunnel_index.run_fit_scorer import RunFitScorerService
from wind_tunnel_index.tunnel_delta_intake import DeltaIntakeService


def _build_matcher() -> tuple[BlowdownSlotMatchService, MachBandIndexService]:
    intake = DeltaIntakeService()
    rep = intake.ingest_raw_dicts(
        [
            {
                "event_id": "s1",
                "sequence_no": 1,
                "slot_id": "WT-A",
                "op": "UPSERT",
                "tunnel_unit": "FL-24-SUB",
                "test_section": "2.4m-closed",
                "sting_mount": "rear-sting",
                "balance_id": "BAL-1",
                "mach_min": 0.62,
                "mach_max": 0.78,
                "reynolds_m": 10.0,
                "dynamic_pressure_kpa": 38.0,
                "turbulence_pct": 0.08,
                "acoustic_tags": ["low-noise", "anechoic-liner", "high-re"],
                "start_utc": "2026-05-10T08:00:00Z",
                "end_utc": "2026-05-10T10:00:00Z",
                "source_ts_utc": "2026-05-09T12:00:00Z",
                "exposure_pos": 6,
            },
            {
                "event_id": "s2",
                "sequence_no": 2,
                "slot_id": "WT-B",
                "op": "UPSERT",
                "tunnel_unit": "FL-24-SUB",
                "test_section": "2.4m-closed",
                "sting_mount": "rear-sting",
                "balance_id": "BAL-2",
                "mach_min": 0.63,
                "mach_max": 0.77,
                "reynolds_m": 10.0,
                "dynamic_pressure_kpa": 39.0,
                "turbulence_pct": 0.14,
                "acoustic_tags": ["high-re"],
                "start_utc": "2026-05-10T10:00:00Z",
                "end_utc": "2026-05-10T12:00:00Z",
                "source_ts_utc": "2026-05-09T12:05:00Z",
                "exposure_pos": 1,
            },
            {
                "event_id": "s3",
                "sequence_no": 3,
                "slot_id": "WT-C",
                "op": "UPSERT",
                "tunnel_unit": "FL-18-SLT",
                "test_section": "1.8m-slotted",
                "sting_mount": "belly-strut",
                "balance_id": "BAL-3",
                "mach_min": 0.55,
                "mach_max": 0.75,
                "reynolds_m": 8.0,
                "dynamic_pressure_kpa": 28.0,
                "turbulence_pct": 0.12,
                "acoustic_tags": ["low-noise", "anechoic-liner"],
                "start_utc": "2026-05-10T12:00:00Z",
                "end_utc": "2026-05-10T14:00:00Z",
                "source_ts_utc": "2026-05-09T12:10:00Z",
                "exposure_pos": 4,
            },
        ]
    )
    idx = MachBandIndexService()
    idx.build_merged_segment(rep.accepted, "epoch-1", "hash-1")
    scorer = RunFitScorerService(temperature=1.35, energy_threshold=-1.0)
    matcher = BlowdownSlotMatchService(idx, scorer, RrfFusionPolicy())
    return matcher, idx


class TestBlowdownSlotMatch(unittest.TestCase):
    def test_rrf_fuses_mach_and_acoustic_signals(self) -> None:
        matcher, _ = _build_matcher()
        q = RetrievalQuery(
            query_id="Q1",
            mach_target=0.70,
            reynolds_min=7.0,
            test_section="2.4m-closed",
            sting_mount="rear-sting",
            acoustic_tags=("low-noise", "anechoic-liner", "high-re"),
            top_k=3,
        )
        resp = matcher.search(q)
        self.assertFalse(resp.rejected_ood)
        self.assertEqual(resp.results[0].slot_id, "WT-A")
        self.assertGreater(resp.results[0].rrf_score, resp.results[1].rrf_score)

    def test_rrf_scale_invariance_under_1000x_scaling(self) -> None:
        matcher, _ = _build_matcher()
        q_base = RetrievalQuery(
            query_id="Q-SCALE-1",
            mach_target=0.70,
            test_section="2.4m-closed",
            sting_mount="rear-sting",
            acoustic_tags=("low-noise", "anechoic-liner", "high-re"),
            top_k=3,
            mach_score_scale=1.0,
        )
        q_scaled = RetrievalQuery(
            query_id="Q-SCALE-1000",
            mach_target=0.70,
            test_section="2.4m-closed",
            sting_mount="rear-sting",
            acoustic_tags=("low-noise", "anechoic-liner", "high-re"),
            top_k=3,
            mach_score_scale=1000.0,
        )
        r_base = matcher.search(q_base)
        r_scaled = matcher.search(q_scaled)
        self.assertEqual(
            [s.slot_id for s in r_base.results],
            [s.slot_id for s in r_scaled.results],
        )
        self.assertEqual(
            [s.rrf_score for s in r_base.results],
            [s.rrf_score for s in r_scaled.results],
        )

    def test_ips_position_debiasing_lifts_underexposed_tail_slot(self) -> None:
        matcher, _ = _build_matcher()
        q = RetrievalQuery(
            query_id="Q-IPS",
            mach_target=0.70,
            acoustic_tags=("low-noise", "anechoic-liner", "high-re"),
            top_k=3,
        )
        resp = matcher.search(q)
        wt_a = next(r for r in resp.results if r.slot_id == "WT-A")
        wt_b = next(r for r in resp.results if r.slot_id == "WT-B")
        self.assertGreater(wt_a.ips_weight, wt_b.ips_weight)
        self.assertGreater(wt_a.ips_weight, 1.0)

    def test_ood_supersonic_query_rejected_by_free_energy_gate(self) -> None:
        matcher, _ = _build_matcher()
        q_ood = RetrievalQuery(
            query_id="Q-OOD",
            mach_target=1.35,
            test_section="2.4m-closed",
            acoustic_tags=("high-re",),
        )
        resp = matcher.search(q_ood)
        self.assertTrue(resp.rejected_ood)
        self.assertEqual(resp.status_code, "OOD_REJECTED")
        self.assertEqual(resp.results, ())

    def test_tombstoned_slot_excluded_from_search_results(self) -> None:
        matcher, _ = _build_matcher()
        tomb = {
            "WT-A": TombstoneEntry(
                slot_id="WT-A",
                balance_id="BAL-1",
                abort_id="ABT-1",
                revoke_start_s=0,
                revoke_end_s=9999999999,
                severity=FaultSeverity.OVERLOAD_ABORT,
                epoch_id="epoch-1",
                active=True,
            )
        }
        q = RetrievalQuery(query_id="Q-TOMB", mach_target=0.70, top_k=3)
        resp = matcher.search(q, active_tombstones=tomb)
        self.assertNotIn("WT-A", [r.slot_id for r in resp.results])

    def test_config_hash_cache_hit_and_invalidation(self) -> None:
        matcher, _ = _build_matcher()
        q = RetrievalQuery(query_id="Q-CACHE", mach_target=0.70, top_k=2)
        r1 = matcher.search(q, epoch_id="epoch-1", config_hash="hash-1")
        r2 = matcher.search(q, epoch_id="epoch-1", config_hash="hash-1")
        self.assertFalse(r1.cache_hit)
        self.assertTrue(r2.cache_hit)
        ack = matcher.invalidate_cache("hash-2", "epoch-2")
        self.assertEqual(ack.evicted_entries, 1)
        r3 = matcher.search(q, epoch_id="epoch-2", config_hash="hash-2")
        self.assertFalse(r3.cache_hit)

    def test_inverted_query_window_raises_value_error(self) -> None:
        matcher, _ = _build_matcher()
        bad_q = RetrievalQuery(
            query_id="Q-BAD-WIN",
            mach_target=0.70,
            window_start_utc="2026-05-10T12:00:00Z",
            window_end_utc="2026-05-10T10:00:00Z",
        )
        with self.assertRaises(ValueError):
            matcher.search(bad_q)


if __name__ == "__main__":
    unittest.main()
