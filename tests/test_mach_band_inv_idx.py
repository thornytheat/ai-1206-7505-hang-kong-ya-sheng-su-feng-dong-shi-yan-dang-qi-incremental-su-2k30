from __future__ import annotations

import unittest

from wind_tunnel_index.balance_abort_tombstone import FaultSeverity, TombstoneEntry
from wind_tunnel_index.mach_band_inv_idx import (
    InvQuerySpec,
    MachBandIndexService,
    quantize_mach_buckets,
)
from wind_tunnel_index.tunnel_delta_intake import (
    DeltaIntakeService,
    DeltaOperation,
    NormalizedSlotRecord,
)


def _make_record(
    slot_id: str,
    seq: int,
    mach_min: float,
    mach_max: float,
    test_section: str = "2.4m-closed",
    sting_mount: str = "rear-sting",
    tags: tuple[str, ...] = ("low-noise", "high-re"),
    reynolds_m: float = 9.0,
    op: DeltaOperation = DeltaOperation.UPSERT,
) -> NormalizedSlotRecord:
    svc = DeltaIntakeService()
    rep = svc.ingest_raw_dicts(
        [
            {
                "event_id": f"ev-{slot_id}-{seq}",
                "sequence_no": seq,
                "slot_id": slot_id,
                "op": op.value,
                "tunnel_unit": "FL-24-SUB",
                "test_section": test_section,
                "sting_mount": sting_mount,
                "balance_id": "BAL-6C-101",
                "mach_min": mach_min,
                "mach_max": mach_max,
                "reynolds_m": reynolds_m,
                "dynamic_pressure_kpa": 32.0,
                "turbulence_pct": 0.1,
                "acoustic_tags": list(tags),
                "start_utc": "2026-05-10T08:00:00Z",
                "end_utc": "2026-05-10T10:00:00Z",
                "source_ts_utc": "2026-05-09T12:00:00Z",
                "exposure_pos": 1,
            }
        ]
    )
    return rep.accepted[0]


class TestMachBandInvIdx(unittest.TestCase):
    def test_quantize_mach_buckets_coverage(self) -> None:
        buckets = quantize_mach_buckets(0.55, 0.72, step=0.05)
        self.assertEqual(buckets, ("M11", "M12", "M13", "M14"))
        with self.assertRaises(ValueError):
            quantize_mach_buckets(0.2, 0.4, step=0.0)

    def test_inverted_segment_build_and_mach_section_mount_scoring(self) -> None:
        idx = MachBandIndexService()
        r1 = _make_record("S1", 1, 0.60, 0.78, "2.4m-closed", "rear-sting")
        r2 = _make_record("S2", 2, 0.58, 0.80, "1.8m-slotted", "belly-strut")
        r3 = _make_record("S3", 3, 0.20, 0.35, "3.0m-low-turb", "wire-suspension")
        seg, summary = idx.build_merged_segment([r1, r2, r3], "epoch-1", "hash-1")
        self.assertEqual(summary.total_postings, 3)
        self.assertIn("2.4m-closed", seg.section_postings)
        hits, cache_hit = idx.query_inverted(
            InvQuerySpec(mach_target=0.70, test_section="2.4m-closed", sting_mount="rear-sting")
        )
        self.assertFalse(cache_hit)
        self.assertEqual(hits[0].slot_id, "S1")
        self.assertNotIn("S3", [h.slot_id for h in hits])

    def test_atomic_segment_merge_with_revocation_and_tombstone_purge(self) -> None:
        idx = MachBandIndexService()
        r1 = _make_record("S1", 1, 0.55, 0.75)
        r2 = _make_record("S2", 2, 0.55, 0.75)
        idx.build_merged_segment([r1, r2], "epoch-1", "hash-1")

        revoke_r1 = _make_record("S1", 3, 0.55, 0.75, op=DeltaOperation.REVOKE_SLOT)
        tomb = {
            "S2": TombstoneEntry(
                slot_id="S2",
                balance_id="BAL-6C-101",
                abort_id="ABT-1",
                revoke_start_s=100,
                revoke_end_s=200,
                severity=FaultSeverity.OVERLOAD_ABORT,
                epoch_id="epoch-2",
                active=True,
            )
        }
        seg2, summary2 = idx.build_merged_segment(
            [revoke_r1], "epoch-2", "hash-2", active_tombstones=tomb, commit_immediately=False
        )
        self.assertEqual(idx.active_segment.epoch_id, "epoch-1")
        self.assertEqual(summary2.total_postings, 0)
        self.assertEqual(summary2.purged_count, 2)
        idx.activate_segment(seg2)
        self.assertEqual(idx.active_segment.epoch_id, "epoch-2")

    def test_config_hash_query_cache_hit_and_invalidation(self) -> None:
        idx = MachBandIndexService()
        r1 = _make_record("S1", 1, 0.60, 0.75)
        idx.build_merged_segment([r1], "epoch-1", "hash-v1")

        q = InvQuerySpec(mach_target=0.68, test_section="2.4m-closed")
        hits1, hit_flag1 = idx.query_inverted(q, config_hash="hash-v1")
        hits2, hit_flag2 = idx.query_inverted(q, config_hash="hash-v1")
        hits3, hit_flag3 = idx.query_inverted(q, config_hash="hash-v2")
        self.assertFalse(hit_flag1)
        self.assertTrue(hit_flag2)
        self.assertFalse(hit_flag3)
        self.assertEqual(hits1, hits2)
        self.assertEqual(hits1, hits3)

        ack = idx.invalidate_cache("hash-v3", "epoch-1")
        self.assertEqual(ack.evicted_entries, 2)
        self.assertEqual(idx.cache_stats["entries"], 0)

    def test_tombstone_filtered_at_query_time_even_before_compaction(self) -> None:
        idx = MachBandIndexService()
        r1 = _make_record("S1", 1, 0.60, 0.75)
        r2 = _make_record("S2", 2, 0.60, 0.75)
        idx.build_merged_segment([r1, r2], "epoch-1", "hash-1")
        tomb = {
            "S1": TombstoneEntry(
                slot_id="S1",
                balance_id="BAL-6C-101",
                abort_id="ABT-9",
                revoke_start_s=0,
                revoke_end_s=9999999999,
                severity=FaultSeverity.BRIDGE_OPEN,
                epoch_id="epoch-1",
                active=True,
            )
        }
        hits, _ = idx.query_inverted(InvQuerySpec(mach_target=0.68), active_tombstones=tomb)
        self.assertEqual([h.slot_id for h in hits], ["S2"])

    def test_reynolds_and_time_window_filtering(self) -> None:
        idx = MachBandIndexService()
        r_low_re = _make_record("S-LOW-RE", 1, 0.60, 0.75, reynolds_m=3.0)
        r_hi_re = _make_record("S-HI-RE", 2, 0.60, 0.75, reynolds_m=12.0)
        idx.build_merged_segment([r_low_re, r_hi_re], "epoch-1", "hash-1")
        hits, _ = idx.query_inverted(InvQuerySpec(mach_target=0.68, reynolds_min=8.0))
        self.assertEqual([h.slot_id for h in hits], ["S-HI-RE"])

    def test_restore_epoch_segment_recovers_pre_abort_postings(self) -> None:
        idx = MachBandIndexService()
        r1 = _make_record("S1", 1, 0.60, 0.75)
        idx.build_merged_segment([r1], "epoch-good", "hash-good")
        idx.build_merged_segment(
            [_make_record("S1", 2, 0.60, 0.75, op=DeltaOperation.REVOKE_SLOT)],
            "epoch-bad",
            "hash-bad",
        )
        self.assertEqual(len(idx.active_segment.postings_by_slot), 0)
        restored = idx.restore_epoch_segment("epoch-good", "hash-good")
        self.assertEqual(list(restored.postings_by_slot.keys()), ["S1"])


if __name__ == "__main__":
    unittest.main()
