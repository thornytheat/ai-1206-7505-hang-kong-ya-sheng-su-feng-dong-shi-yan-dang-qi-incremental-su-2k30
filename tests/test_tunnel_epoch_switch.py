from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from wind_tunnel_index.aero_index_journal import AeroIndexJournalService
from wind_tunnel_index.blowdown_slot_match import (
    BlowdownSlotMatchService,
    RetrievalQuery,
)
from wind_tunnel_index.epoch_wal_store import EpochWalStore
from wind_tunnel_index.mach_band_inv_idx import InvQuerySpec, MachBandIndexService
from wind_tunnel_index.run_fit_scorer import RunFitScorerService
from wind_tunnel_index.tunnel_delta_intake import DeltaIntakeService
from wind_tunnel_index.tunnel_epoch_switch import (
    EpochRollbackRequest,
    EpochSwitchRequest,
    TunnelEpochSwitchService,
)


def _setup_services(db_path: str | Path = ":memory:"):
    wal = EpochWalStore(db_path=db_path)
    idx = MachBandIndexService()
    scorer = RunFitScorerService()
    matcher = BlowdownSlotMatchService(idx, scorer)
    journal = AeroIndexJournalService()
    epoch_svc = TunnelEpochSwitchService(wal, idx, matcher, journal)
    intake = DeltaIntakeService()
    rep = intake.ingest_raw_dicts(
        [
            {
                "event_id": "seed-1",
                "sequence_no": 1,
                "slot_id": "WT-E1",
                "op": "UPSERT",
                "tunnel_unit": "FL-24-SUB",
                "test_section": "2.4m-closed",
                "sting_mount": "rear-sting",
                "balance_id": "BAL-6C-101",
                "mach_min": 0.55,
                "mach_max": 0.78,
                "reynolds_m": 9.0,
                "dynamic_pressure_kpa": 34.0,
                "turbulence_pct": 0.08,
                "acoustic_tags": ["low-noise", "high-re"],
                "start_utc": "2026-05-10T08:00:00Z",
                "end_utc": "2026-05-10T10:00:00Z",
                "source_ts_utc": "2026-05-09T12:00:00Z",
            }
        ]
    )
    return wal, idx, matcher, journal, epoch_svc, rep.accepted


class TestTunnelEpochSwitch(unittest.TestCase):
    def test_atomic_epoch_switch_increments_version_and_records_journal(self) -> None:
        wal, idx, matcher, journal, epoch_svc, records = _setup_services()
        try:
            seg, _ = idx.build_merged_segment(records, "epoch-001", "pending")
            out = epoch_svc.switch_epoch(
                EpochSwitchRequest(
                    target_epoch_id="epoch-001",
                    expected_version=0,
                    segment_id=seg.segment_id,
                    segment_digest=seg.segment_digest,
                    tombstone_digest="none",
                    slot_count=1,
                    tombstone_count=0,
                )
            )
            self.assertTrue(out.accepted)
            self.assertEqual(out.state.epoch_version, 1)
            self.assertEqual(out.state.epoch_id, "epoch-001")
            self.assertEqual(len(journal.entries), 1)
            self.assertTrue(journal.verify_chain().valid)
        finally:
            wal.close()

    def test_stale_expected_version_rejected(self) -> None:
        wal, idx, _, journal, epoch_svc, records = _setup_services()
        try:
            seg, _ = idx.build_merged_segment(records, "epoch-001", "pending")
            out1 = epoch_svc.switch_epoch(
                EpochSwitchRequest(
                    target_epoch_id="epoch-001",
                    expected_version=0,
                    segment_id=seg.segment_id,
                    segment_digest=seg.segment_digest,
                    tombstone_digest="none",
                    slot_count=1,
                    tombstone_count=0,
                )
            )
            self.assertTrue(out1.accepted)
            stale = epoch_svc.switch_epoch(
                EpochSwitchRequest(
                    target_epoch_id="epoch-stale",
                    expected_version=0,
                    segment_id="seg-stale",
                    segment_digest="deadbeef",
                    tombstone_digest="none",
                    slot_count=0,
                    tombstone_count=0,
                )
            )
            self.assertFalse(stale.accepted)
            self.assertEqual(stale.error_code, "STALE_EPOCH_CONFLICT")
            self.assertEqual(stale.state.epoch_id, "epoch-001")
            self.assertEqual(stale.state.epoch_version, 1)
            self.assertEqual(len(journal.entries), 1)
        finally:
            wal.close()

    def test_epoch_switch_and_rollback_broadcast_invalidation(self) -> None:
        wal, idx, matcher, journal, epoch_svc, records = _setup_services()
        try:
            seg1, _ = idx.build_merged_segment(records, "epoch-001", "pending")
            out1 = epoch_svc.switch_epoch(
                EpochSwitchRequest(
                    target_epoch_id="epoch-001",
                    expected_version=0,
                    segment_id=seg1.segment_id,
                    segment_digest=seg1.segment_digest,
                    tombstone_digest="t0",
                    slot_count=1,
                    tombstone_count=0,
                    policy_params={"rrf_k": 60},
                )
            )
            self.assertTrue(out1.accepted)
            h1 = out1.state.config_hash

            # Populate all three downstream caches
            idx.query_inverted(InvQuerySpec(mach_target=0.68), config_hash=h1)
            matcher.search(RetrievalQuery("Q1", mach_target=0.68), epoch_id="epoch-001", config_hash=h1)
            journal.get_summary_view(epoch_id="epoch-001", config_hash=h1)
            self.assertEqual(idx.cache_stats["entries"], 1)
            self.assertEqual(matcher.cache_size, 1)
            self.assertEqual(journal.cache_size, 1)

            # Switch to epoch-002 with changed policy parameter
            seg2, _ = idx.build_merged_segment((), "epoch-002", "pending")
            out2 = epoch_svc.switch_epoch(
                EpochSwitchRequest(
                    target_epoch_id="epoch-002",
                    expected_version=1,
                    segment_id=seg2.segment_id,
                    segment_digest=seg2.segment_digest,
                    tombstone_digest="t1",
                    slot_count=1,
                    tombstone_count=1,
                    policy_params={"rrf_k": 40},
                )
            )
            self.assertTrue(out2.accepted)
            self.assertNotEqual(out2.state.config_hash, h1)
            acks = {a["module_name"]: a for a in out2.broadcast.acks}
            self.assertEqual(acks["mach_band_inv_idx"]["evicted_entries"], 1)
            self.assertEqual(acks["blowdown_slot_match"]["evicted_entries"], 1)
            self.assertEqual(acks["aero_index_journal"]["evicted_entries"], 1)

            # Re-populate and test rollback invalidates again
            idx.query_inverted(InvQuerySpec(mach_target=0.68), config_hash=out2.state.config_hash)
            rb = epoch_svc.rollback_to_epoch(
                EpochRollbackRequest(
                    rollback_to_epoch_id="epoch-001",
                    expected_version=2,
                    abort_id="ABT-101",
                )
            )
            self.assertTrue(rb.accepted)
            self.assertEqual(rb.state.epoch_id, "epoch-001")
            self.assertEqual(rb.state.status, "ROLLED_BACK")
            self.assertEqual(idx.cache_stats["entries"], 0)
        finally:
            wal.close()

    def test_unknown_rollback_epoch_rejected_without_version_bump(self) -> None:
        wal, _, _, _, epoch_svc, _ = _setup_services()
        try:
            rb = epoch_svc.rollback_to_epoch(
                EpochRollbackRequest(
                    rollback_to_epoch_id="epoch-missing",
                    expected_version=0,
                    abort_id="ABT-NONE",
                )
            )
            self.assertFalse(rb.accepted)
            self.assertEqual(rb.error_code, "UNKNOWN_ROLLBACK_EPOCH")
            self.assertEqual(epoch_svc.current_state().epoch_version, 0)
        finally:
            wal.close()

    def test_sqlite_wal_file_persists_across_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = Path(tmpdir) / "tunnel_epoch.sqlite"
            wal1, idx1, _, _, epoch_svc1, records = _setup_services(db_path=db_file)
            seg, _ = idx1.build_merged_segment(records, "epoch-persist", "pending")
            out = epoch_svc1.switch_epoch(
                EpochSwitchRequest(
                    target_epoch_id="epoch-persist",
                    expected_version=0,
                    segment_id=seg.segment_id,
                    segment_digest=seg.segment_digest,
                    tombstone_digest="none",
                    slot_count=1,
                    tombstone_count=0,
                )
            )
            self.assertTrue(out.accepted)
            wal1.close()

            wal2 = EpochWalStore(db_path=db_file)
            try:
                head = wal2.read_head()
                self.assertEqual(head.epoch_id, "epoch-persist")
                self.assertEqual(head.epoch_version, 1)
                self.assertFalse(wal2.degraded_mode)
            finally:
                wal2.close()

    def test_unwritable_wal_path_with_blocker_file_falls_back_gracefully(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            blocker = Path(tmpdir) / "blocker_file"
            blocker.write_text("regular-file-blocks-mkdir", encoding="utf-8")
            wal, idx, _, _, epoch_svc, records = _setup_services(
                db_path=blocker / "nested.sqlite"
            )
            try:
                self.assertTrue(wal.degraded_mode)
                self.assertIn("WAL_PATH_UNWRITABLE", wal.degraded_reason)
                seg, _ = idx.build_merged_segment(records, "epoch-fb", "pending")
                out = epoch_svc.switch_epoch(
                    EpochSwitchRequest(
                        target_epoch_id="epoch-fb",
                        expected_version=0,
                        segment_id=seg.segment_id,
                        segment_digest=seg.segment_digest,
                        tombstone_digest="none",
                        slot_count=1,
                        tombstone_count=0,
                    )
                )
                self.assertTrue(out.accepted)
                self.assertTrue(out.degraded_wal_fallback)
                self.assertEqual(out.error_code, "WAL_DEGRADED_FALLBACK")
            finally:
                wal.close()

    def test_stale_rollback_version_conflict(self) -> None:
        wal, idx, _, _, epoch_svc, records = _setup_services()
        try:
            seg1, _ = idx.build_merged_segment(records, "epoch-1", "pending")
            epoch_svc.switch_epoch(
                EpochSwitchRequest("epoch-1", 0, seg1.segment_id, seg1.segment_digest, "t", 1, 0)
            )
            epoch_svc.switch_epoch(
                EpochSwitchRequest("epoch-2", 1, seg1.segment_id, seg1.segment_digest, "t", 1, 0)
            )
            rb = epoch_svc.rollback_to_epoch(
                EpochRollbackRequest("epoch-1", expected_version=1, abort_id="ABT-STALE")
            )
            self.assertFalse(rb.accepted)
            self.assertEqual(rb.error_code, "STALE_EPOCH_CONFLICT")
        finally:
            wal.close()


if __name__ == "__main__":
    unittest.main()
