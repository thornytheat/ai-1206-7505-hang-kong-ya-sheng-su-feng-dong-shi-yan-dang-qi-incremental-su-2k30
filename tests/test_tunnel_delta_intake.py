from __future__ import annotations

import json
from pathlib import Path
import unittest

from wind_tunnel_index.tunnel_delta_intake import (
    BlowdownDeltaEvent,
    DeltaIntakeService,
    DeltaOperation,
    DeltaRejectionCode,
    TunnelPolicyBounds,
    classify_mach_band,
    normalize_utc_timestamp,
)


def _sample_event(**overrides) -> dict:
    base = {
        "event_id": "evt-001",
        "sequence_no": 10,
        "slot_id": "WT-24C-100",
        "op": "UPSERT",
        "tunnel_unit": "FL-24-SUB",
        "test_section": "2.4m-closed",
        "sting_mount": "rear-sting",
        "balance_id": "BAL-6C-101",
        "mach_min": 0.45,
        "mach_max": 0.72,
        "reynolds_m": 8.4,
        "dynamic_pressure_kpa": 32.0,
        "turbulence_pct": 0.09,
        "acoustic_tags": ["low-noise", "high-re"],
        "start_utc": "2026-05-10T08:00:00Z",
        "end_utc": "2026-05-10T10:00:00Z",
        "source_ts_utc": "2026-05-10T07:00:00Z",
        "exposure_pos": 1,
    }
    base.update(overrides)
    return base


class TestTunnelDeltaIntake(unittest.TestCase):
    def test_valid_ingestion_and_utc_offset_normalization(self) -> None:
        svc = DeltaIntakeService(TunnelPolicyBounds())
        evt_plus8 = _sample_event(
            event_id="evt-offset",
            sequence_no=11,
            start_utc="2026-05-10T16:00:00+08:00",
            end_utc="2026-05-10T18:00:00+08:00",
        )
        report = svc.ingest_raw_dicts([evt_plus8])
        self.assertEqual(len(report.accepted), 1)
        self.assertEqual(len(report.rejected), 0)
        rec = report.accepted[0]
        self.assertEqual(rec.start_utc, "2026-05-10T08:00:00Z")
        self.assertEqual(rec.end_utc, "2026-05-10T10:00:00Z")
        self.assertEqual(rec.mach_band, "mid-subsonic")
        self.assertEqual(rec.op, DeltaOperation.UPSERT)

    def test_idempotent_sequence_dedup_replay_vs_conflict(self) -> None:
        svc = DeltaIntakeService()
        first = _sample_event(event_id="evt-a", sequence_no=20)
        replay_tz = _sample_event(
            event_id="evt-a-replay",
            sequence_no=20,
            start_utc="2026-05-10T16:00:00+08:00",
            end_utc="2026-05-10T18:00:00+08:00",
        )
        conflict = _sample_event(
            event_id="evt-a-conflict",
            sequence_no=20,
            mach_max=0.81,
        )
        rep1 = svc.ingest_raw_dicts([first])
        self.assertEqual(len(rep1.accepted), 1)
        rep2 = svc.ingest_raw_dicts([replay_tz, conflict])
        self.assertEqual(len(rep2.accepted), 0)
        self.assertEqual(rep2.dedup_replayed, ("evt-a-replay",))
        self.assertEqual(len(rep2.conflicts), 1)
        self.assertEqual(
            rep2.conflicts[0].code,
            DeltaRejectionCode.DUPLICATE_SEQUENCE_CONFLICT,
        )

    def test_malformed_mach_supersonic_and_inverted_rejected(self) -> None:
        svc = DeltaIntakeService()
        supersonic = _sample_event(event_id="e-sup", sequence_no=1, mach_min=1.05, mach_max=1.30)
        inverted = _sample_event(event_id="e-inv", sequence_no=2, mach_min=0.70, mach_max=0.40)
        nan_mach = _sample_event(event_id="e-nan", sequence_no=3, mach_min=float("nan"), mach_max=0.60)
        rep = svc.ingest_raw_dicts([supersonic, inverted, nan_mach])
        self.assertEqual(len(rep.accepted), 0)
        self.assertEqual(len(rep.rejected), 3)
        self.assertTrue(all(r.code == DeltaRejectionCode.INVALID_MACH_RANGE for r in rep.rejected))

    def test_malformed_reynolds_pressure_and_turbulence_rejected(self) -> None:
        svc = DeltaIntakeService()
        bad_re = _sample_event(event_id="e-re", sequence_no=1, reynolds_m=-1.5)
        bad_q = _sample_event(event_id="e-q", sequence_no=2, dynamic_pressure_kpa=150.0)
        bad_turb = _sample_event(event_id="e-t", sequence_no=3, turbulence_pct=0.0)
        rep = svc.ingest_raw_dicts([bad_re, bad_q, bad_turb])
        codes = [r.code for r in rep.rejected]
        self.assertEqual(
            codes,
            [
                DeltaRejectionCode.INVALID_REYNOLDS,
                DeltaRejectionCode.INVALID_DYNAMIC_PRESSURE,
                DeltaRejectionCode.INVALID_TURBULENCE,
            ],
        )

    def test_zero_length_or_inverted_time_window_rejected(self) -> None:
        svc = DeltaIntakeService()
        zero_win = _sample_event(
            event_id="e-zero",
            sequence_no=5,
            start_utc="2026-05-10T10:00:00Z",
            end_utc="2026-05-10T10:00:00Z",
        )
        inv_win = _sample_event(
            event_id="e-invw",
            sequence_no=6,
            start_utc="2026-05-10T12:00:00Z",
            end_utc="2026-05-10T10:00:00Z",
        )
        rep = svc.ingest_raw_dicts([zero_win, inv_win])
        self.assertEqual(len(rep.rejected), 2)
        self.assertTrue(all(r.code == DeltaRejectionCode.INVALID_TIME_WINDOW for r in rep.rejected))

    def test_unknown_section_and_mount_rejected(self) -> None:
        svc = DeltaIntakeService()
        bad_sec = _sample_event(event_id="e-sec", sequence_no=7, test_section="9.9m-hypersonic")
        bad_mnt = _sample_event(event_id="e-mnt", sequence_no=8, sting_mount="magnetic-lev")
        rep = svc.ingest_raw_dicts([bad_sec, bad_mnt])
        self.assertEqual(
            [r.code for r in rep.rejected],
            [DeltaRejectionCode.UNKNOWN_TEST_SECTION, DeltaRejectionCode.UNKNOWN_STING_MOUNT],
        )

    def test_out_of_order_events_sorted_deterministically_and_sample_stream(self) -> None:
        svc = DeltaIntakeService()
        sample_path = (
            Path(__file__).resolve().parents[1]
            / "sample_data"
            / "blowdown_delta_stream_mixed.json"
        )
        raw = json.loads(sample_path.read_text(encoding="utf-8"))
        rep = svc.ingest_raw_dicts(raw["events"])
        self.assertEqual([r.sequence_no for r in rep.accepted], [108, 109])
        self.assertEqual(rep.dedup_replayed, ("evt-109-replay",))
        self.assertEqual(len(rep.conflicts), 1)
        self.assertEqual(len(rep.rejected), 3)
        self.assertEqual(classify_mach_band(0.25), "low-subsonic")
        self.assertEqual(classify_mach_band(0.75), "high-subsonic")
        s1, iso1 = normalize_utc_timestamp("2026-05-10T20:00:00+08:00")
        s2, iso2 = normalize_utc_timestamp("2026-05-10T12:00:00Z")
        self.assertEqual(s1, s2)
        self.assertEqual(iso1, iso2)


if __name__ == "__main__":
    unittest.main()
