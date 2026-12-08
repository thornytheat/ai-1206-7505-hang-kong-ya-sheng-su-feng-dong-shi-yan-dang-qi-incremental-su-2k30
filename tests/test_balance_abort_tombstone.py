from __future__ import annotations

import unittest

from wind_tunnel_index.balance_abort_tombstone import (
    BalanceAbortOrder,
    BalanceAbortService,
    FaultSeverity,
    SlotWindowView,
    check_half_open_overlap,
    parse_utc_epoch_seconds,
)


class TestBalanceAbortTombstone(unittest.TestCase):
    def test_half_open_adjacent_windows_not_overlapping(self) -> None:
        t0 = parse_utc_epoch_seconds("2026-05-10T06:00:00Z")
        t1 = parse_utc_epoch_seconds("2026-05-10T08:00:00Z")
        t2 = parse_utc_epoch_seconds("2026-05-10T10:00:00Z")
        chk = check_half_open_overlap(t0, t1, t1, t2, "S1", "S2")
        self.assertFalse(chk.overlaps)
        self.assertTrue(chk.boundary_touch_only)
        self.assertEqual(chk.overlap_seconds, 0)

    def test_half_open_adjacent_windows_not_revoked(self) -> None:
        svc = BalanceAbortService()
        slots = [
            SlotWindowView(
                slot_id="WT-BEFORE",
                tunnel_unit="FL-24-SUB",
                balance_id="BAL-6C-101",
                start_epoch_s=parse_utc_epoch_seconds("2026-05-10T06:00:00Z"),
                end_epoch_s=parse_utc_epoch_seconds("2026-05-10T08:00:00Z"),
            ),
            SlotWindowView(
                slot_id="WT-INSIDE",
                tunnel_unit="FL-24-SUB",
                balance_id="BAL-6C-101",
                start_epoch_s=parse_utc_epoch_seconds("2026-05-10T08:00:00Z"),
                end_epoch_s=parse_utc_epoch_seconds("2026-05-10T10:00:00Z"),
            ),
            SlotWindowView(
                slot_id="WT-AFTER",
                tunnel_unit="FL-24-SUB",
                balance_id="BAL-6C-101",
                start_epoch_s=parse_utc_epoch_seconds("2026-05-10T10:00:00Z"),
                end_epoch_s=parse_utc_epoch_seconds("2026-05-10T12:00:00Z"),
            ),
        ]
        order = BalanceAbortOrder(
            abort_id="ABT-BOUNDARY",
            balance_id="BAL-6C-101",
            severity=FaultSeverity.OVERLOAD_ABORT,
            reason="Overload inside [08:00, 10:00)",
            revoke_start_utc="2026-05-10T08:00:00Z",
            revoke_end_utc="2026-05-10T10:00:00Z",
            issued_utc="2026-05-10T07:55:00Z",
            target_epoch="epoch-abort-1",
            rollback_to_epoch="epoch-0",
        )
        receipt = svc.apply_abort_order(order, slots)
        self.assertEqual(receipt.revoked_slot_ids, ("WT-INSIDE",))
        self.assertEqual(receipt.preserved_adjacent_ids, ("WT-AFTER", "WT-BEFORE"))
        self.assertTrue(svc.is_slot_revoked("WT-INSIDE"))
        self.assertFalse(svc.is_slot_revoked("WT-BEFORE"))
        self.assertFalse(svc.is_slot_revoked("WT-AFTER"))

    def test_balance_id_isolation_preserves_other_balances(self) -> None:
        svc = BalanceAbortService()
        slots = [
            SlotWindowView(
                slot_id="S-101",
                tunnel_unit="FL-24-SUB",
                balance_id="BAL-6C-101",
                start_epoch_s=parse_utc_epoch_seconds("2026-05-10T08:00:00Z"),
                end_epoch_s=parse_utc_epoch_seconds("2026-05-10T10:00:00Z"),
            ),
            SlotWindowView(
                slot_id="S-204",
                tunnel_unit="FL-18-SLT",
                balance_id="BAL-6C-204",
                start_epoch_s=parse_utc_epoch_seconds("2026-05-10T08:00:00Z"),
                end_epoch_s=parse_utc_epoch_seconds("2026-05-10T10:00:00Z"),
            ),
        ]
        order = BalanceAbortOrder.from_dict(
            {
                "abort_id": "ABT-101",
                "balance_id": "BAL-6C-101",
                "severity": "CALIBRATION_DRIFT",
                "revoke_start_utc": "2026-05-10T08:00:00Z",
                "revoke_end_utc": "2026-05-10T10:00:00Z",
                "target_epoch": "epoch-abt",
            }
        )
        receipt = svc.apply_abort_order(order, slots)
        self.assertEqual(receipt.revoked_slot_ids, ("S-101",))
        self.assertFalse(svc.is_slot_revoked("S-204"))

    def test_checkpoint_and_rollback_restore_state(self) -> None:
        svc = BalanceAbortService()
        svc.save_checkpoint("epoch-clean")
        slots = [
            SlotWindowView(
                slot_id="S-101",
                tunnel_unit="FL-24-SUB",
                balance_id="BAL-6C-101",
                start_epoch_s=parse_utc_epoch_seconds("2026-05-10T08:00:00Z"),
                end_epoch_s=parse_utc_epoch_seconds("2026-05-10T10:00:00Z"),
            )
        ]
        order = BalanceAbortOrder.from_dict(
            {
                "abort_id": "ABT-1",
                "balance_id": "BAL-6C-101",
                "severity": "BRIDGE_OPEN",
                "revoke_start_utc": "2026-05-10T08:00:00Z",
                "revoke_end_utc": "2026-05-10T10:00:00Z",
                "target_epoch": "epoch-aborted",
                "rollback_to_epoch": "epoch-clean",
            }
        )
        svc.apply_abort_order(order, slots)
        self.assertTrue(svc.is_slot_revoked("S-101"))

        rb_receipt = svc.rollback_abort_to_epoch("epoch-clean", "ABT-1")
        self.assertEqual(rb_receipt.active_tombstone_count, 0)
        self.assertFalse(svc.is_slot_revoked("S-101"))

    def test_sweep_line_unit_booking_conflict_detection(self) -> None:
        svc = BalanceAbortService()
        t0 = parse_utc_epoch_seconds("2026-05-10T08:00:00Z")
        t1 = parse_utc_epoch_seconds("2026-05-10T10:00:00Z")
        t2 = parse_utc_epoch_seconds("2026-05-10T09:30:00Z")
        t3 = parse_utc_epoch_seconds("2026-05-10T11:30:00Z")
        slots = [
            SlotWindowView("A", "FL-24-SUB", "BAL-1", t0, t1),
            SlotWindowView("B", "FL-24-SUB", "BAL-2", t2, t3),
            SlotWindowView("C", "FL-24-SUB", "BAL-3", t1, t3),
        ]
        conflicts = svc.detect_unit_booking_conflicts(slots)
        pairs = {(c.slot_a, c.slot_b) for c in conflicts}
        self.assertIn(("A", "B"), pairs)
        self.assertIn(("B", "C"), pairs)
        self.assertNotIn(("A", "C"), pairs)

    def test_invalid_revocation_window_and_missing_checkpoint_raise(self) -> None:
        svc = BalanceAbortService()
        bad_order = BalanceAbortOrder.from_dict(
            {
                "abort_id": "ABT-BAD",
                "balance_id": "BAL-1",
                "severity": "SCHEDULE_REVOKE",
                "revoke_start_utc": "2026-05-10T10:00:00Z",
                "revoke_end_utc": "2026-05-10T10:00:00Z",
                "target_epoch": "e1",
            }
        )
        with self.assertRaises(ValueError):
            svc.apply_abort_order(bad_order, [])
        with self.assertRaises(KeyError):
            svc.rollback_abort_to_epoch("nonexistent-epoch", "ABT-BAD")

    def test_clear_slot_tombstone_deactivates_entry(self) -> None:
        svc = BalanceAbortService()
        slot = SlotWindowView(
            "S-1",
            "FL-24",
            "BAL-1",
            parse_utc_epoch_seconds("2026-05-10T08:00:00Z"),
            parse_utc_epoch_seconds("2026-05-10T09:00:00Z"),
        )
        order = BalanceAbortOrder.from_dict(
            {
                "abort_id": "ABT-CLR",
                "balance_id": "BAL-1",
                "severity": "SCHEDULE_REVOKE",
                "revoke_start_utc": "2026-05-10T08:00:00Z",
                "revoke_end_utc": "2026-05-10T09:00:00Z",
                "target_epoch": "e1",
            }
        )
        svc.apply_abort_order(order, [slot])
        self.assertTrue(svc.clear_slot_tombstone("S-1"))
        self.assertFalse(svc.is_slot_revoked("S-1"))
        self.assertFalse(svc.clear_slot_tombstone("S-1"))


if __name__ == "__main__":
    unittest.main()
