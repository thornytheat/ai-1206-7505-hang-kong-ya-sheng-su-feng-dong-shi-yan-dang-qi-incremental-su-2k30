from __future__ import annotations

import json
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

from wind_tunnel_index.balance_abort_tombstone import (
    AdjudicationReceipt,
    BalanceAbortOrder,
    BalanceAbortService,
    SlotWindowView,
    parse_utc_epoch_seconds,
)
from wind_tunnel_index.blowdown_slot_match import RetrievalQuery
from wind_tunnel_index.pipeline import WindTunnelIndexPipeline
from wind_tunnel_index.server import WindTunnelRequestHandler


ROOT = Path(__file__).resolve().parents[1]


def _slot(slot_id, balance_id, start, end, unit="FL-24-SUB"):
    return SlotWindowView(
        slot_id=slot_id,
        tunnel_unit=unit,
        balance_id=balance_id,
        start_epoch_s=parse_utc_epoch_seconds(start),
        end_epoch_s=parse_utc_epoch_seconds(end),
    )


# Timeline shared by the late-fault narrative.
T0 = "2026-05-10T10:30:00Z"
T1 = "2026-05-10T11:00:00Z"
T2 = "2026-05-10T12:30:00Z"
T3 = "2026-05-10T13:00:00Z"
T4 = "2026-05-10T14:00:00Z"


def _prior_slots():
    return [
        _slot("LF-NEIGH-01", "BAL-6C-101", T1, T3),
        _slot("LF-SWAP-02", "BAL-6C-101", "2026-05-10T11:30:00Z", T2),
        _slot("LF-BOUND-03", "BAL-6C-101", T3, T4),
        _slot("LF-OTHER-04", "BAL-6C-204", "2026-05-10T10:30:00Z", "2026-05-10T11:30:00Z", "FL-18-SLT"),
        _slot("LF-OTHER-05", "BAL-6C-204", T3, "2026-05-10T15:00:00Z", "FL-18-SLT"),
    ]


def _current_slots():
    return [
        _slot("LF-NEIGH-01", "BAL-6C-101", T1, T3),
        # Already re-equipped with a healthy replacement balance.
        _slot("LF-SWAP-02", "BAL-6C-999", "2026-05-10T11:30:00Z", T2),
        _slot("LF-BOUND-03", "BAL-6C-101", T3, T4),
        _slot("LF-OTHER-04", "BAL-6C-204", "2026-05-10T10:30:00Z", "2026-05-10T11:30:00Z", "FL-18-SLT"),
        _slot("LF-OTHER-05", "BAL-6C-204", T3, "2026-05-10T15:00:00Z", "FL-18-SLT"),
    ]


def _initial_order():
    return BalanceAbortOrder.from_dict(
        {
            "abort_id": "ABT-LF-INIT-101",
            "balance_id": "BAL-6C-101",
            "severity": "OVERLOAD_ABORT",
            "revoke_start_utc": T1,
            "revoke_end_utc": T3,
            "issued_utc": "2026-05-10T10:50:00Z",
            "target_epoch": "epoch-lf-init-abort",
            "rollback_to_epoch": "epoch-lf-clean",
        }
    )


def _other_order():
    return BalanceAbortOrder.from_dict(
        {
            "abort_id": "ABT-LF-204",
            "balance_id": "BAL-6C-204",
            "severity": "CALIBRATION_DRIFT",
            "revoke_start_utc": "2026-05-10T10:00:00Z",
            "revoke_end_utc": "2026-05-10T12:00:00Z",
            "target_epoch": "epoch-lf-204-abort",
        }
    )


def _late_payload(without_version: bool = True):
    payload = {
        "abort_id": "ABT-LF-LATE-101",
        "balance_id": "BAL-6C-101",
        "severity": "OVERLOAD_ABORT",
        "reason": "late overload record",
        "revoke_start_utc": T0,
        "revoke_end_utc": T2,
        "issued_utc": "2026-05-10T12:35:00Z",
        "arrived_utc": "2026-05-10T15:10:00Z",
        "record_kind": "LATE_FAULT_RECORD",
        "late_arrival": True,
        "slots": [s.to_dict() for s in _current_slots()],
    }
    if not without_version:
        payload["target_epoch"] = "epoch-lf-late-versioned"
    return payload


class TestReceiptMatchesRetrieval(unittest.TestCase):
    def test_apply_receipt_isolation_set_matches_retrieval_view(self) -> None:
        svc = BalanceAbortService()
        slots = [
            _slot("S-IN", "BAL-1", "2026-05-10T08:00:00Z", "2026-05-10T10:00:00Z"),
            _slot("S-BEFORE", "BAL-1", "2026-05-10T06:00:00Z", "2026-05-10T08:00:00Z"),
            _slot("S-AFTER", "BAL-1", "2026-05-10T10:00:00Z", "2026-05-10T12:00:00Z"),
        ]
        order = BalanceAbortOrder.from_dict(
            {
                "abort_id": "ABT-R1",
                "balance_id": "BAL-1",
                "severity": "OVERLOAD_ABORT",
                "revoke_start_utc": "2026-05-10T08:00:00Z",
                "revoke_end_utc": "2026-05-10T10:00:00Z",
                "target_epoch": "e-r1",
            }
        )
        receipt = svc.apply_abort_order(order, slots)
        # Receipt's authoritative isolation listing equals the retrieval exclusion set.
        self.assertEqual(receipt.isolated_slot_ids, ("S-IN",))
        self.assertTrue(receipt.retrieval_consistent)
        self.assertTrue(svc.verify_receipt_matches_retrieval(receipt))
        recon = svc.reconcile_receipt(receipt)
        self.assertTrue(recon.consistent)
        self.assertEqual(recon.only_in_receipt, ())
        self.assertEqual(recon.only_in_retrieval, ())
        # Every receipt-listed slot is actually revoked and vice versa.
        for sid in receipt.isolated_slot_ids:
            self.assertTrue(svc.is_slot_revoked(sid))
        self.assertFalse(svc.is_slot_revoked("S-BEFORE"))
        self.assertFalse(svc.is_slot_revoked("S-AFTER"))
        # JSON shape carries the reconciliation for HTTP/CLI consumers.
        body = receipt.to_dict()
        self.assertIn("reconciliation", body)
        self.assertTrue(body["retrieval_consistent"])
        self.assertEqual(body["isolated_slot_ids"], ["S-IN"])

    def test_rollback_receipt_matches_retrieval_after_restore(self) -> None:
        svc = BalanceAbortService()
        svc.save_checkpoint("epoch-clean")
        slot = _slot("S-1", "BAL-1", "2026-05-10T08:00:00Z", "2026-05-10T10:00:00Z")
        order = BalanceAbortOrder.from_dict(
            {
                "abort_id": "ABT-RB",
                "balance_id": "BAL-1",
                "severity": "BRIDGE_OPEN",
                "revoke_start_utc": "2026-05-10T08:00:00Z",
                "revoke_end_utc": "2026-05-10T10:00:00Z",
                "target_epoch": "epoch-abort",
                "rollback_to_epoch": "epoch-clean",
            }
        )
        svc.apply_abort_order(order, [slot])
        rb = svc.rollback_abort_to_epoch("epoch-clean", "ABT-RB")
        self.assertEqual(rb.active_tombstone_count, 0)
        self.assertEqual(rb.isolated_slot_ids, ())
        self.assertEqual(rb.restored_slot_ids, ("S-1",))
        self.assertTrue(rb.retrieval_consistent)
        self.assertFalse(svc.is_slot_revoked("S-1"))
        self.assertEqual(rb.to_dict()["restored_slot_ids"], ["S-1"])


class TestVersionlessAbortRecordRestorable(unittest.TestCase):
    def test_missing_target_epoch_still_records_and_can_switch_back(self) -> None:
        svc = BalanceAbortService()
        svc.save_checkpoint("epoch-clean")
        slot = _slot("S-NOVER", "BAL-7", "2026-05-10T08:00:00Z", "2026-05-10T10:00:00Z")
        order = BalanceAbortOrder.from_dict(
            {
                "abort_id": "ABT-NOVER",
                "balance_id": "BAL-7",
                "severity": "OVERLOAD_ABORT",
                "revoke_start_utc": "2026-05-10T08:00:00Z",
                "revoke_end_utc": "2026-05-10T10:00:00Z",
                # no target_epoch / rollback_to_epoch
            }
        )
        receipt = svc.apply_abort_order(order, [slot])
        self.assertEqual(receipt.revoked_slot_ids, ("S-NOVER",))
        # A deterministic version and an abort-id alias both carry the isolation snapshot.
        self.assertTrue(svc.has_checkpoint("abort-ABT-NOVER"))
        self.assertTrue(svc.has_checkpoint("ABT-NOVER"))
        record = svc.get_isolation_record("ABT-NOVER")
        self.assertIsNotNone(record)
        self.assertEqual(record.epoch_id, "abort-ABT-NOVER")
        self.assertEqual(record.isolated_slot_ids, ("S-NOVER",))
        self.assertTrue(record.receipt_digest)

        # Roll away to the clean version...
        away = svc.rollback_abort_to_epoch("epoch-clean", "ABT-NOVER")
        self.assertEqual(away.active_tombstone_count, 0)
        self.assertFalse(svc.is_slot_revoked("S-NOVER"))
        # ...then switch back to the version-less abort version: isolation is restored.
        back = svc.rollback_abort_to_epoch("abort-ABT-NOVER", "ABT-NOVER")
        self.assertEqual(back.active_tombstone_count, 1)
        self.assertEqual(back.isolated_slot_ids, ("S-NOVER",))
        self.assertTrue(svc.is_slot_revoked("S-NOVER"))
        self.assertTrue(svc.verify_receipt_matches_retrieval(back))


class TestStaleVersionRollbackPreservesState(unittest.TestCase):
    def test_service_versioned_guard_rejects_stale_and_keeps_tombstones(self) -> None:
        svc = BalanceAbortService()
        svc.save_checkpoint("epoch-clean")
        slot = _slot("S-STALE", "BAL-1", "2026-05-10T08:00:00Z", "2026-05-10T10:00:00Z")
        order = BalanceAbortOrder.from_dict(
            {
                "abort_id": "ABT-STALE",
                "balance_id": "BAL-1",
                "severity": "OVERLOAD_ABORT",
                "revoke_start_utc": "2026-05-10T08:00:00Z",
                "revoke_end_utc": "2026-05-10T10:00:00Z",
                "target_epoch": "epoch-abort",
            }
        )
        svc.apply_abort_order(order, [slot])
        result = svc.rollback_abort_to_epoch_versioned(
            "epoch-clean", "ABT-STALE", expected_version=1, current_version=3
        )
        self.assertFalse(result.accepted)
        self.assertEqual(result.error_code, "STALE_EPOCH_CONFLICT")
        self.assertTrue(result.state_preserved)
        self.assertIsNone(result.rollback_receipt)
        # Old abort isolation state untouched; retrieval still excludes the slot.
        self.assertEqual(result.current_isolated_slot_ids, ("S-STALE",))
        self.assertTrue(svc.is_slot_revoked("S-STALE"))
        # A matching version rolls back normally.
        ok = svc.rollback_abort_to_epoch_versioned(
            "epoch-clean", "ABT-STALE", expected_version=3, current_version=3
        )
        self.assertTrue(ok.accepted)
        self.assertEqual(ok.rollback_receipt.active_tombstone_count, 0)
        self.assertFalse(svc.is_slot_revoked("S-STALE"))

    def test_pipeline_stale_rollback_preserves_abort_state_search_and_audit(self) -> None:
        pipeline = WindTunnelIndexPipeline.from_config_dir(db_path=":memory:")
        try:
            pipeline.bootstrap_from_seed()
            abort_payload = {
                "abort_id": "ABT-PIPE-STALE",
                "balance_id": "BAL-6C-101",
                "severity": "OVERLOAD_ABORT",
                "reason": "seed overload",
                "revoke_start_utc": "2026-05-10T08:00:00Z",
                "revoke_end_utc": "2026-05-10T10:00:00Z",
                "target_epoch": "epoch-pipe-abort",
            }
            abort_res = pipeline.apply_balance_abort(abort_payload)
            self.assertTrue(abort_res["epoch_outcome"]["accepted"])
            self.assertTrue(pipeline.tombstones.is_slot_revoked("WT-24C-002"))
            version_after_abort = pipeline.epochs.current_state().epoch_version
            journal_before = len(pipeline.journal.entries)
            chain_before = pipeline.journal.verify_chain().valid

            # Stale expected version (one behind the current head).
            stale = pipeline.rollback_to_epoch(
                rollback_to_epoch_id="epoch-2026-05-10-001",
                expected_version=version_after_abort - 1,
                abort_id="ABT-PIPE-STALE",
            )
            self.assertFalse(stale.accepted)
            self.assertEqual(stale.error_code, "STALE_EPOCH_CONFLICT")
            self.assertTrue(stale.tombstone_state_preserved)
            # Old abort state retained.
            self.assertTrue(pipeline.tombstones.is_slot_revoked("WT-24C-002"))
            self.assertEqual(
                stale.balance_rollback["isolated_slot_ids"], ["WT-24C-002"]
            )
            self.assertTrue(stale.balance_rollback["retrieval_consistent"])
            # Audit chain untouched by the failed rollback and still verifiable.
            self.assertEqual(len(pipeline.journal.entries), journal_before)
            self.assertTrue(pipeline.journal.verify_chain().valid)
            self.assertTrue(chain_before)
            # Retrieval still runs and honours the preserved isolation (tombstone view).
            view = pipeline.tombstones.isolation_view()
            self.assertIn("WT-24C-002", view["isolated_slot_ids"])

            # A current-version rollback to the seed epoch now succeeds and releases it.
            current_version = pipeline.epochs.current_state().epoch_version
            ok = pipeline.rollback_to_epoch(
                rollback_to_epoch_id="epoch-2026-05-10-001",
                expected_version=current_version,
                abort_id="ABT-PIPE-STALE",
            )
            self.assertTrue(ok.accepted)
            self.assertFalse(ok.tombstone_state_preserved)
            self.assertFalse(pipeline.tombstones.is_slot_revoked("WT-24C-002"))
            self.assertEqual(ok.balance_rollback["active_tombstone_count"], 0)
            self.assertTrue(pipeline.journal.verify_chain().valid)
        finally:
            pipeline.close()


class TestLateFaultAdjudication(unittest.TestCase):
    def _build_service_with_history(self) -> BalanceAbortService:
        svc = BalanceAbortService()
        svc.save_checkpoint("epoch-lf-clean")
        svc.apply_abort_order(_initial_order(), _prior_slots())
        svc.apply_abort_order(_other_order(), _prior_slots())
        return svc

    def test_adjudication_restores_swapped_windows_and_keeps_faulty_neighbors(self) -> None:
        svc = self._build_service_with_history()
        # Precondition: old-balance windows were isolated.
        self.assertTrue(svc.is_slot_revoked("LF-NEIGH-01"))
        self.assertTrue(svc.is_slot_revoked("LF-SWAP-02"))
        self.assertTrue(svc.is_slot_revoked("LF-OTHER-04"))
        self.assertFalse(svc.is_slot_revoked("LF-BOUND-03"))

        receipt = svc.receive_late_fault_record(_late_payload(), _current_slots())
        self.assertIsInstance(receipt, AdjudicationReceipt)

        # The system adjudicates exactly which windows can recover...
        self.assertEqual(receipt.restored_slot_ids, ("LF-SWAP-02",))
        self.assertEqual(receipt.released_slot_ids, ("LF-SWAP-02",))
        # ...and which isolations continue to apply, with reasons.
        self.assertEqual(
            set(receipt.continued_isolation_ids), {"LF-NEIGH-01", "LF-OTHER-04"}
        )
        self.assertEqual(
            set(receipt.still_isolated_slot_ids), {"LF-NEIGH-01", "LF-OTHER-04"}
        )
        self.assertFalse(receipt.whole_segment_frozen)
        self.assertTrue(receipt.to_dict()["segment_freeze_avoided"])

        by_id = {d.slot_id: d for d in receipt.decisions}
        swap = by_id["LF-SWAP-02"]
        self.assertEqual(swap.decision, "RESTORE")
        self.assertEqual(swap.reason_code, "BALANCE_REPLACED_HEALTHY")
        self.assertFalse(swap.now_active)
        neigh = by_id["LF-NEIGH-01"]
        self.assertEqual(neigh.decision, "KEEP_ISOLATED")
        self.assertEqual(neigh.reason_code, "FAULTY_BALANCE_OVERLAP")
        self.assertTrue(neigh.now_active)
        other = by_id["LF-OTHER-04"]
        self.assertEqual(other.reason_code, "OTHER_ACTIVE_FAULT")
        self.assertTrue(other.now_active)
        bound = by_id["LF-BOUND-03"]
        self.assertEqual(bound.reason_code, "BOUNDARY_TOUCH_ONLY")

        # State + retrieval agree with the receipt.
        self.assertTrue(svc.is_slot_revoked("LF-NEIGH-01"))
        self.assertTrue(svc.is_slot_revoked("LF-OTHER-04"))
        self.assertFalse(svc.is_slot_revoked("LF-SWAP-02"))
        self.assertFalse(svc.is_slot_revoked("LF-BOUND-03"))
        self.assertTrue(receipt.reconciliation.consistent)
        self.assertTrue(svc.verify_receipt_matches_retrieval(receipt))
        body = receipt.to_dict()
        continued = {item["slot_id"]: item for item in body["continued_isolation"]}
        self.assertEqual(set(continued), {"LF-NEIGH-01", "LF-OTHER-04"})
        self.assertIn("reason_code", continued["LF-NEIGH-01"])
        self.assertEqual(body["restored_slot_ids"], ["LF-SWAP-02"])
        self.assertEqual(body["continued_isolation_ids"], ["LF-NEIGH-01", "LF-OTHER-04"])

    def test_adjudication_is_idempotent_and_plan_mode_does_not_mutate(self) -> None:
        svc = self._build_service_with_history()
        payload = _late_payload()
        plan = svc.receive_late_fault_record(payload, _current_slots(), apply=False)
        # Plan reports the verdict but leaves the live state untouched (SWAP still tombstoned).
        self.assertEqual(plan.restored_slot_ids, ("LF-SWAP-02",))
        self.assertTrue(svc.is_slot_revoked("LF-SWAP-02"))
        receipt = svc.receive_late_fault_record(payload, _current_slots())
        active_after_first = svc.retrieval_isolated_slot_ids()
        again = svc.adjudicate_late_fault(
            BalanceAbortOrder.from_dict(payload), _current_slots()
        )
        # Re-adjudication converges to the same isolation state (state idempotence).
        self.assertEqual(svc.retrieval_isolated_slot_ids(), active_after_first)
        self.assertEqual(
            set(again.continued_isolation_ids), {"LF-NEIGH-01", "LF-OTHER-04"}
        )
        self.assertTrue(svc.is_slot_revoked("LF-NEIGH-01"))
        self.assertTrue(svc.is_slot_revoked("LF-OTHER-04"))
        self.assertFalse(svc.is_slot_revoked("LF-SWAP-02"))

    def test_naive_old_schedule_rollback_would_release_faulty_neighbor(self) -> None:
        """Demonstrates the failure mode the adjudication prevents: restoring the old clean
        checkpoint wholesale releases LF-NEIGH-01 which still uses the faulty balance."""
        svc = self._build_service_with_history()
        svc.receive_late_fault_record(_late_payload(), _current_slots())
        # A blind rollback to the clean old schedule clears everything...
        blind = svc.rollback_abort_to_epoch("epoch-lf-clean", "BLIND-OLD-SCHEDULE")
        self.assertEqual(blind.active_tombstone_count, 0)
        self.assertFalse(svc.is_slot_revoked("LF-NEIGH-01"))  # unsafe: faulty neighbor released
        # The adjudication snapshot (version-less late epoch) restores the safe verdict.
        restored = svc.rollback_abort_to_epoch("abort-ABT-LF-LATE-101", "ABT-LF-LATE-101")
        self.assertEqual(set(restored.isolated_slot_ids), {"LF-NEIGH-01", "LF-OTHER-04"})
        self.assertTrue(svc.is_slot_revoked("LF-NEIGH-01"))
        self.assertFalse(svc.is_slot_revoked("LF-SWAP-02"))

    def test_pipeline_late_fault_demo_matches_sample_expected(self) -> None:
        pipeline = WindTunnelIndexPipeline.from_config_dir(db_path=":memory:")
        try:
            demo = pipeline.run_late_fault_demo()
            self.assertEqual(demo["status"], "OK")
            adj = demo["late_adjudication"]["adjudication"]
            expected = json.loads(
                (ROOT / "sample_data" / "balance_late_fault_adjudication.json").read_text(
                    encoding="utf-8"
                )
            )["expected"]
            self.assertEqual(adj["restored_slot_ids"], expected["restored_slot_ids"])
            self.assertEqual(
                sorted(adj["continued_isolation_ids"]),
                sorted(expected["continued_isolation_ids"]),
            )
            self.assertFalse(adj["whole_segment_frozen"])
            self.assertTrue(demo["versionless_checkpoint_present"])
            self.assertEqual(
                demo["versionless_checkpoint_epoch"], expected["versionless_late_epoch"]
            )
            self.assertEqual(
                demo["switch_back_to_late_version"]["isolated_slot_ids"],
                ["LF-NEIGH-01", "LF-OTHER-04"],
            )
            stale = demo["stale_version_rollback"]
            self.assertFalse(stale["accepted"])
            self.assertEqual(stale["error_code"], "STALE_EPOCH_CONFLICT")
            self.assertTrue(stale["tombstone_state_preserved"])
            self.assertEqual(
                sorted(demo["stale_preserved_isolated_ids"]),
                ["LF-NEIGH-01", "LF-OTHER-04"],
            )
            self.assertTrue(demo["journal_verification"]["valid"])
            self.assertTrue(demo["receipt_retrieval_reconciliation"]["consistent"])
        finally:
            pipeline.close()

    def test_http_late_fault_entry_returns_adjudication_receipt(self) -> None:
        pipeline = WindTunnelIndexPipeline.from_config_dir(db_path=":memory:")
        pipeline.bootstrap_from_seed()
        # Build the pre-late history on the same pipeline the HTTP handler will use.
        pipeline.tombstones.save_checkpoint("epoch-lf-clean")
        pipeline.tombstones.apply_abort_order(
            _initial_order(),
            [pipeline._slot_view_from_dict(s.to_dict()) for s in _prior_slots()],
        )
        pipeline.tombstones.apply_abort_order(
            _other_order(),
            [pipeline._slot_view_from_dict(s.to_dict()) for s in _prior_slots()],
        )
        lock = threading.Lock()

        class BoundHandler(WindTunnelRequestHandler):
            pass

        BoundHandler.pipeline = pipeline
        BoundHandler.state_lock = lock
        server = ThreadingHTTPServer(("127.0.0.1", 0), BoundHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            payload = dict(_late_payload())
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/balance/late-fault",
                data=json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                body = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(body["mode"], "LATE_FAULT_ADJUDICATION")
            adj = body["adjudication"]
            self.assertEqual(adj["restored_slot_ids"], ["LF-SWAP-02"])
            self.assertEqual(
                sorted(adj["continued_isolation_ids"]), ["LF-NEIGH-01", "LF-OTHER-04"]
            )
            self.assertTrue(adj["retrieval_consistent"])
            # The same existing abort entry auto-routes a marked late record to adjudication.
            abort_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/balance/abort",
                data=json.dumps(_late_payload()).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(abort_req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                abort_body = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(abort_body["mode"], "LATE_FAULT_ADJUDICATION")
            # A stale rollback through the existing epoch entry returns 409 and preserves state.
            head = pipeline.epochs.current_state()
            stale_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/epoch/rollback",
                data=json.dumps(
                    {
                        "rollback_to_epoch_id": head.epoch_id,
                        "expected_version": head.epoch_version - 1,
                        "abort_id": "ABT-HTTP-STALE",
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(stale_req, timeout=5)
            self.assertEqual(ctx.exception.code, 409)
            err_body = json.loads(ctx.exception.read().decode("utf-8"))
            self.assertFalse(err_body["accepted"])
            self.assertEqual(err_body["error_code"], "STALE_EPOCH_CONFLICT")
            self.assertTrue(err_body["tombstone_state_preserved"])
            self.assertIn("LF-NEIGH-01", err_body["balance_rollback"]["isolated_slot_ids"])
        finally:
            server.shutdown()
            server.server_close()
            pipeline.close()
            thread.join(timeout=2)

    def test_retrieval_engine_excludes_exactly_the_continued_isolations(self) -> None:
        """End-to-end retrieval check: the matcher filters the same active tombstones the receipt lists."""
        from wind_tunnel_index.blowdown_slot_match import BlowdownSlotMatchService
        from wind_tunnel_index.mach_band_inv_idx import MachBandIndexService
        from wind_tunnel_index.run_fit_scorer import RunFitScorerService
        from wind_tunnel_index.tunnel_delta_intake import DeltaIntakeService

        svc = self._build_service_with_history()
        receipt = svc.receive_late_fault_record(_late_payload(), _current_slots())

        intake = DeltaIntakeService()
        records = []
        for idx, slot in enumerate(_current_slots(), start=1):
            records.append(
                {
                    "event_id": f"evt-{slot.slot_id}",
                    "sequence_no": 900 + idx,
                    "slot_id": slot.slot_id,
                    "op": "UPSERT",
                    "tunnel_unit": slot.tunnel_unit,
                    "test_section": "2.4m-closed" if slot.tunnel_unit == "FL-24-SUB" else "1.8m-slotted",
                    "sting_mount": "rear-sting",
                    "balance_id": slot.balance_id,
                    "mach_min": 0.55,
                    "mach_max": 0.80,
                    "reynolds_m": 9.0,
                    "dynamic_pressure_kpa": 34.0,
                    "turbulence_pct": 0.10,
                    "acoustic_tags": ["high-re", "low-noise"],
                    "start_utc": _epoch_to_iso(slot.start_epoch_s),
                    "end_utc": _epoch_to_iso(slot.end_epoch_s),
                    "source_ts_utc": "2026-05-09T12:00:00Z",
                    "exposure_pos": idx,
                }
            )
        accepted = intake.ingest_raw_dicts(records).accepted
        index = MachBandIndexService()
        seg, _ = index.build_merged_segment(accepted, "epoch-retrieval-check", "h")
        matcher = BlowdownSlotMatchService(index, RunFitScorerService())
        resp = matcher.search(
            RetrievalQuery.from_dict(
                {"query_id": "Q-ADJ", "mach_target": 0.70, "acoustic_tags": ["high-re"], "top_k": 10}
            ),
            active_tombstones=svc.active_tombstones(),
            epoch_id="epoch-retrieval-check",
            config_hash="h",
        )
        returned = {s.slot_id for s in resp.results}
        continued = set(receipt.continued_isolation_ids)
        restored = set(receipt.restored_slot_ids)
        # Every continued isolation is absent from retrieval...
        self.assertTrue(continued.isdisjoint(returned), f"leaked isolated slots: {continued & returned}")
        # ...and the adjudicated-recovered window is retrievable.
        self.assertIn("LF-SWAP-02", returned)
        self.assertTrue(restored.issubset(returned))


def _epoch_to_iso(epoch_s: int) -> str:
    from datetime import datetime, timezone

    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


if __name__ == "__main__":
    unittest.main()
