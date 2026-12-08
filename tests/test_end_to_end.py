from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from wind_tunnel_index.cli import main as cli_main
from wind_tunnel_index.pipeline import (
    CycleDetectedError,
    WindTunnelIndexPipeline,
    validate_stage_dag,
)
from wind_tunnel_index.server import create_server


class TestEndToEndWindTunnelIndex(unittest.TestCase):
    def test_full_demo_pipeline_ingest_abort_rollback_search_eval(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            export_path = Path(tmpdir) / "journal_export.json"
            db_path = Path(tmpdir) / "wal.sqlite"
            pipeline = WindTunnelIndexPipeline.from_config_dir(db_path=db_path)
            try:
                res = pipeline.run_demo(export_path=export_path)
                self.assertEqual(res["status"], "OK")
                self.assertTrue(res["seed_publish"]["epoch_outcome"]["accepted"])
                self.assertEqual(res["delta_publish"]["intake"]["accepted_count"], 2)
                self.assertEqual(res["delta_publish"]["intake"]["conflict_count"], 1)
                self.assertEqual(res["delta_publish"]["intake"]["rejected_count"], 3)
                self.assertIn("WT-24C-002", res["balance_abort"]["abort_receipt"]["revoked_slot_ids"])
                self.assertNotIn("WT-24C-001", res["balance_abort"]["abort_receipt"]["revoked_slot_ids"])
                self.assertNotIn("WT-24C-003", res["balance_abort"]["abort_receipt"]["revoked_slot_ids"])
                self.assertTrue(res["rollback"]["accepted"])
                self.assertFalse(res["in_dist_search"]["rejected_ood"])
                self.assertTrue(res["ood_search"]["rejected_ood"])
                self.assertTrue(res["journal_verification"]["valid"])
                self.assertTrue(export_path.is_file())
            finally:
                pipeline.close()

    def test_degraded_demo_blocker_file_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            blocker = Path(tmpdir) / "blocker_file"
            blocker.write_text("blocks-dir-creation", encoding="utf-8")
            pipeline = WindTunnelIndexPipeline.from_config_dir(
                db_path=blocker / "nested.sqlite"
            )
            try:
                res = pipeline.run_degraded_demo(blocker_path=blocker)
                self.assertEqual(res["status"], "DEGRADED_VERIFIED")
                self.assertTrue(res["wal_degraded_mode"])
                self.assertFalse(res["stale_epoch_rejection"]["accepted"])
                self.assertEqual(res["stale_epoch_rejection"]["error_code"], "STALE_EPOCH_CONFLICT")
                self.assertTrue(res["export_fallback_receipt"]["degraded_fallback"])
            finally:
                pipeline.close()

    def test_pipeline_stage_dag_cycle_detection(self) -> None:
        cyclic = {
            "tunnel_delta_intake": ("mach_band_inv_idx",),
            "mach_band_inv_idx": ("blowdown_slot_match",),
            "blowdown_slot_match": ("tunnel_delta_intake",),
        }
        with self.assertRaises(CycleDetectedError):
            validate_stage_dag(cyclic)

    def test_cli_subcommands_return_structured_json(self) -> None:
        from contextlib import redirect_stdout
        import io

        for argv in (
            ["demo"],
            ["degraded"],
            ["search", "--mach", "0.70", "--tags", "high-re,low-noise"],
            ["epoch", "--action", "status"],
            ["metrics", "--k", "3"],
        ):
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(argv)
            self.assertEqual(rc, 0)
            parsed = json.loads(buf.getvalue())
            self.assertIsInstance(parsed, dict)

    def test_http_server_healthz_routes_search_and_400_on_invalid_input(self) -> None:
        server, pipeline = create_server(host="127.0.0.1", port=0, db_path=":memory:")
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/routes", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                routes = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(len(routes["routes"]), 8)

            search_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/slots/search",
                data=json.dumps({"mach_target": 0.70, "acoustic_tags": ["high-re"]}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(search_req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                search_res = json.loads(resp.read().decode("utf-8"))
                self.assertFalse(search_res["rejected_ood"])
                self.assertGreater(len(search_res["results"]), 0)

            bad_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/slots/search",
                data=json.dumps({"acoustic_tags": ["high-re"]}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(bad_req, timeout=3)
            self.assertEqual(ctx.exception.code, 400)
        finally:
            server.shutdown()
            server.server_close()
            pipeline.close()
            thread.join(timeout=2)

    def test_http_server_stale_epoch_returns_409_conflict(self) -> None:
        server, pipeline = create_server(host="127.0.0.1", port=0, db_path=":memory:")
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            stale_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/epoch/switch",
                data=json.dumps({"target_epoch_id": "epoch-bad", "expected_version": 0}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(stale_req, timeout=3)
            self.assertEqual(ctx.exception.code, 409)
        finally:
            server.shutdown()
            server.server_close()
            pipeline.close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
