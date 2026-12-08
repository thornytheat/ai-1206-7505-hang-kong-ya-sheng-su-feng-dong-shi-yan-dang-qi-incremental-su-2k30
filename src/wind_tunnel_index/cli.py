from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile
from typing import Any, Sequence

from wind_tunnel_index.pipeline import WindTunnelIndexPipeline


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="wind_tunnel_index",
        description="Subsonic wind tunnel blowdown schedule incremental index & balance-abort rollback CLI",
    )
    parser.add_argument(
        "--config-dir",
        default=str(_project_root() / "configs"),
        help="Path to directory containing tunnel_policy.json and blowdown_slots_seed.json",
    )
    parser.add_argument(
        "--db-path",
        default=":memory:",
        help="SQLite WAL file path or :memory:",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run full incremental index, balance abort, rollback & eval demo")
    p_demo.add_argument("--export-json", default="", help="Optional path to write atomic journal JSON")

    p_deg = sub.add_parser("degraded", help="Run degraded-path demo (dirty stream, stale epoch, unwritable fallback)")
    p_deg.add_argument("--blocker-file", default="", help="Optional regular file path acting as unwritable parent")

    p_late = sub.add_parser(
        "late-fault",
        help="Late balance fault adjudication demo: recover swapped windows, keep continuing isolations",
    )
    p_late.add_argument(
        "--sample-file",
        default="",
        help="Optional JSON scenario file (default: sample_data/balance_late_fault_adjudication.json)",
    )

    p_search = sub.add_parser("search", help="Search blowdown slots by Mach band and acoustic tags")
    p_search.add_argument("--mach", type=float, required=True, help="Target Mach number")
    p_search.add_argument("--reynolds-min", type=float, default=0.0, help="Minimum Reynolds number (million)")
    p_search.add_argument("--section", default="", help="Preferred test section")
    p_search.add_argument("--mount", default="", help="Preferred sting mount")
    p_search.add_argument("--tags", default="", help="Comma-separated acoustic/turbulence tags")
    p_search.add_argument("--top-k", type=int, default=5, help="Number of results to return")

    p_epoch = sub.add_parser("epoch", help="Inspect or switch/rollback index generation epoch")
    p_epoch.add_argument("--action", choices=("status", "switch", "rollback"), default="status")
    p_epoch.add_argument("--target-epoch", default="epoch-2026-05-10-002-cli")
    p_epoch.add_argument("--expected-version", type=int, default=None)
    p_epoch.add_argument("--abort-id", default="CLI-ROLLBACK")

    p_metrics = sub.add_parser("metrics", help="Run offline hit-rate metrics over eval dataset")
    p_metrics.add_argument("--eval-file", default="", help="JSON file with offline_eval_cases")
    p_metrics.add_argument("--k", type=int, default=3, help="Cutoff k for NDCG@k and Recall@k")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "degraded":
        if args.blocker_file:
            blocker = Path(args.blocker_file)
            blocker.parent.mkdir(parents=True, exist_ok=True)
            blocker.write_text("blocker-file", encoding="utf-8")
            pipeline = WindTunnelIndexPipeline.from_config_dir(
                config_dir=args.config_dir,
                db_path=blocker / "nested.sqlite",
            )
            try:
                out = pipeline.run_degraded_demo(blocker_path=blocker)
            finally:
                pipeline.close()
        else:
            with tempfile.TemporaryDirectory() as tmpdir:
                blocker = Path(tmpdir) / "readonly_blocker"
                blocker.write_text("blocker-file", encoding="utf-8")
                pipeline = WindTunnelIndexPipeline.from_config_dir(
                    config_dir=args.config_dir,
                    db_path=blocker / "nested.sqlite",
                )
                try:
                    out = pipeline.run_degraded_demo(blocker_path=blocker)
                finally:
                    pipeline.close()
        print(json.dumps(out, indent=2, ensure_ascii=False))
        return 0

    pipeline = WindTunnelIndexPipeline.from_config_dir(
        config_dir=args.config_dir,
        db_path=args.db_path,
    )
    try:
        output: dict[str, Any]
        if args.command == "demo":
            output = pipeline.run_demo(export_path=args.export_json or None)
        elif args.command == "late-fault":
            output = pipeline.run_late_fault_demo(
                sample_path=args.sample_file or None
            )
        elif args.command == "search":
            pipeline.bootstrap_from_seed()
            tags = [t.strip() for t in args.tags.split(",") if t.strip()]
            resp = pipeline.search_slots(
                {
                    "query_id": "CLI-SEARCH",
                    "mach_target": args.mach,
                    "reynolds_min": args.reynolds_min,
                    "test_section": args.section,
                    "sting_mount": args.mount,
                    "acoustic_tags": tags,
                    "top_k": args.top_k,
                }
            )
            output = resp.to_dict()
        elif args.command == "epoch":
            pipeline.bootstrap_from_seed()
            head = pipeline.epochs.current_state()
            if args.action == "status":
                output = {
                    "state": head.to_dict(),
                    "journal_valid": pipeline.journal.verify_chain().to_dict(),
                }
            elif args.action == "switch":
                exp_ver = head.epoch_version if args.expected_version is None else args.expected_version
                output = pipeline.ingest_deltas_and_publish(
                    raw_events=[],
                    target_epoch_id=args.target_epoch,
                    expected_version=exp_ver,
                    reason="cli-epoch-switch",
                )
            else:
                exp_ver = head.epoch_version if args.expected_version is None else args.expected_version
                output = pipeline.rollback_to_epoch(
                    rollback_to_epoch_id=args.target_epoch,
                    expected_version=exp_ver,
                    abort_id=args.abort_id,
                ).to_dict()
        elif args.command == "metrics":
            eval_path = (
                Path(args.eval_file)
                if args.eval_file
                else (_project_root() / "sample_data" / "aero_search_eval_queries.json")
            )
            data = json.loads(eval_path.read_text(encoding="utf-8"))
            cases = data.get("offline_eval_cases", data) if isinstance(data, dict) else data
            output = pipeline.evaluate_offline(cases, k=args.k).to_dict()
        else:
            parser.error(f"unknown command: {args.command}")
            return 2

        print(json.dumps(output, indent=2, ensure_ascii=False))
        return 0
    except (ValueError, KeyError, OSError) as exc:
        print(
            json.dumps({"error": type(exc).__name__, "detail": str(exc)}, ensure_ascii=False),
            file=sys.stderr,
        )
        return 1
    finally:
        pipeline.close()


if __name__ == "__main__":
    sys.exit(main())
