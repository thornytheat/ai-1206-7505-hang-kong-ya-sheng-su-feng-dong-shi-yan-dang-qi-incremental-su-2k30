from __future__ import annotations

from collections import deque
import json
from pathlib import Path
from typing import Any

from wind_tunnel_index.aero_index_journal import (
    AeroIndexJournalService,
    ExportReceipt,
)
from wind_tunnel_index.balance_abort_tombstone import (
    BalanceAbortOrder,
    BalanceAbortService,
    SlotWindowView,
)
from wind_tunnel_index.blowdown_slot_match import (
    BlowdownSlotMatchService,
    MatchResponse,
    RetrievalQuery,
    RrfFusionPolicy,
)
from wind_tunnel_index.epoch_wal_store import EpochWalStore
from wind_tunnel_index.mach_band_inv_idx import MachBandIndexService
from wind_tunnel_index.run_fit_scorer import RunFitScorerService
from wind_tunnel_index.tunnel_delta_intake import (
    DeltaIntakeService,
    TunnelPolicyBounds,
)
from wind_tunnel_index.tunnel_epoch_switch import (
    EpochRollbackRequest,
    EpochSwitchOutcome,
    EpochSwitchRequest,
    TunnelEpochSwitchService,
)
from wind_tunnel_index.tunnel_hit_metrics import (
    EvalSuiteSummary,
    TunnelHitMetricsService,
)


class CycleDetectedError(ValueError):
    """Raised when a stage execution graph contains a cyclic dependency."""


DEFAULT_STAGE_GRAPH: dict[str, tuple[str, ...]] = {
    "tunnel_delta_intake": ("mach_band_inv_idx", "run_fit_scorer"),
    "balance_abort_tombstone": ("mach_band_inv_idx", "blowdown_slot_match"),
    "mach_band_inv_idx": ("blowdown_slot_match", "tunnel_epoch_switch"),
    "run_fit_scorer": ("blowdown_slot_match",),
    "blowdown_slot_match": ("tunnel_epoch_switch", "tunnel_hit_metrics"),
    "aero_index_journal": ("tunnel_epoch_switch",),
    "tunnel_epoch_switch": (),
    "tunnel_hit_metrics": (),
}


def validate_stage_dag(graph: dict[str, tuple[str, ...]]) -> list[str]:
    """Verify DAG acyclicity using Kahn's topological sort; raises CycleDetectedError on cycle."""
    in_degree: dict[str, int] = {node: 0 for node in graph}
    for node, deps in graph.items():
        for dep in deps:
            in_degree.setdefault(dep, 0)
            in_degree[dep] += 1

    queue: deque[str] = deque(sorted(n for n, deg in in_degree.items() if deg == 0))
    order: list[str] = []
    while queue:
        cur = queue.popleft()
        order.append(cur)
        for nxt in sorted(graph.get(cur, ())):
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)

    if len(order) != len(in_degree):
        cyclic_nodes = sorted(n for n, deg in in_degree.items() if deg > 0)
        raise CycleDetectedError(
            f"pipeline stage dependency cycle involving: {', '.join(cyclic_nodes)}"
        )
    return order


def _default_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


class WindTunnelIndexPipeline:
    """End-to-end orchestrator connecting all eight subpackages for subsonic wind tunnel slot indexing."""

    def __init__(
        self,
        policy: dict[str, Any],
        db_path: str | Path = ":memory:",
        stage_graph: dict[str, tuple[str, ...]] | None = None,
    ) -> None:
        self._stage_order = validate_stage_dag(stage_graph or DEFAULT_STAGE_GRAPH)
        self._policy = dict(policy)
        self._code_version = str(policy.get("code_version", "wind-tunnel-index/1.0.0"))
        self._wal_store = EpochWalStore(db_path=db_path)

        bounds = TunnelPolicyBounds.from_policy_dict(policy)
        self.intake = DeltaIntakeService(bounds=bounds)
        self.tombstones = BalanceAbortService()
        self.index = MachBandIndexService(
            code_version=self._code_version,
            mach_bucket_step=float(policy.get("mach_bucket_step", 0.05)),
        )
        mach_range = policy.get("subsonic_mach_range", [0.15, 0.85])
        self.scorer = RunFitScorerService(
            temperature=float(policy.get("temperature", 1.35)),
            energy_threshold=float(policy.get("energy_threshold", -1.20)),
            mach_min_envelope=float(mach_range[0]),
            mach_max_envelope=float(mach_range[1]),
        )
        self.matcher = BlowdownSlotMatchService(
            index_service=self.index,
            scorer_service=self.scorer,
            policy=RrfFusionPolicy.from_policy_dict(policy),
        )
        self.journal = AeroIndexJournalService(code_version=self._code_version)
        self.epochs = TunnelEpochSwitchService(
            wal_store=self._wal_store,
            index_service=self.index,
            match_service=self.matcher,
            journal_service=self.journal,
            code_version=self._code_version,
        )
        self.metrics = TunnelHitMetricsService()

    @classmethod
    def from_config_dir(
        cls,
        config_dir: str | Path | None = None,
        db_path: str | Path = ":memory:",
    ) -> WindTunnelIndexPipeline:
        cfg_root = Path(config_dir) if config_dir else (_default_project_root() / "configs")
        policy_path = cfg_root / "tunnel_policy.json"
        policy = json.loads(policy_path.read_text(encoding="utf-8"))
        return cls(policy=policy, db_path=db_path)

    @property
    def stage_order(self) -> list[str]:
        return list(self._stage_order)

    @property
    def policy(self) -> dict[str, Any]:
        return dict(self._policy)

    def close(self) -> None:
        self._wal_store.close()

    def _active_slot_windows(self) -> list[SlotWindowView]:
        seg = self.index.active_segment
        return [
            SlotWindowView(
                slot_id=p.slot_id,
                tunnel_unit=p.tunnel_unit,
                balance_id=p.balance_id,
                start_epoch_s=p.start_epoch_s,
                end_epoch_s=p.end_epoch_s,
            )
            for p in seg.postings_by_slot.values()
        ]

    def bootstrap_from_seed(
        self, seed_path: str | Path | None = None
    ) -> dict[str, Any]:
        path = (
            Path(seed_path)
            if seed_path
            else (_default_project_root() / "configs" / "blowdown_slots_seed.json")
        )
        seed_data = json.loads(path.read_text(encoding="utf-8"))
        epoch_id = str(seed_data.get("epoch_id", "epoch-seed-001"))
        raw_slots = list(seed_data.get("slots", []))
        return self.ingest_deltas_and_publish(
            raw_events=raw_slots,
            target_epoch_id=epoch_id,
            expected_version=self.epochs.current_state().epoch_version,
            reason="seed-bootstrap",
        )

    def ingest_deltas_and_publish(
        self,
        raw_events: list[dict[str, Any]],
        target_epoch_id: str,
        expected_version: int | None = None,
        reason: str = "delta-stream-publish",
    ) -> dict[str, Any]:
        head = self.epochs.current_state()
        exp_ver = head.epoch_version if expected_version is None else expected_version

        intake_report = self.intake.ingest_raw_dicts(raw_events)
        seg, merge_summary = self.index.build_merged_segment(
            delta_records=intake_report.accepted,
            epoch_id=target_epoch_id,
            config_hash="pending",
            active_tombstones=self.tombstones.active_tombstones(),
            commit_immediately=True,
        )
        outcome = self.epochs.switch_epoch(
            EpochSwitchRequest(
                target_epoch_id=target_epoch_id,
                expected_version=exp_ver,
                segment_id=seg.segment_id,
                segment_digest=seg.segment_digest,
                tombstone_digest=self.tombstones.tombstone_digest(),
                slot_count=len(seg.postings_by_slot),
                tombstone_count=len(self.tombstones.active_tombstones()),
                policy_params={
                    "rrf_k": self._policy.get("rrf_k", 60),
                    "temperature": self._policy.get("temperature", 1.35),
                    "energy_threshold": self._policy.get("energy_threshold", -1.20),
                },
                reason=reason,
            )
        )
        if outcome.accepted:
            self.tombstones.save_checkpoint(target_epoch_id)
            self.index.activate_segment(
                self.index.restore_epoch_segment(target_epoch_id, outcome.state.config_hash)
            )
        return {
            "intake": intake_report.to_summary_dict(),
            "merge": {
                "segment_id": merge_summary.segment_id,
                "total_postings": merge_summary.total_postings,
                "upserted_count": merge_summary.upserted_count,
                "purged_count": merge_summary.purged_count,
            },
            "epoch_outcome": outcome.to_dict(),
        }

    def apply_balance_abort(
        self,
        abort_payload: dict[str, Any],
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        order = BalanceAbortOrder.from_dict(abort_payload)
        slots = self._active_slot_windows()
        receipt = self.tombstones.apply_abort_order(order, slots)
        target_epoch = order.target_epoch or f"abort-{order.abort_id}"
        seg, merge_summary = self.index.build_merged_segment(
            delta_records=(),
            epoch_id=target_epoch,
            config_hash="pending",
            active_tombstones=self.tombstones.active_tombstones(),
            commit_immediately=True,
        )
        head = self.epochs.current_state()
        exp_ver = head.epoch_version if expected_version is None else expected_version
        outcome = self.epochs.switch_epoch(
            EpochSwitchRequest(
                target_epoch_id=target_epoch,
                expected_version=exp_ver,
                segment_id=seg.segment_id,
                segment_digest=seg.segment_digest,
                tombstone_digest=self.tombstones.tombstone_digest(),
                slot_count=len(seg.postings_by_slot),
                tombstone_count=len(self.tombstones.active_tombstones()),
                policy_params={
                    "rrf_k": self._policy.get("rrf_k", 60),
                    "temperature": self._policy.get("temperature", 1.35),
                    "energy_threshold": self._policy.get("energy_threshold", -1.20),
                },
                actor="balance-safety-guard",
                reason=f"abort:{order.abort_id}:{order.severity.value}",
            )
        )
        if outcome.accepted:
            self.index.activate_segment(
                self.index.restore_epoch_segment(target_epoch, outcome.state.config_hash)
            )
        return {
            "abort_receipt": receipt.to_dict(),
            "merge_total_postings": merge_summary.total_postings,
            "epoch_outcome": outcome.to_dict(),
        }

    def rollback_to_epoch(
        self,
        rollback_to_epoch_id: str,
        expected_version: int,
        abort_id: str = "ROLLBACK-MANUAL",
        reason: str = "balance-fault-rollback",
    ) -> EpochSwitchOutcome:
        if self.tombstones.has_checkpoint(rollback_to_epoch_id):
            self.tombstones.restore_checkpoint(rollback_to_epoch_id)
        return self.epochs.rollback_to_epoch(
            EpochRollbackRequest(
                rollback_to_epoch_id=rollback_to_epoch_id,
                expected_version=expected_version,
                abort_id=abort_id,
                reason=reason,
            )
        )

    def search_slots(self, query_payload: dict[str, Any]) -> MatchResponse:
        query = RetrievalQuery.from_dict(query_payload)
        head = self.epochs.current_state()
        return self.matcher.search(
            query=query,
            active_tombstones=self.tombstones.active_tombstones(),
            epoch_id=head.epoch_id,
            config_hash=head.config_hash,
        )

    def evaluate_offline(
        self, cases_payload: list[dict[str, Any]], k: int = 5
    ) -> EvalSuiteSummary:
        return self.metrics.evaluate_raw_dicts(cases_payload, k=k)

    def export_journal(self, target_path: str | Path) -> ExportReceipt:
        head = self.epochs.current_state()
        return self.journal.export_json_atomic(
            target_path=target_path,
            epoch_id=head.epoch_id,
            config_hash=head.config_hash,
        )

    def run_demo(self, export_path: str | Path | None = None) -> dict[str, Any]:
        sample_dir = _default_project_root() / "sample_data"
        seed_res = self.bootstrap_from_seed()
        deltas_raw = json.loads(
            (sample_dir / "blowdown_delta_stream_mixed.json").read_text(encoding="utf-8")
        )
        delta_res = self.ingest_deltas_and_publish(
            raw_events=deltas_raw["events"],
            target_epoch_id="epoch-2026-05-10-002-delta",
            reason="mixed-delta-intake",
        )
        aborts_raw = json.loads(
            (sample_dir / "balance_fault_abort_cases.json").read_text(encoding="utf-8")
        )
        abort_res = self.apply_balance_abort(aborts_raw["abort_orders"][0])
        queries_raw = json.loads(
            (sample_dir / "aero_search_eval_queries.json").read_text(encoding="utf-8")
        )
        in_dist_search = self.search_slots(queries_raw["search_queries"][0]).to_dict()
        ood_search = self.search_slots(queries_raw["search_queries"][1]).to_dict()

        cur_ver = self.epochs.current_state().epoch_version
        rollback_res = self.rollback_to_epoch(
            rollback_to_epoch_id="epoch-2026-05-10-002-delta",
            expected_version=cur_ver,
            abort_id=aborts_raw["abort_orders"][0]["abort_id"],
        ).to_dict()
        eval_summary = self.evaluate_offline(
            queries_raw["offline_eval_cases"], k=3
        ).to_dict()
        chain_ver = self.journal.verify_chain().to_dict()
        receipt = (
            self.export_journal(export_path).to_dict()
            if export_path
            else None
        )
        return {
            "status": "OK",
            "stage_order": self._stage_order,
            "seed_publish": seed_res,
            "delta_publish": delta_res,
            "balance_abort": abort_res,
            "rollback": rollback_res,
            "in_dist_search": in_dist_search,
            "ood_search": ood_search,
            "offline_eval": eval_summary,
            "journal_verification": chain_ver,
            "journal_export": receipt,
        }

    def run_degraded_demo(self, blocker_path: str | Path) -> dict[str, Any]:
        seed_res = self.bootstrap_from_seed()
        sample_dir = _default_project_root() / "sample_data"
        deltas_raw = json.loads(
            (sample_dir / "blowdown_delta_stream_mixed.json").read_text(encoding="utf-8")
        )
        delta_res = self.ingest_deltas_and_publish(
            raw_events=deltas_raw["events"],
            target_epoch_id="epoch-degraded-002",
            reason="degraded-unwritable-fallback-check",
        )
        stale_attempt = self.epochs.switch_epoch(
            EpochSwitchRequest(
                target_epoch_id="epoch-stale-attempt",
                expected_version=0,
                segment_id="seg-stale",
                segment_digest="0" * 64,
                tombstone_digest="0" * 64,
                slot_count=0,
                tombstone_count=0,
                reason="stale-version-probe",
            )
        ).to_dict()
        export_receipt = self.export_journal(
            Path(blocker_path) / "nested_journal.json"
        ).to_dict()
        return {
            "status": "DEGRADED_VERIFIED",
            "wal_degraded_mode": self._wal_store.degraded_mode,
            "wal_degraded_reason": self._wal_store.degraded_reason,
            "seed_publish": seed_res,
            "delta_publish": delta_res,
            "stale_epoch_rejection": stale_attempt,
            "export_fallback_receipt": export_receipt,
        }
