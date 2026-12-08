from __future__ import annotations

from collections import deque
from dataclasses import replace
import json
from pathlib import Path
from typing import Any

from wind_tunnel_index.aero_index_journal import (
    AeroIndexJournalService,
    ExportReceipt,
    JournalAction,
)
from wind_tunnel_index.balance_abort_tombstone import (
    BalanceAbortOrder,
    BalanceAbortService,
    SlotWindowView,
    parse_utc_epoch_seconds,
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

    def _slot_view_from_dict(self, raw: Any) -> SlotWindowView:
        if isinstance(raw, SlotWindowView):
            return raw
        if not isinstance(raw, dict):
            raise ValueError("slot view must be an object")
        start = raw.get("start_epoch_s", raw.get("start_utc"))
        end = raw.get("end_epoch_s", raw.get("end_utc"))
        start_s = int(start) if isinstance(start, (int, float)) and not isinstance(start, bool) else parse_utc_epoch_seconds(str(start))
        end_s = int(end) if isinstance(end, (int, float)) and not isinstance(end, bool) else parse_utc_epoch_seconds(str(end))
        return SlotWindowView(
            slot_id=str(raw["slot_id"]).strip(),
            tunnel_unit=str(raw.get("tunnel_unit", "")).strip(),
            balance_id=str(raw["balance_id"]).strip(),
            start_epoch_s=start_s,
            end_epoch_s=end_s,
        )

    def _publish_tombstone_epoch(
        self,
        *,
        target_epoch: str,
        expected_version: int | None,
        reason: str,
        actor: str = "balance-safety-guard",
    ) -> tuple[EpochSwitchOutcome, Any]:
        """Rebuild the segment against current tombstones and publish the epoch under the version lock."""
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
                actor=actor,
                reason=reason,
            )
        )
        if outcome.accepted:
            self.index.activate_segment(
                self.index.restore_epoch_segment(target_epoch, outcome.state.config_hash)
            )
        return outcome, merge_summary

    def apply_balance_abort(
        self,
        abort_payload: dict[str, Any],
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        order = BalanceAbortOrder.from_dict(abort_payload)
        slots = self._active_slot_windows()
        receipt = self.tombstones.apply_abort_order(order, slots)
        target_epoch = order.effective_epoch
        outcome, merge_summary = self._publish_tombstone_epoch(
            target_epoch=target_epoch,
            expected_version=expected_version,
            reason=f"abort:{order.abort_id}:{order.severity.value}",
        )
        return {
            "abort_receipt": receipt.to_dict(),
            "isolation_view": self.tombstones.isolation_view(),
            "merge_total_postings": merge_summary.total_postings,
            "epoch_outcome": outcome.to_dict(),
        }

    def handle_balance_fault_record(
        self,
        fault_payload: dict[str, Any],
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        """Single existing balance entry point routing a normal abort or a late-fault adjudication."""
        order = BalanceAbortOrder.from_dict(fault_payload)
        explicit_action = str(fault_payload.get("action", "")).strip().upper()
        wants_adjudication = (
            order.is_late_arrival
            or bool(fault_payload.get("adjudicate"))
            or explicit_action in {"ADJUDICATE", "LATE_FAULT", "LATE_FAULT_RECORD"}
        )
        if wants_adjudication:
            return self.adjudicate_late_balance_fault(
                fault_payload, expected_version=expected_version
            )
        result = self.apply_balance_abort(fault_payload, expected_version=expected_version)
        return {"mode": "ABORT_APPLY", **result}

    def adjudicate_late_balance_fault(
        self,
        fault_payload: dict[str, Any],
        expected_version: int | None = None,
        slot_views: list[dict[str, Any] | SlotWindowView] | None = None,
    ) -> dict[str, Any]:
        """Adjudicate a late-arriving fault record against the current schedule (incl. balance swaps).

        The receipt decides which windows recover and which isolations remain in force; the resulting
        isolation state is published as a new epoch so retrieval caches and the hash-chain audit align.
        """
        order = BalanceAbortOrder.from_dict(fault_payload)
        if slot_views is None:
            raw_slots = fault_payload.get("slots")
            slot_views = raw_slots if isinstance(raw_slots, list) else None
        if slot_views is not None:
            slots = [self._slot_view_from_dict(raw) for raw in slot_views]
        else:
            slots = self._active_slot_windows()

        receipt = self.tombstones.adjudicate_late_fault(order, slots)
        target_epoch = order.target_epoch or f"adjudication-{order.abort_id}"
        outcome, merge_summary = self._publish_tombstone_epoch(
            target_epoch=target_epoch,
            expected_version=expected_version,
            reason=f"late-fault-adjudication:{order.abort_id}:{order.severity.value}",
            actor="balance-adjudicator",
        )
        if outcome.accepted:
            self.journal.append_record(
                epoch_id=target_epoch,
                action=JournalAction.BALANCE_ADJUDICATION,
                config_hash=outcome.state.config_hash,
                payload_summary={
                    "abort_id": order.abort_id,
                    "fault_balance_id": order.balance_id,
                    "arrived_utc": order.arrived_utc,
                    "restored_slot_ids": list(receipt.restored_slot_ids),
                    "continued_isolation_ids": list(receipt.continued_isolation_ids),
                    "newly_isolated_slot_ids": list(receipt.newly_isolated_slot_ids),
                    "active_tombstone_count": receipt.active_tombstone_count,
                    "whole_segment_frozen": False,
                    "retrieval_consistent": bool(
                        receipt.reconciliation and receipt.reconciliation.consistent
                    ),
                },
            )
        return {
            "mode": "LATE_FAULT_ADJUDICATION",
            "adjudication": receipt.to_dict(),
            "abort_receipt": receipt.to_dict(),
            "isolation_view": self.tombstones.isolation_view(),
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
        """Version-locked schedule rollback coordinated with balance tombstones.

        The WAL optimistic version check runs FIRST. If it fails (stale/expired version or unknown
        epoch) the previous abort isolation state is preserved untouched so retrieval and the audit
        chain keep operating; the returned outcome carries the preserved isolation view. Only after
        the epoch rollback is committed is the matching tombstone checkpoint restored and its receipt
        attached to the outcome.
        """
        outcome = self.epochs.rollback_to_epoch(
            EpochRollbackRequest(
                rollback_to_epoch_id=rollback_to_epoch_id,
                expected_version=expected_version,
                abort_id=abort_id,
                reason=reason,
            )
        )

        if outcome.accepted:
            if self.tombstones.has_checkpoint(rollback_to_epoch_id):
                balance_receipt = self.tombstones.rollback_abort_to_epoch(
                    rollback_to_epoch_id, abort_id
                )
                balance_payload = balance_receipt.to_dict()
            else:
                view = self.tombstones.isolation_view()
                reconciliation = self.tombstones.reconcile_isolation(view["isolated_slot_ids"])
                balance_payload = {
                    "abort_id": abort_id,
                    "balance_id": "ROLLBACK",
                    "version_status": "OK",
                    "accepted": True,
                    "state_preserved": False,
                    **view,
                    "restored_slot_ids": [],
                    "continued_isolation_ids": view["isolated_slot_ids"],
                    "reconciliation": reconciliation.to_dict(),
                    "retrieval_consistent": reconciliation.consistent,
                }
            return replace(
                outcome,
                balance_rollback=balance_payload,
                tombstone_state_preserved=False,
            )

        # Rejected rollback (stale version / unknown epoch): preserve the old abort state.
        view = self.tombstones.isolation_view()
        reconciliation = self.tombstones.reconcile_isolation(view["isolated_slot_ids"])
        balance_payload = {
            "abort_id": abort_id,
            "balance_id": "ROLLBACK",
            "version_status": outcome.error_code,
            "accepted": False,
            "state_preserved": True,
            "active_tombstone_count": view["active_tombstone_count"],
            "isolated_slot_ids": view["isolated_slot_ids"],
            "retrieval_isolated_slot_ids": view["retrieval_excluded_slot_ids"],
            "restored_slot_ids": [],
            "continued_isolation_ids": view["isolated_slot_ids"],
            "still_isolated_slot_ids": view["isolated_slot_ids"],
            "retrieval_consistent": reconciliation.consistent,
            "reconciliation": reconciliation.to_dict(),
        }
        return replace(
            outcome,
            balance_rollback=balance_payload,
            tombstone_state_preserved=True,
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

    def run_late_fault_demo(
        self, sample_path: str | Path | None = None
    ) -> dict[str, Any]:
        """End-to-end narrative demo: overload abort -> rollback entry -> late fault adjudication.

        Exercises the exact guarantees from the balance rollback scenario:
        receipt/retrieval agreement, version-less isolation records restorable on switch-back,
        stale-version rollback preserving the old abort state, and per-window adjudication of a
        late fault (balance-swapped windows recover; windows still on the faulty balance stay
        isolated; other active faults keep their isolations).
        """
        sample_dir = _default_project_root() / "sample_data"
        path = Path(sample_path) if sample_path else (
            sample_dir / "balance_late_fault_adjudication.json"
        )
        scenario = json.loads(path.read_text(encoding="utf-8"))

        seed_res = self.bootstrap_from_seed()
        # Clean pre-abort checkpoint used to demonstrate switch-back restoration.
        self.tombstones.save_checkpoint("epoch-lf-clean")

        initial_order = BalanceAbortOrder.from_dict(scenario["initial_abort"])
        initial_slots = [self._slot_view_from_dict(s) for s in scenario["prior_slots"]]
        initial_receipt = self.tombstones.apply_abort_order(initial_order, initial_slots)

        second_order = BalanceAbortOrder.from_dict(scenario["other_fault_abort"])
        second_slots = [self._slot_view_from_dict(s) for s in scenario["prior_slots"]]
        second_receipt = self.tombstones.apply_abort_order(second_order, second_slots)

        current_slots = [self._slot_view_from_dict(s) for s in scenario["current_slots"]]
        adjudication_res = self.adjudicate_late_balance_fault(
            scenario["late_fault"], slot_views=current_slots
        )
        adj = adjudication_res["adjudication"]

        # R2: the version-less late record left a restorable isolation snapshot.
        late_id = scenario["late_fault"]["abort_id"]
        late_epoch = BalanceAbortOrder.from_dict(scenario["late_fault"]).effective_epoch
        versionless_record = self.tombstones.get_isolation_record(late_id)
        checkpoint_present = self.tombstones.has_checkpoint(late_epoch)

        # Roll the schedule back to the clean checkpoint, then switch back to the late version:
        # the adjudicated isolation must be restored.
        clean_rb = self.tombstones.rollback_abort_to_epoch("epoch-lf-clean", "LF-DEMO-CLEAN")
        restored_from_late = self.tombstones.rollback_abort_to_epoch(late_epoch, late_id)

        # R3: a stale expected version for the epoch rollback must preserve current isolation.
        head = self.epochs.current_state()
        stale_outcome = self.rollback_to_epoch(
            rollback_to_epoch_id=head.epoch_id,
            expected_version=head.epoch_version - 1 if head.epoch_version > 0 else 999,
            abort_id=late_id,
            reason="late-fault-stale-rollback-probe",
        )
        stale_preserved_ids = list(
            stale_outcome.balance_rollback.get("isolated_slot_ids", [])
            if stale_outcome.balance_rollback
            else []
        )

        journal_verification = self.journal.verify_chain().to_dict()

        # Receipt <-> retrieval agreement for the adjudication receipt itself.
        reconciliation = self.tombstones.reconcile_receipt(
            self.tombstones.get_adjudication(adj["adjudication_id"]) or adj
        ) if self.tombstones.get_adjudication(adj["adjudication_id"]) else None

        return {
            "status": "OK",
            "seed_publish": seed_res,
            "initial_abort_receipt": initial_receipt.to_dict(),
            "other_fault_receipt": second_receipt.to_dict(),
            "late_adjudication": adjudication_res,
            "versionless_isolation_record": (
                versionless_record.to_dict() if versionless_record else None
            ),
            "versionless_checkpoint_epoch": late_epoch,
            "versionless_checkpoint_present": checkpoint_present,
            "clean_rollback": clean_rb.to_dict(),
            "switch_back_to_late_version": restored_from_late.to_dict(),
            "stale_version_rollback": stale_outcome.to_dict(),
            "stale_preserved_isolated_ids": stale_preserved_ids,
            "journal_verification": journal_verification,
            "receipt_retrieval_reconciliation": (
                reconciliation.to_dict() if reconciliation else adj.get("reconciliation")
            ),
        }
