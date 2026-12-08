from __future__ import annotations

from typing import Any

from wind_tunnel_index.aero_index_journal.contracts import JournalAction
from wind_tunnel_index.aero_index_journal.service import AeroIndexJournalService
from wind_tunnel_index.blowdown_slot_match.service import BlowdownSlotMatchService
from wind_tunnel_index.epoch_wal_store import EpochHeadRow, EpochWalStore
from wind_tunnel_index.mach_band_inv_idx.service import MachBandIndexService

from .contracts import (
    EpochRollbackRequest,
    EpochState,
    EpochSwitchOutcome,
    EpochSwitchRequest,
    InvalidationBroadcast,
    compute_epoch_config_hash,
)


def _to_epoch_state(row: EpochHeadRow) -> EpochState:
    return EpochState(
        epoch_id=row.epoch_id,
        epoch_version=row.epoch_version,
        config_hash=row.config_hash,
        active_segment_id=row.active_segment_id,
        slot_count=row.slot_count,
        tombstone_count=row.tombstone_count,
        status=row.status,
    )


class TunnelEpochSwitchService:
    """Atomic SQLite WAL epoch switch/rollback controller with config_hash invalidation broadcast."""

    def __init__(
        self,
        wal_store: EpochWalStore,
        index_service: MachBandIndexService,
        match_service: BlowdownSlotMatchService,
        journal_service: AeroIndexJournalService,
        code_version: str = "wind-tunnel-index/1.0.0",
    ) -> None:
        self._wal_store = wal_store
        self._index_service = index_service
        self._match_service = match_service
        self._journal_service = journal_service
        self._code_version = code_version

    def current_state(self) -> EpochState:
        return _to_epoch_state(self._wal_store.read_head())

    def _broadcast_invalidation(
        self, new_config_hash: str, epoch_id: str
    ) -> InvalidationBroadcast:
        ack_idx = self._index_service.invalidate_cache(new_config_hash, epoch_id)
        ack_match = self._match_service.invalidate_cache(new_config_hash, epoch_id)
        ack_journal = self._journal_service.invalidate_cache(new_config_hash, epoch_id)
        return InvalidationBroadcast(
            epoch_id=epoch_id,
            new_config_hash=new_config_hash,
            acks=(ack_idx.to_dict(), ack_match.to_dict(), ack_journal.to_dict()),
        )

    def switch_epoch(self, req: EpochSwitchRequest) -> EpochSwitchOutcome:
        new_hash = compute_epoch_config_hash(
            code_version=self._code_version,
            epoch_id=req.target_epoch_id,
            segment_digest=req.segment_digest,
            tombstone_digest=req.tombstone_digest,
            policy_params=req.policy_params,
        )
        snapshot_payload: dict[str, Any] = {
            "epoch_id": req.target_epoch_id,
            "segment_id": req.segment_id,
            "segment_digest": req.segment_digest,
            "tombstone_digest": req.tombstone_digest,
            "policy_params": req.policy_params,
            "slot_count": req.slot_count,
            "tombstone_count": req.tombstone_count,
        }
        committed, head = self._wal_store.commit_epoch_switch_immediate(
            expected_version=req.expected_version,
            new_epoch_id=req.target_epoch_id,
            new_config_hash=new_hash,
            active_segment_id=req.segment_id,
            slot_count=req.slot_count,
            tombstone_count=req.tombstone_count,
            snapshot_payload=snapshot_payload,
            action="EPOCH_PUBLISH",
            actor=req.actor,
            reason=req.reason,
            status="ACTIVE",
        )
        if not committed:
            return EpochSwitchOutcome(
                accepted=False,
                state=_to_epoch_state(head),
                broadcast=None,
                error_code="STALE_EPOCH_CONFLICT",
                degraded_wal_fallback=self._wal_store.degraded_mode,
                wal_degraded_reason=self._wal_store.degraded_reason,
            )

        broadcast = self._broadcast_invalidation(new_hash, req.target_epoch_id)
        self._journal_service.append_record(
            epoch_id=req.target_epoch_id,
            action=JournalAction.EPOCH_PUBLISH,
            config_hash=new_hash,
            payload_summary={
                "epoch_version": head.epoch_version,
                "segment_id": req.segment_id,
                "slot_count": req.slot_count,
                "tombstone_count": req.tombstone_count,
                "reason": req.reason,
            },
        )
        err_code = (
            "WAL_DEGRADED_FALLBACK"
            if self._wal_store.degraded_mode
            else "OK"
        )
        return EpochSwitchOutcome(
            accepted=True,
            state=_to_epoch_state(head),
            broadcast=broadcast,
            error_code=err_code,
            degraded_wal_fallback=self._wal_store.degraded_mode,
            wal_degraded_reason=self._wal_store.degraded_reason,
        )

    def rollback_to_epoch(self, req: EpochRollbackRequest) -> EpochSwitchOutcome:
        snap = self._wal_store.read_snapshot(req.rollback_to_epoch_id)
        if snap is None:
            return EpochSwitchOutcome(
                accepted=False,
                state=self.current_state(),
                broadcast=None,
                error_code="UNKNOWN_ROLLBACK_EPOCH",
                degraded_wal_fallback=self._wal_store.degraded_mode,
                wal_degraded_reason=self._wal_store.degraded_reason,
            )

        restored_hash = compute_epoch_config_hash(
            code_version=self._code_version,
            epoch_id=snap.epoch_id,
            segment_digest=str(snap.snapshot_payload.get("segment_digest", "")),
            tombstone_digest=str(snap.snapshot_payload.get("tombstone_digest", "")),
            policy_params=dict(snap.snapshot_payload.get("policy_params", {})),
        )
        committed, head = self._wal_store.commit_epoch_switch_immediate(
            expected_version=req.expected_version,
            new_epoch_id=snap.epoch_id,
            new_config_hash=restored_hash,
            active_segment_id=snap.active_segment_id,
            slot_count=snap.slot_count,
            tombstone_count=snap.tombstone_count,
            snapshot_payload=snap.snapshot_payload,
            action="BALANCE_ABORT_ROLLBACK",
            actor=req.actor,
            reason=f"{req.abort_id}: {req.reason}",
            status="ROLLED_BACK",
        )
        if not committed:
            return EpochSwitchOutcome(
                accepted=False,
                state=_to_epoch_state(head),
                broadcast=None,
                error_code="STALE_EPOCH_CONFLICT",
                degraded_wal_fallback=self._wal_store.degraded_mode,
                wal_degraded_reason=self._wal_store.degraded_reason,
            )

        if self._index_service.has_epoch_snapshot(snap.epoch_id):
            self._index_service.restore_epoch_segment(snap.epoch_id, restored_hash)
        broadcast = self._broadcast_invalidation(restored_hash, snap.epoch_id)
        self._journal_service.append_record(
            epoch_id=snap.epoch_id,
            action=JournalAction.BALANCE_ABORT_ROLLBACK,
            config_hash=restored_hash,
            payload_summary={
                "epoch_version": head.epoch_version,
                "abort_id": req.abort_id,
                "restored_epoch": snap.epoch_id,
                "segment_id": snap.active_segment_id,
                "reason": req.reason,
            },
        )
        err_code = (
            "WAL_DEGRADED_FALLBACK"
            if self._wal_store.degraded_mode
            else "OK"
        )
        return EpochSwitchOutcome(
            accepted=True,
            state=_to_epoch_state(head),
            broadcast=broadcast,
            error_code=err_code,
            degraded_wal_fallback=self._wal_store.degraded_mode,
            wal_degraded_reason=self._wal_store.degraded_reason,
        )
