from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile
from typing import Any

from .contracts import (
    ExportReceipt,
    JournalAction,
    JournalCacheAck,
    JournalEntry,
    JournalVerification,
    compute_journal_entry_hash,
)

GENESIS_HASH = "0" * 64


class AeroIndexJournalService:
    """SHA-256 hash-chained index publish/rollback journal with config_hash cache and atomic fsync export."""

    def __init__(self, code_version: str = "wind-tunnel-index/1.0.0") -> None:
        self._code_version = code_version
        self._entries: list[JournalEntry] = []
        self._current_config_hash: str = "bootstrap"
        self._current_epoch_id: str = "bootstrap"
        self._summary_cache: dict[str, dict[str, Any]] = {}
        self._in_memory_fallback_exports: dict[str, str] = {}

    @property
    def entries(self) -> tuple[JournalEntry, ...]:
        return tuple(self._entries)

    @property
    def tail_hash(self) -> str:
        return self._entries[-1].entry_hash if self._entries else GENESIS_HASH

    @property
    def cache_size(self) -> int:
        return len(self._summary_cache)

    def append_record(
        self,
        epoch_id: str,
        action: JournalAction,
        config_hash: str,
        payload_summary: dict[str, Any],
        recorded_utc: str | None = None,
    ) -> JournalEntry:
        seq_no = len(self._entries) + 1
        ts = recorded_utc or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        prev_hash = self.tail_hash
        entry_hash = compute_journal_entry_hash(
            seq_no=seq_no,
            epoch_id=epoch_id,
            action=action,
            config_hash=config_hash,
            prev_entry_hash=prev_hash,
            payload_summary=payload_summary,
            recorded_utc=ts,
        )
        entry = JournalEntry(
            seq_no=seq_no,
            epoch_id=epoch_id,
            action=action,
            config_hash=config_hash,
            prev_entry_hash=prev_hash,
            entry_hash=entry_hash,
            payload_summary=dict(payload_summary),
            recorded_utc=ts,
        )
        self._entries.append(entry)
        self._current_epoch_id = epoch_id
        self._current_config_hash = config_hash
        return entry

    def verify_chain(
        self, custom_entries: list[JournalEntry] | None = None
    ) -> JournalVerification:
        target = self._entries if custom_entries is None else custom_entries
        expected_prev = GENESIS_HASH
        for idx, entry in enumerate(target, start=1):
            if entry.seq_no != idx:
                return JournalVerification(
                    valid=False,
                    checked_entries=idx - 1,
                    broken_seq=entry.seq_no,
                    reason=f"sequence gap: expected {idx}, got {entry.seq_no}",
                )
            if entry.prev_entry_hash != expected_prev:
                return JournalVerification(
                    valid=False,
                    checked_entries=idx - 1,
                    broken_seq=entry.seq_no,
                    reason="prev_entry_hash mismatch",
                )
            recomputed = compute_journal_entry_hash(
                seq_no=entry.seq_no,
                epoch_id=entry.epoch_id,
                action=entry.action,
                config_hash=entry.config_hash,
                prev_entry_hash=entry.prev_entry_hash,
                payload_summary=entry.payload_summary,
                recorded_utc=entry.recorded_utc,
            )
            if recomputed != entry.entry_hash:
                return JournalVerification(
                    valid=False,
                    checked_entries=idx - 1,
                    broken_seq=entry.seq_no,
                    reason="entry_hash tamper detected",
                )
            expected_prev = entry.entry_hash
        return JournalVerification(
            valid=True,
            checked_entries=len(target),
            broken_seq=None,
            reason="HASH_CHAIN_VALID",
        )

    def invalidate_cache(
        self, new_config_hash: str, epoch_id: str
    ) -> JournalCacheAck:
        prev = self._current_config_hash
        evicted = len(self._summary_cache)
        self._summary_cache.clear()
        self._current_config_hash = new_config_hash
        self._current_epoch_id = epoch_id
        return JournalCacheAck(
            module_name="aero_index_journal",
            previous_config_hash=prev,
            new_config_hash=new_config_hash,
            evicted_entries=evicted,
            epoch_id=epoch_id,
        )

    def get_summary_view(
        self, epoch_id: str | None = None, config_hash: str | None = None
    ) -> tuple[dict[str, Any], bool]:
        eff_epoch = epoch_id or self._current_epoch_id
        eff_hash = config_hash or self._current_config_hash
        cache_key = f"{self._code_version}|{eff_epoch}|{eff_hash}|{len(self._entries)}"
        if cache_key in self._summary_cache:
            return dict(self._summary_cache[cache_key]), True

        verification = self.verify_chain()
        summary = {
            "epoch_id": eff_epoch,
            "config_hash": eff_hash,
            "entry_count": len(self._entries),
            "tail_hash": self.tail_hash,
            "chain_valid": verification.valid,
            "entries": [e.to_dict() for e in self._entries],
        }
        self._summary_cache[cache_key] = summary
        return dict(summary), False

    def export_json_atomic(
        self,
        target_path: str | Path,
        epoch_id: str | None = None,
        config_hash: str | None = None,
    ) -> ExportReceipt:
        """Atomically export journal JSON via temp file + fsync + os.replace, with degraded fallback on OSError."""
        summary, _ = self.get_summary_view(epoch_id=epoch_id, config_hash=config_hash)
        payload_text = json.dumps(summary, indent=2, ensure_ascii=False, sort_keys=True) + "\n"
        payload_bytes = payload_text.encode("utf-8")
        digest = hashlib.sha256(payload_bytes).hexdigest()

        dest = Path(target_path)
        tmp_path: str | None = None
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_path = tempfile.mkstemp(
                prefix=f".{dest.name}.",
                suffix=".tmp",
                dir=str(dest.parent),
            )
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload_bytes)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, dest)
            tmp_path = None
            return ExportReceipt(
                export_path=str(dest),
                sha256_hex=digest,
                byte_size=len(payload_bytes),
                epoch_id=summary["epoch_id"],
                config_hash=summary["config_hash"],
                degraded_fallback=False,
                status_code="EXPORT_ATOMIC_OK",
            )
        except OSError:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
            self._in_memory_fallback_exports[str(dest)] = payload_text
            return ExportReceipt(
                export_path=f"memory://{dest}",
                sha256_hex=digest,
                byte_size=len(payload_bytes),
                epoch_id=summary["epoch_id"],
                config_hash=summary["config_hash"],
                degraded_fallback=True,
                status_code="EXPORT_PATH_UNWRITABLE_MEMORY_FALLBACK",
            )

    def read_memory_fallback_export(self, original_target: str | Path) -> str | None:
        return self._in_memory_fallback_exports.get(str(Path(original_target)))
