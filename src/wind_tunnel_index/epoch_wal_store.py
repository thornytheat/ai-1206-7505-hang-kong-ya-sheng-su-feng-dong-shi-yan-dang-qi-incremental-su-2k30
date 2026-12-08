from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any


@dataclass(frozen=True)
class EpochHeadRow:
    epoch_id: str
    epoch_version: int
    config_hash: str
    active_segment_id: str
    slot_count: int
    tombstone_count: int
    status: str
    updated_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "epoch_version": self.epoch_version,
            "config_hash": self.config_hash,
            "active_segment_id": self.active_segment_id,
            "slot_count": self.slot_count,
            "tombstone_count": self.tombstone_count,
            "status": self.status,
            "updated_utc": self.updated_utc,
        }


@dataclass(frozen=True)
class EpochSnapshotRow:
    epoch_id: str
    epoch_version: int
    config_hash: str
    active_segment_id: str
    slot_count: int
    tombstone_count: int
    snapshot_payload: dict[str, Any]
    recorded_utc: str


class EpochWalStore:
    """SQLite WAL persistence with BEGIN IMMEDIATE optimistic version locking and unwritable-path fallback."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._requested_path = str(db_path)
        self._degraded_mode = False
        self._degraded_reason = ""
        self._conn = self._open_connection(self._requested_path)
        self._init_schema()

    @property
    def degraded_mode(self) -> bool:
        return self._degraded_mode

    @property
    def degraded_reason(self) -> str:
        return self._degraded_reason

    @property
    def requested_path(self) -> str:
        return self._requested_path

    def _open_connection(self, path_str: str) -> sqlite3.Connection:
        if path_str == ":memory:":
            conn = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            return conn
        target = Path(path_str)
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(target), timeout=5.0, check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=5000")
            return conn
        except (OSError, sqlite3.Error) as exc:
            self._degraded_mode = True
            self._degraded_reason = f"WAL_PATH_UNWRITABLE:{type(exc).__name__}"
            conn = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            return conn

    def _init_schema(self) -> None:
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS epoch_head (
                lock_id INTEGER PRIMARY KEY CHECK (lock_id = 1),
                epoch_id TEXT NOT NULL,
                epoch_version INTEGER NOT NULL,
                config_hash TEXT NOT NULL,
                active_segment_id TEXT NOT NULL,
                slot_count INTEGER NOT NULL,
                tombstone_count INTEGER NOT NULL,
                status TEXT NOT NULL,
                updated_utc TEXT NOT NULL
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS epoch_snapshots (
                epoch_id TEXT PRIMARY KEY,
                epoch_version INTEGER NOT NULL,
                config_hash TEXT NOT NULL,
                active_segment_id TEXT NOT NULL,
                slot_count INTEGER NOT NULL,
                tombstone_count INTEGER NOT NULL,
                snapshot_json TEXT NOT NULL,
                recorded_utc TEXT NOT NULL
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS switch_audit_log (
                seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
                from_epoch_id TEXT NOT NULL,
                to_epoch_id TEXT NOT NULL,
                from_version INTEGER NOT NULL,
                to_version INTEGER NOT NULL,
                action TEXT NOT NULL,
                actor TEXT NOT NULL,
                reason TEXT NOT NULL,
                recorded_utc TEXT NOT NULL
            )
            """
        )
        existing = self._conn.execute("SELECT lock_id FROM epoch_head WHERE lock_id = 1").fetchone()
        if existing is None:
            now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            self._conn.execute(
                """
                INSERT INTO epoch_head (
                    lock_id, epoch_id, epoch_version, config_hash,
                    active_segment_id, slot_count, tombstone_count, status, updated_utc
                ) VALUES (1, 'bootstrap', 0, 'bootstrap', 'seg-bootstrap-000', 0, 0, 'ACTIVE', ?)
                """,
                (now_utc,),
            )

    def read_head(self) -> EpochHeadRow:
        row = self._conn.execute("SELECT * FROM epoch_head WHERE lock_id = 1").fetchone()
        assert row is not None
        return EpochHeadRow(
            epoch_id=str(row["epoch_id"]),
            epoch_version=int(row["epoch_version"]),
            config_hash=str(row["config_hash"]),
            active_segment_id=str(row["active_segment_id"]),
            slot_count=int(row["slot_count"]),
            tombstone_count=int(row["tombstone_count"]),
            status=str(row["status"]),
            updated_utc=str(row["updated_utc"]),
        )

    def read_snapshot(self, epoch_id: str) -> EpochSnapshotRow | None:
        row = self._conn.execute(
            "SELECT * FROM epoch_snapshots WHERE epoch_id = ?", (epoch_id,)
        ).fetchone()
        if row is None:
            return None
        return EpochSnapshotRow(
            epoch_id=str(row["epoch_id"]),
            epoch_version=int(row["epoch_version"]),
            config_hash=str(row["config_hash"]),
            active_segment_id=str(row["active_segment_id"]),
            slot_count=int(row["slot_count"]),
            tombstone_count=int(row["tombstone_count"]),
            snapshot_payload=json.loads(str(row["snapshot_json"])),
            recorded_utc=str(row["recorded_utc"]),
        )

    def list_audit_log(self) -> list[dict[str, Any]]:
        rows = self._conn.execute("SELECT * FROM switch_audit_log ORDER BY seq_id ASC").fetchall()
        return [dict(r) for r in rows]

    def commit_epoch_switch_immediate(
        self,
        expected_version: int,
        new_epoch_id: str,
        new_config_hash: str,
        active_segment_id: str,
        slot_count: int,
        tombstone_count: int,
        snapshot_payload: dict[str, Any],
        action: str,
        actor: str,
        reason: str,
        status: str = "ACTIVE",
    ) -> tuple[bool, EpochHeadRow]:
        """Execute BEGIN IMMEDIATE optimistic version lock switch."""
        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            current = self.read_head()
            if current.epoch_version != expected_version:
                self._conn.execute("ROLLBACK")
                return False, current

            next_version = current.epoch_version + 1
            cur = self._conn.execute(
                """
                UPDATE epoch_head
                SET epoch_id = ?,
                    epoch_version = ?,
                    config_hash = ?,
                    active_segment_id = ?,
                    slot_count = ?,
                    tombstone_count = ?,
                    status = ?,
                    updated_utc = ?
                WHERE lock_id = 1 AND epoch_version = ?
                """,
                (
                    new_epoch_id,
                    next_version,
                    new_config_hash,
                    active_segment_id,
                    slot_count,
                    tombstone_count,
                    status,
                    now_utc,
                    expected_version,
                ),
            )
            if cur.rowcount != 1:
                self._conn.execute("ROLLBACK")
                return False, self.read_head()

            self._conn.execute(
                """
                INSERT OR REPLACE INTO epoch_snapshots (
                    epoch_id, epoch_version, config_hash, active_segment_id,
                    slot_count, tombstone_count, snapshot_json, recorded_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    new_epoch_id,
                    next_version,
                    new_config_hash,
                    active_segment_id,
                    slot_count,
                    tombstone_count,
                    json.dumps(snapshot_payload, sort_keys=True, ensure_ascii=True),
                    now_utc,
                ),
            )
            self._conn.execute(
                """
                INSERT INTO switch_audit_log (
                    from_epoch_id, to_epoch_id, from_version, to_version,
                    action, actor, reason, recorded_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    current.epoch_id,
                    new_epoch_id,
                    current.epoch_version,
                    next_version,
                    action,
                    actor,
                    reason,
                    now_utc,
                ),
            )
            self._conn.execute("COMMIT")
            return True, self.read_head()
        except Exception:
            try:
                self._conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def close(self) -> None:
        self._conn.close()
