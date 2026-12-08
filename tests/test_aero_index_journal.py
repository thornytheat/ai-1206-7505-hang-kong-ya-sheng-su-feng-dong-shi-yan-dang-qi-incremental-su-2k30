from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from wind_tunnel_index.aero_index_journal import (
    AeroIndexJournalService,
    JournalAction,
    JournalEntry,
)


class TestAeroIndexJournal(unittest.TestCase):
    def test_hash_chain_append_and_verify_valid(self) -> None:
        journal = AeroIndexJournalService()
        e1 = journal.append_record("ep-1", JournalAction.EPOCH_PUBLISH, "h1", {"slots": 8})
        e2 = journal.append_record("ep-2", JournalAction.SEGMENT_MERGE, "h2", {"slots": 10})
        e3 = journal.append_record("ep-1", JournalAction.BALANCE_ABORT_ROLLBACK, "h1", {"abort": "A1"})
        self.assertEqual(e2.prev_entry_hash, e1.entry_hash)
        self.assertEqual(e3.prev_entry_hash, e2.entry_hash)
        ver = journal.verify_chain()
        self.assertTrue(ver.valid)
        self.assertEqual(ver.checked_entries, 3)

    def test_hash_chain_detects_tampered_payload_or_broken_link(self) -> None:
        journal = AeroIndexJournalService()
        e1 = journal.append_record("ep-1", JournalAction.EPOCH_PUBLISH, "h1", {"slots": 8})
        e2 = journal.append_record("ep-2", JournalAction.EPOCH_PUBLISH, "h2", {"slots": 9})
        tampered = JournalEntry(
            seq_no=e2.seq_no,
            epoch_id=e2.epoch_id,
            action=e2.action,
            config_hash=e2.config_hash,
            prev_entry_hash=e2.prev_entry_hash,
            entry_hash=e2.entry_hash,
            payload_summary={"slots": 999},
            recorded_utc=e2.recorded_utc,
        )
        ver = journal.verify_chain([e1, tampered])
        self.assertFalse(ver.valid)
        self.assertEqual(ver.broken_seq, 2)
        self.assertIn("tamper", ver.reason)

    def test_hash_chain_detects_sequence_gap(self) -> None:
        journal = AeroIndexJournalService()
        e1 = journal.append_record("ep-1", JournalAction.EPOCH_PUBLISH, "h1", {"slots": 8})
        gap_entry = JournalEntry(
            seq_no=3,
            epoch_id="ep-3",
            action=JournalAction.EPOCH_PUBLISH,
            config_hash="h3",
            prev_entry_hash=e1.entry_hash,
            entry_hash=e1.entry_hash,
            payload_summary={},
            recorded_utc=e1.recorded_utc,
        )
        ver = journal.verify_chain([e1, gap_entry])
        self.assertFalse(ver.valid)
        self.assertEqual(ver.broken_seq, 3)

    def test_config_hash_summary_cache_hit_and_invalidation(self) -> None:
        journal = AeroIndexJournalService()
        journal.append_record("ep-1", JournalAction.EPOCH_PUBLISH, "hash-a", {"slots": 8})
        s1, hit1 = journal.get_summary_view(epoch_id="ep-1", config_hash="hash-a")
        s2, hit2 = journal.get_summary_view(epoch_id="ep-1", config_hash="hash-a")
        s3, hit3 = journal.get_summary_view(epoch_id="ep-1", config_hash="hash-b")
        self.assertFalse(hit1)
        self.assertTrue(hit2)
        self.assertFalse(hit3)
        self.assertEqual(s1["tail_hash"], s2["tail_hash"])
        ack = journal.invalidate_cache("hash-c", "ep-2")
        self.assertEqual(ack.evicted_entries, 2)
        self.assertEqual(journal.cache_size, 0)

    def test_atomic_json_export_fsync_replace_and_no_leftover_tmp(self) -> None:
        journal = AeroIndexJournalService()
        journal.append_record("ep-1", JournalAction.EPOCH_PUBLISH, "hash-a", {"slots": 8})
        with tempfile.TemporaryDirectory() as tmpdir:
            dest = Path(tmpdir) / "exports" / "journal.json"
            receipt = journal.export_json_atomic(dest)
            self.assertFalse(receipt.degraded_fallback)
            self.assertEqual(receipt.status_code, "EXPORT_ATOMIC_OK")
            self.assertTrue(dest.is_file())
            raw_bytes = dest.read_bytes()
            self.assertEqual(hashlib.sha256(raw_bytes).hexdigest(), receipt.sha256_hex)
            parsed = json.loads(raw_bytes.decode("utf-8"))
            self.assertEqual(parsed["entry_count"], 1)
            leftover = [p for p in dest.parent.iterdir() if p.name.endswith(".tmp")]
            self.assertEqual(leftover, [])

    def test_unwritable_export_path_with_blocker_file_falls_back_to_memory(self) -> None:
        journal = AeroIndexJournalService()
        journal.append_record("ep-1", JournalAction.EPOCH_PUBLISH, "hash-a", {"slots": 8})
        with tempfile.TemporaryDirectory() as tmpdir:
            blocker = Path(tmpdir) / "blocker_file"
            blocker.write_text("file-blocker", encoding="utf-8")
            target = blocker / "nested_journal.json"
            receipt = journal.export_json_atomic(target)
            self.assertTrue(receipt.degraded_fallback)
            self.assertEqual(receipt.status_code, "EXPORT_PATH_UNWRITABLE_MEMORY_FALLBACK")
            mem_payload = journal.read_memory_fallback_export(target)
            self.assertIsNotNone(mem_payload)
            assert mem_payload is not None
            self.assertEqual(json.loads(mem_payload)["entry_count"], 1)

    def test_empty_journal_verification_is_valid(self) -> None:
        journal = AeroIndexJournalService()
        ver = journal.verify_chain()
        self.assertTrue(ver.valid)
        self.assertEqual(ver.checked_entries, 0)


if __name__ == "__main__":
    unittest.main()
