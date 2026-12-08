from __future__ import annotations

import json
import math
from typing import Iterable

from wind_tunnel_index.balance_abort_tombstone.contracts import TombstoneEntry
from wind_tunnel_index.tunnel_delta_intake.contracts import (
    DeltaOperation,
    NormalizedSlotRecord,
)

from .contracts import (
    CacheInvalidationAck,
    InvQuerySpec,
    InvertedSegment,
    MachMatchHit,
    SegmentMergeSummary,
    SegmentPosting,
    compute_segment_digest,
)


def quantize_mach_buckets(
    mach_min: float, mach_max: float, step: float = 0.05
) -> tuple[str, ...]:
    if step <= 0.0:
        raise ValueError(f"step must be positive, got {step}")
    low_idx = int(math.floor((mach_min + 1e-9) / step))
    high_idx = int(math.floor((mach_max + 1e-9) / step))
    return tuple(f"M{idx:02d}" for idx in range(low_idx, high_idx + 1))


def _band_for_mach(mach_value: float) -> str:
    if mach_value < 0.40:
        return "low-subsonic"
    if mach_value < 0.65:
        return "mid-subsonic"
    return "high-subsonic"


class MachBandIndexService:
    """Inverted segment index by Mach band, test section, and sting mount with atomic merge & config_hash cache."""

    def __init__(
        self,
        code_version: str = "wind-tunnel-index/1.0.0",
        mach_bucket_step: float = 0.05,
    ) -> None:
        self._code_version = code_version
        self._bucket_step = mach_bucket_step
        self._active_segment: InvertedSegment = self._compile_segment(
            segment_id="seg-bootstrap-000",
            epoch_id="bootstrap",
            config_hash="bootstrap",
            postings={},
        )
        self._segment_snapshots: dict[str, InvertedSegment] = {
            "bootstrap": self._active_segment
        }
        self._query_cache: dict[str, tuple[MachMatchHit, ...]] = {}
        self._last_cache_hits: int = 0
        self._last_cache_misses: int = 0

    @property
    def active_segment(self) -> InvertedSegment:
        return self._active_segment

    @property
    def cache_stats(self) -> dict[str, int]:
        return {
            "entries": len(self._query_cache),
            "hits": self._last_cache_hits,
            "misses": self._last_cache_misses,
        }

    def _compile_segment(
        self,
        segment_id: str,
        epoch_id: str,
        config_hash: str,
        postings: dict[str, SegmentPosting],
    ) -> InvertedSegment:
        bucket_map: dict[str, list[str]] = {}
        band_map: dict[str, list[str]] = {}
        section_map: dict[str, list[str]] = {}
        mount_map: dict[str, list[str]] = {}
        tag_map: dict[str, list[str]] = {}

        for slot_id in sorted(postings):
            p = postings[slot_id]
            for bkey in quantize_mach_buckets(p.mach_min, p.mach_max, self._bucket_step):
                bucket_map.setdefault(bkey, []).append(slot_id)
            band_map.setdefault(p.mach_band, []).append(slot_id)
            section_map.setdefault(p.test_section, []).append(slot_id)
            mount_map.setdefault(p.sting_mount, []).append(slot_id)
            for tag in p.acoustic_tags:
                tag_map.setdefault(tag, []).append(slot_id)

        digest = compute_segment_digest(postings)
        return InvertedSegment(
            segment_id=segment_id,
            epoch_id=epoch_id,
            config_hash=config_hash,
            postings_by_slot=dict(postings),
            mach_bucket_postings={k: tuple(v) for k, v in sorted(bucket_map.items())},
            band_postings={k: tuple(v) for k, v in sorted(band_map.items())},
            section_postings={k: tuple(v) for k, v in sorted(section_map.items())},
            mount_postings={k: tuple(v) for k, v in sorted(mount_map.items())},
            tag_postings={k: tuple(v) for k, v in sorted(tag_map.items())},
            segment_digest=digest,
        )

    def build_merged_segment(
        self,
        delta_records: Iterable[NormalizedSlotRecord],
        epoch_id: str,
        config_hash: str,
        active_tombstones: dict[str, TombstoneEntry] | None = None,
        segment_id: str | None = None,
        commit_immediately: bool = True,
    ) -> tuple[InvertedSegment, SegmentMergeSummary]:
        """Atomically build a new immutable inverted segment from base + deltas - tombstones."""
        merged: dict[str, SegmentPosting] = dict(self._active_segment.postings_by_slot)
        upserted = 0
        purged = 0

        for record in delta_records:
            if record.op == DeltaOperation.REVOKE_SLOT:
                if record.slot_id in merged:
                    del merged[record.slot_id]
                    purged += 1
            else:
                merged[record.slot_id] = SegmentPosting.from_slot_record(record)
                upserted += 1

        if active_tombstones:
            for slot_id, entry in active_tombstones.items():
                if entry.active and slot_id in merged:
                    del merged[slot_id]
                    purged += 1

        seg_id = segment_id or f"seg-{epoch_id}-{len(merged):03d}"
        compiled = self._compile_segment(
            segment_id=seg_id,
            epoch_id=epoch_id,
            config_hash=config_hash,
            postings=merged,
        )
        self._segment_snapshots[epoch_id] = compiled
        if commit_immediately:
            self._active_segment = compiled

        summary = SegmentMergeSummary(
            segment_id=compiled.segment_id,
            epoch_id=epoch_id,
            config_hash=config_hash,
            total_postings=len(compiled.postings_by_slot),
            upserted_count=upserted,
            purged_count=purged,
            segment_digest=compiled.segment_digest,
        )
        return compiled, summary

    def activate_segment(self, segment: InvertedSegment) -> None:
        self._active_segment = segment
        self._segment_snapshots[segment.epoch_id] = segment

    def has_epoch_snapshot(self, epoch_id: str) -> bool:
        return epoch_id in self._segment_snapshots

    def restore_epoch_segment(self, epoch_id: str, config_hash: str) -> InvertedSegment:
        if epoch_id not in self._segment_snapshots:
            raise KeyError(f"missing segment snapshot for epoch {epoch_id!r}")
        snap = self._segment_snapshots[epoch_id]
        restored = InvertedSegment(
            segment_id=snap.segment_id,
            epoch_id=epoch_id,
            config_hash=config_hash,
            postings_by_slot=snap.postings_by_slot,
            mach_bucket_postings=snap.mach_bucket_postings,
            band_postings=snap.band_postings,
            section_postings=snap.section_postings,
            mount_postings=snap.mount_postings,
            tag_postings=snap.tag_postings,
            segment_digest=snap.segment_digest,
        )
        self._active_segment = restored
        return restored

    def _build_cache_key(self, query: InvQuerySpec, config_hash: str) -> str:
        payload = {
            "code_version": self._code_version,
            "epoch_id": self._active_segment.epoch_id,
            "config_hash": config_hash,
            "segment_digest": self._active_segment.segment_digest,
            "query": query.cache_key_payload(),
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)

    def invalidate_cache(
        self, new_config_hash: str, epoch_id: str
    ) -> CacheInvalidationAck:
        prev_hash = self._active_segment.config_hash
        evicted = len(self._query_cache)
        self._query_cache.clear()
        if epoch_id in self._segment_snapshots:
            if (
                self._active_segment.epoch_id != epoch_id
                or self._active_segment.config_hash != new_config_hash
            ):
                self.restore_epoch_segment(epoch_id, new_config_hash)
        return CacheInvalidationAck(
            module_name="mach_band_inv_idx",
            previous_config_hash=prev_hash,
            new_config_hash=new_config_hash,
            evicted_entries=evicted,
            epoch_id=epoch_id,
        )

    def query_inverted(
        self,
        query: InvQuerySpec,
        active_tombstones: dict[str, TombstoneEntry] | None = None,
        config_hash: str | None = None,
    ) -> tuple[list[MachMatchHit], bool]:
        """Query inverted Mach/section/mount segment; returns (hits, cache_hit)."""
        eff_hash = config_hash or self._active_segment.config_hash
        cache_key = self._build_cache_key(query, eff_hash)
        if not active_tombstones and cache_key in self._query_cache:
            self._last_cache_hits += 1
            return list(self._query_cache[cache_key]), True

        self._last_cache_misses += 1
        seg = self._active_segment
        total_docs = max(1, len(seg.postings_by_slot))

        target_buckets = quantize_mach_buckets(
            max(0.0, query.mach_target - 0.05),
            query.mach_target + 0.05,
            self._bucket_step,
        )
        candidate_ids: set[str] = set()
        for bkey in target_buckets:
            candidate_ids.update(seg.mach_bucket_postings.get(bkey, ()))

        band_name = _band_for_mach(query.mach_target)
        candidate_ids.update(seg.band_postings.get(band_name, ()))
        if query.test_section:
            candidate_ids.update(seg.section_postings.get(query.test_section, ()))
        if query.sting_mount:
            candidate_ids.update(seg.mount_postings.get(query.sting_mount, ()))

        hits: list[MachMatchHit] = []
        for slot_id in sorted(candidate_ids):
            if active_tombstones:
                t_entry = active_tombstones.get(slot_id)
                if t_entry and t_entry.active:
                    continue
            posting = seg.postings_by_slot.get(slot_id)
            if posting is None:
                continue

            if posting.reynolds_m < query.reynolds_min:
                continue
            if (
                query.window_start_s is not None
                and query.window_end_s is not None
                and not (
                    posting.start_epoch_s < query.window_end_s
                    and query.window_start_s < posting.end_epoch_s
                )
            ):
                continue

            matched_terms: list[str] = []
            score = 0.0

            if posting.mach_min <= query.mach_target <= posting.mach_max:
                span = max(0.05, posting.mach_max - posting.mach_min)
                closeness = 1.0 - min(1.0, abs(query.mach_target - posting.mach_mid) / span)
                idf_band = math.log(1.0 + total_docs / max(1, len(seg.band_postings.get(posting.mach_band, ()))))
                score += (3.0 + 2.5 * closeness) * (1.0 + 0.35 * idf_band)
                overlap_ratio = 1.0
                matched_terms.append(f"mach:{posting.mach_band}")
            else:
                dist = min(
                    abs(query.mach_target - posting.mach_min),
                    abs(query.mach_target - posting.mach_max),
                )
                if dist > 0.15:
                    continue
                overlap_ratio = max(0.0, 1.0 - dist / 0.15)
                score += 1.2 * overlap_ratio

            if query.test_section:
                if posting.test_section == query.test_section:
                    df = max(1, len(seg.section_postings.get(query.test_section, ())))
                    score += 2.2 * (1.0 + math.log(1.0 + total_docs / df))
                    matched_terms.append(f"section:{posting.test_section}")
                else:
                    score *= 0.65

            if query.sting_mount:
                if posting.sting_mount == query.sting_mount:
                    df = max(1, len(seg.mount_postings.get(query.sting_mount, ())))
                    score += 1.8 * (1.0 + math.log(1.0 + total_docs / df))
                    matched_terms.append(f"mount:{posting.sting_mount}")
                else:
                    score *= 0.75

            if query.required_tags:
                req_set = set(query.required_tags)
                tag_hits = req_set & set(posting.acoustic_tags)
                if tag_hits:
                    score += 0.9 * len(tag_hits)
                    for t in sorted(tag_hits):
                        matched_terms.append(f"tag:{t}")

            hits.append(
                MachMatchHit(
                    slot_id=slot_id,
                    mach_bm25_score=round(score, 6),
                    mach_overlap_ratio=round(overlap_ratio, 6),
                    matched_terms=tuple(matched_terms),
                    segment_id=seg.segment_id,
                )
            )

        hits.sort(key=lambda h: (-h.mach_bm25_score, h.slot_id))
        if not active_tombstones:
            self._query_cache[cache_key] = tuple(hits)
        return hits, False
