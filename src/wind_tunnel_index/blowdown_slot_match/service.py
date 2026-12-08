from __future__ import annotations

from datetime import datetime, timezone
import json
import math
from typing import Iterable

from wind_tunnel_index.balance_abort_tombstone.contracts import TombstoneEntry
from wind_tunnel_index.mach_band_inv_idx.contracts import InvQuerySpec, SegmentPosting
from wind_tunnel_index.mach_band_inv_idx.service import MachBandIndexService
from wind_tunnel_index.run_fit_scorer.contracts import (
    CandidateFeatureRow,
    QueryScoringInput,
)
from wind_tunnel_index.run_fit_scorer.service import RunFitScorerService

from .contracts import (
    MatchCacheAck,
    MatchResponse,
    RetrievalQuery,
    RetrieverSignal,
    RrfFusionPolicy,
)


def _parse_optional_utc(raw_ts: str) -> int | None:
    text = raw_ts.strip()
    if not text:
        return None
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return int(dt.timestamp())


class BlowdownSlotMatchService:
    """Multi-signal retrieval fusing inverted Mach match + sparse acoustic/turbulence tag match via RRF + IPS."""

    def __init__(
        self,
        index_service: MachBandIndexService,
        scorer_service: RunFitScorerService,
        policy: RrfFusionPolicy | None = None,
    ) -> None:
        self._index_service = index_service
        self._scorer_service = scorer_service
        self._policy = policy or RrfFusionPolicy()
        self._cache: dict[str, MatchResponse] = {}
        self._active_config_hash: str = "bootstrap"
        self._active_epoch_id: str = "bootstrap"

    @property
    def policy(self) -> RrfFusionPolicy:
        return self._policy

    @property
    def cache_size(self) -> int:
        return len(self._cache)

    def invalidate_cache(self, new_config_hash: str, epoch_id: str) -> MatchCacheAck:
        prev = self._active_config_hash
        evicted = len(self._cache)
        self._cache.clear()
        self._active_config_hash = new_config_hash
        self._active_epoch_id = epoch_id
        return MatchCacheAck(
            module_name="blowdown_slot_match",
            previous_config_hash=prev,
            new_config_hash=new_config_hash,
            evicted_entries=evicted,
            epoch_id=epoch_id,
        )

    def _ips_weight(self, exposure_pos: int) -> float:
        propensity = max(
            self._policy.ips_min_propensity,
            self._policy.ips_decay ** max(0, exposure_pos - 1),
        )
        return round(1.0 / propensity, 6)

    def _sparse_acoustic_match(
        self,
        query_tags: tuple[str, ...],
        postings: Iterable[SegmentPosting],
        active_tombstones: dict[str, TombstoneEntry] | None,
        window_start_s: int | None,
        window_end_s: int | None,
        reynolds_min: float,
    ) -> list[tuple[str, float, float]]:
        """Sparse acoustic/turbulence tag cosine similarity weighted by IPS position debiasing."""
        posting_list = list(postings)
        total_docs = max(1, len(posting_list))
        df_counts: dict[str, int] = {}
        for p in posting_list:
            for t in set(p.acoustic_tags):
                df_counts[t] = df_counts.get(t, 0) + 1

        q_set = set(query_tags)
        scored: list[tuple[str, float, float]] = []
        for p in posting_list:
            if active_tombstones:
                t_entry = active_tombstones.get(p.slot_id)
                if t_entry and t_entry.active:
                    continue
            if p.reynolds_m < reynolds_min:
                continue
            if (
                window_start_s is not None
                and window_end_s is not None
                and not (p.start_epoch_s < window_end_s and window_start_s < p.end_epoch_s)
            ):
                continue

            doc_tags = set(p.acoustic_tags)
            if not q_set:
                base_sim = max(0.05, 1.0 / (1.0 + p.turbulence_pct * 5.0))
            else:
                inter = q_set & doc_tags
                if not inter:
                    continue
                dot = sum(
                    1.0 + math.log(1.0 + total_docs / max(1, df_counts.get(tag, 1)))
                    for tag in inter
                )
                norm = math.sqrt(max(1, len(q_set)) * max(1, len(doc_tags)))
                turb_bonus = 1.0 / (1.0 + p.turbulence_pct * 2.0)
                base_sim = (dot / norm) * (0.75 + 0.25 * turb_bonus)

            ips_w = self._ips_weight(p.exposure_pos)
            scored.append((p.slot_id, round(base_sim * ips_w, 6), ips_w))

        scored.sort(key=lambda item: (-item[1], item[0]))
        return scored

    def search(
        self,
        query: RetrievalQuery,
        active_tombstones: dict[str, TombstoneEntry] | None = None,
        epoch_id: str | None = None,
        config_hash: str | None = None,
    ) -> MatchResponse:
        seg = self._index_service.active_segment
        eff_epoch = epoch_id or seg.epoch_id
        eff_hash = config_hash or seg.config_hash
        cache_key = json.dumps(
            {
                "code_version": self._policy.code_version,
                "epoch_id": eff_epoch,
                "config_hash": eff_hash,
                "segment_digest": seg.segment_digest,
                "query": query.cache_fingerprint_dict(),
                "tombstone_ids": sorted(
                    k for k, v in (active_tombstones or {}).items() if v.active
                ),
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )
        if (
            query.mach_score_scale == 1.0
            and query.acoustic_score_scale == 1.0
            and cache_key in self._cache
        ):
            cached = self._cache[cache_key]
            return MatchResponse(
                query_id=cached.query_id,
                epoch_id=cached.epoch_id,
                config_hash=cached.config_hash,
                results=cached.results,
                rejected_ood=cached.rejected_ood,
                ood_reason=cached.ood_reason,
                cache_hit=True,
                status_code=cached.status_code,
            )

        win_start = _parse_optional_utc(query.window_start_utc)
        win_end = _parse_optional_utc(query.window_end_utc)
        if win_start is not None and win_end is not None and win_start >= win_end:
            raise ValueError(
                f"query window requires start < end ({query.window_start_utc} >= {query.window_end_utc})"
            )

        inv_spec = InvQuerySpec(
            mach_target=query.mach_target,
            reynolds_min=query.reynolds_min,
            test_section=query.test_section,
            sting_mount=query.sting_mount,
            required_tags=query.acoustic_tags,
            window_start_s=win_start,
            window_end_s=win_end,
        )
        mach_hits, _ = self._index_service.query_inverted(
            inv_spec, active_tombstones=active_tombstones, config_hash=eff_hash
        )
        mach_scaled = sorted(
            [
                (h.slot_id, round(h.mach_bm25_score * query.mach_score_scale, 6))
                for h in mach_hits
            ],
            key=lambda item: (-item[1], item[0]),
        )
        mach_ranks = {slot_id: rank for rank, (slot_id, _) in enumerate(mach_scaled, start=1)}
        mach_scores = dict(mach_scaled)

        acoustic_raw = self._sparse_acoustic_match(
            query_tags=query.acoustic_tags,
            postings=seg.postings_by_slot.values(),
            active_tombstones=active_tombstones,
            window_start_s=win_start,
            window_end_s=win_end,
            reynolds_min=query.reynolds_min,
        )
        acoustic_scaled = sorted(
            [
                (slot_id, round(sc * query.acoustic_score_scale, 6), ips_w)
                for slot_id, sc, ips_w in acoustic_raw
            ],
            key=lambda item: (-item[1], item[0]),
        )
        acoustic_ranks = {
            slot_id: rank for rank, (slot_id, _, _) in enumerate(acoustic_scaled, start=1)
        }
        acoustic_scores = {slot_id: sc for slot_id, sc, _ in acoustic_scaled}
        ips_map = {slot_id: ips_w for slot_id, _, ips_w in acoustic_scaled}

        all_candidate_ids = sorted(set(mach_ranks) | set(acoustic_ranks))
        if not all_candidate_ids:
            empty_resp = MatchResponse(
                query_id=query.query_id,
                epoch_id=eff_epoch,
                config_hash=eff_hash,
                results=(),
                rejected_ood=True,
                ood_reason="NO_MATCHING_SUBSONIC_SLOTS",
                cache_hit=False,
                status_code="EMPTY_CANDIDATE_POOL",
            )
            return empty_resp

        rrf_scores: dict[str, float] = {}
        for slot_id in all_candidate_ids:
            score = 0.0
            if slot_id in mach_ranks:
                score += self._policy.mach_weight / (self._policy.rrf_k + mach_ranks[slot_id])
            if slot_id in acoustic_ranks:
                score += self._policy.acoustic_weight / (
                    self._policy.rrf_k + acoustic_ranks[slot_id]
                )
            rrf_scores[slot_id] = score

        ranked_ids = sorted(all_candidate_ids, key=lambda sid: (-rrf_scores[sid], sid))

        feature_rows: list[CandidateFeatureRow] = []
        for slot_id in ranked_ids:
            posting = seg.postings_by_slot[slot_id]
            q_tags = set(query.acoustic_tags)
            tag_ratio = (
                len(q_tags & set(posting.acoustic_tags)) / max(1, len(q_tags))
                if q_tags
                else 0.5
            )
            re_ratio = posting.reynolds_m / max(0.5, query.reynolds_min or posting.reynolds_m)
            slack_hours = (posting.end_epoch_s - posting.start_epoch_s) / 3600.0
            feature_rows.append(
                CandidateFeatureRow(
                    slot_id=slot_id,
                    mach_gap=abs(query.mach_target - posting.mach_mid),
                    reynolds_ratio=re_ratio,
                    turbulence_delta=posting.turbulence_pct,
                    tag_overlap_ratio=tag_ratio,
                    window_slack_hours=slack_hours,
                )
            )

        scoring_out = self._scorer_service.score_single(
            QueryScoringInput(
                query_id=query.query_id,
                mach_target=query.mach_target,
                candidates=tuple(feature_rows),
            )
        )
        prob_by_slot = {s.slot_id: s.probability for s in scoring_out.scores}

        signals: list[RetrieverSignal] = []
        for slot_id in ranked_ids[: query.top_k]:
            posting = seg.postings_by_slot[slot_id]
            signals.append(
                RetrieverSignal(
                    slot_id=slot_id,
                    mach_raw_score=mach_scores.get(slot_id, 0.0),
                    acoustic_raw_score=acoustic_scores.get(slot_id, 0.0),
                    mach_rank=mach_ranks.get(slot_id),
                    acoustic_rank=acoustic_ranks.get(slot_id),
                    ips_weight=ips_map.get(slot_id, self._ips_weight(posting.exposure_pos)),
                    rrf_score=rrf_scores[slot_id],
                    calibrated_prob=prob_by_slot.get(slot_id, 0.0),
                    free_energy=scoring_out.free_energy,
                    is_ood=scoring_out.is_ood,
                )
            )

        resp = MatchResponse(
            query_id=query.query_id,
            epoch_id=eff_epoch,
            config_hash=eff_hash,
            results=() if scoring_out.is_ood else tuple(signals),
            rejected_ood=scoring_out.is_ood,
            ood_reason=scoring_out.ood_reason,
            cache_hit=False,
            status_code=scoring_out.status_code,
        )
        if query.mach_score_scale == 1.0 and query.acoustic_score_scale == 1.0:
            self._cache[cache_key] = resp
        return resp
