from __future__ import annotations

from datetime import datetime, timezone
import math
from typing import Any, Iterable

from .contracts import (
    BlowdownDeltaEvent,
    DeltaBatchReport,
    DeltaOperation,
    DeltaRejection,
    DeltaRejectionCode,
    NormalizedSlotRecord,
    TunnelPolicyBounds,
    compute_canonical_digest,
)


def normalize_utc_timestamp(raw_ts: str) -> tuple[int, str]:
    """Normalize ISO-8601 timestamp with Z or explicit offset to UTC epoch seconds and Z string."""
    text = raw_ts.strip()
    if not text:
        raise ValueError("empty timestamp")
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    epoch_s = int(dt.timestamp())
    iso_z = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return epoch_s, iso_z


def classify_mach_band(mach_mid: float) -> str:
    if mach_mid < 0.40:
        return "low-subsonic"
    if mach_mid < 0.65:
        return "mid-subsonic"
    return "high-subsonic"


class DeltaIntakeService:
    """Validates, normalizes, and deduplicates blowdown schedule delta events."""

    def __init__(self, bounds: TunnelPolicyBounds | None = None) -> None:
        self._bounds = bounds or TunnelPolicyBounds()
        self._seen_sequences: dict[int, str] = {}
        self._high_watermark: int = 0

    @property
    def bounds(self) -> TunnelPolicyBounds:
        return self._bounds

    @property
    def high_watermark_seq(self) -> int:
        return self._high_watermark

    def seen_digest(self, sequence_no: int) -> str | None:
        return self._seen_sequences.get(sequence_no)

    def reset_state(self) -> None:
        self._seen_sequences.clear()
        self._high_watermark = 0

    def snapshot_sequences(self) -> dict[int, str]:
        return dict(self._seen_sequences)

    def restore_sequences(self, seq_map: dict[int, str]) -> None:
        self._seen_sequences = {int(k): str(v) for k, v in seq_map.items()}
        self._high_watermark = max(self._seen_sequences.keys(), default=0)

    def _validate_event(
        self, event: BlowdownDeltaEvent
    ) -> tuple[NormalizedSlotRecord | None, DeltaRejection | None]:
        if (
            not event.event_id
            or not event.slot_id
            or not event.tunnel_unit
            or not event.balance_id
            or event.sequence_no < 0
        ):
            return None, DeltaRejection(
                event_id=event.event_id or "unknown",
                sequence_no=event.sequence_no,
                slot_id=event.slot_id or "unknown",
                code=DeltaRejectionCode.MISSING_REQUIRED_FIELD,
                detail="event_id, slot_id, tunnel_unit, balance_id, or non-negative sequence_no missing",
            )

        try:
            op = DeltaOperation(event.op)
        except ValueError:
            return None, DeltaRejection(
                event_id=event.event_id,
                sequence_no=event.sequence_no,
                slot_id=event.slot_id,
                code=DeltaRejectionCode.INVALID_OPERATION,
                detail=f"unsupported operation {event.op!r}",
            )

        if event.test_section not in self._bounds.valid_test_sections:
            return None, DeltaRejection(
                event_id=event.event_id,
                sequence_no=event.sequence_no,
                slot_id=event.slot_id,
                code=DeltaRejectionCode.UNKNOWN_TEST_SECTION,
                detail=f"test_section {event.test_section!r} outside allowed sections",
            )

        if event.sting_mount not in self._bounds.valid_sting_mounts:
            return None, DeltaRejection(
                event_id=event.event_id,
                sequence_no=event.sequence_no,
                slot_id=event.slot_id,
                code=DeltaRejectionCode.UNKNOWN_STING_MOUNT,
                detail=f"sting_mount {event.sting_mount!r} outside allowed mounts",
            )

        if (
            not math.isfinite(event.mach_min)
            or not math.isfinite(event.mach_max)
            or event.mach_min > event.mach_max
            or event.mach_min < self._bounds.mach_min_limit
            or event.mach_max > self._bounds.mach_max_limit
        ):
            return None, DeltaRejection(
                event_id=event.event_id,
                sequence_no=event.sequence_no,
                slot_id=event.slot_id,
                code=DeltaRejectionCode.INVALID_MACH_RANGE,
                detail=(
                    f"Mach [{event.mach_min}, {event.mach_max}] outside subsonic envelope "
                    f"[{self._bounds.mach_min_limit}, {self._bounds.mach_max_limit}]"
                ),
            )

        if (
            not math.isfinite(event.reynolds_m)
            or event.reynolds_m < self._bounds.reynolds_min_limit
            or event.reynolds_m > self._bounds.reynolds_max_limit
        ):
            return None, DeltaRejection(
                event_id=event.event_id,
                sequence_no=event.sequence_no,
                slot_id=event.slot_id,
                code=DeltaRejectionCode.INVALID_REYNOLDS,
                detail=f"reynolds_m={event.reynolds_m} outside [{self._bounds.reynolds_min_limit}, {self._bounds.reynolds_max_limit}]",
            )

        if (
            not math.isfinite(event.dynamic_pressure_kpa)
            or event.dynamic_pressure_kpa < self._bounds.dynamic_pressure_min
            or event.dynamic_pressure_kpa > self._bounds.dynamic_pressure_max
        ):
            return None, DeltaRejection(
                event_id=event.event_id,
                sequence_no=event.sequence_no,
                slot_id=event.slot_id,
                code=DeltaRejectionCode.INVALID_DYNAMIC_PRESSURE,
                detail=f"dynamic_pressure_kpa={event.dynamic_pressure_kpa} out of bounds",
            )

        if (
            not math.isfinite(event.turbulence_pct)
            or event.turbulence_pct < self._bounds.turbulence_min
            or event.turbulence_pct > self._bounds.turbulence_max
        ):
            return None, DeltaRejection(
                event_id=event.event_id,
                sequence_no=event.sequence_no,
                slot_id=event.slot_id,
                code=DeltaRejectionCode.INVALID_TURBULENCE,
                detail=f"turbulence_pct={event.turbulence_pct} out of bounds",
            )

        try:
            start_s, start_iso = normalize_utc_timestamp(event.start_utc)
            end_s, end_iso = normalize_utc_timestamp(event.end_utc)
            source_s, _ = normalize_utc_timestamp(event.source_ts_utc or event.start_utc)
        except ValueError as exc:
            return None, DeltaRejection(
                event_id=event.event_id,
                sequence_no=event.sequence_no,
                slot_id=event.slot_id,
                code=DeltaRejectionCode.INVALID_TIME_WINDOW,
                detail=f"malformed UTC timestamp: {exc}",
            )

        if start_s >= end_s:
            return None, DeltaRejection(
                event_id=event.event_id,
                sequence_no=event.sequence_no,
                slot_id=event.slot_id,
                code=DeltaRejectionCode.INVALID_TIME_WINDOW,
                detail=f"half-open window requires start < end ({start_iso} >= {end_iso})",
            )

        mach_mid = round((event.mach_min + event.mach_max) / 2.0, 6)
        mach_band = classify_mach_band(mach_mid)
        clean_tags = tuple(sorted(set(t.strip().lower() for t in event.acoustic_tags if t.strip())))
        canonical_payload = {
            "slot_id": event.slot_id,
            "op": op.value,
            "tunnel_unit": event.tunnel_unit,
            "test_section": event.test_section,
            "sting_mount": event.sting_mount,
            "balance_id": event.balance_id,
            "mach_min": round(event.mach_min, 6),
            "mach_max": round(event.mach_max, 6),
            "reynolds_m": round(event.reynolds_m, 6),
            "dynamic_pressure_kpa": round(event.dynamic_pressure_kpa, 6),
            "turbulence_pct": round(event.turbulence_pct, 6),
            "acoustic_tags": list(clean_tags),
            "start_epoch_s": start_s,
            "end_epoch_s": end_s,
            "exposure_pos": event.exposure_pos,
        }
        digest = compute_canonical_digest(canonical_payload)

        record = NormalizedSlotRecord(
            slot_id=event.slot_id,
            sequence_no=event.sequence_no,
            op=op,
            tunnel_unit=event.tunnel_unit,
            test_section=event.test_section,
            sting_mount=event.sting_mount,
            balance_id=event.balance_id,
            mach_min=round(event.mach_min, 6),
            mach_max=round(event.mach_max, 6),
            mach_mid=mach_mid,
            mach_band=mach_band,
            reynolds_m=round(event.reynolds_m, 6),
            dynamic_pressure_kpa=round(event.dynamic_pressure_kpa, 6),
            turbulence_pct=round(event.turbulence_pct, 6),
            acoustic_tags=clean_tags,
            start_epoch_s=start_s,
            end_epoch_s=end_s,
            start_utc=start_iso,
            end_utc=end_iso,
            source_epoch_s=source_s,
            exposure_pos=event.exposure_pos,
            payload_digest=digest,
        )
        return record, None

    def ingest_raw_dicts(self, raw_events: Iterable[dict[str, Any]]) -> DeltaBatchReport:
        events: list[BlowdownDeltaEvent] = []
        pre_rejected: list[DeltaRejection] = []
        for idx, raw in enumerate(raw_events):
            try:
                events.append(BlowdownDeltaEvent.from_dict(raw))
            except (TypeError, ValueError) as exc:
                pre_rejected.append(
                    DeltaRejection(
                        event_id=str(raw.get("event_id", f"raw-{idx}")),
                        sequence_no=-1,
                        slot_id=str(raw.get("slot_id", "unknown")),
                        code=DeltaRejectionCode.MISSING_REQUIRED_FIELD,
                        detail=f"unparseable delta payload: {exc}",
                    )
                )
        report = self.ingest_batch(events)
        if not pre_rejected:
            return report
        combined_rejected = tuple(pre_rejected) + report.rejected
        return DeltaBatchReport(
            accepted=report.accepted,
            dedup_replayed=report.dedup_replayed,
            rejected=combined_rejected,
            conflicts=report.conflicts,
            high_watermark_seq=report.high_watermark_seq,
            batch_digest=report.batch_digest,
        )

    def ingest_batch(self, events: Iterable[BlowdownDeltaEvent]) -> DeltaBatchReport:
        ordered = sorted(events, key=lambda e: (e.sequence_no, e.event_id))
        accepted: list[NormalizedSlotRecord] = []
        replayed: list[str] = []
        rejected: list[DeltaRejection] = []
        conflicts: list[DeltaRejection] = []

        for event in ordered:
            record, rejection = self._validate_event(event)
            if rejection is not None:
                rejected.append(rejection)
                continue
            assert record is not None

            prior_digest = self._seen_sequences.get(record.sequence_no)
            if prior_digest is not None:
                if prior_digest == record.payload_digest:
                    replayed.append(event.event_id)
                else:
                    conflicts.append(
                        DeltaRejection(
                            event_id=event.event_id,
                            sequence_no=record.sequence_no,
                            slot_id=record.slot_id,
                            code=DeltaRejectionCode.DUPLICATE_SEQUENCE_CONFLICT,
                            detail=(
                                f"sequence_no={record.sequence_no} already committed with digest "
                                f"{prior_digest[:12]}, rejecting conflicting digest {record.payload_digest[:12]}"
                            ),
                        )
                    )
                continue

            self._seen_sequences[record.sequence_no] = record.payload_digest
            if record.sequence_no > self._high_watermark:
                self._high_watermark = record.sequence_no
            accepted.append(record)

        batch_digest = compute_canonical_digest(
            {
                "accepted_digests": [r.payload_digest for r in accepted],
                "replayed": replayed,
                "high_watermark": self._high_watermark,
            }
        )
        return DeltaBatchReport(
            accepted=tuple(accepted),
            dedup_replayed=tuple(replayed),
            rejected=tuple(rejected),
            conflicts=tuple(conflicts),
            high_watermark_seq=self._high_watermark,
            batch_digest=batch_digest,
        )
