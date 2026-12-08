from __future__ import annotations

from decimal import Decimal, getcontext
import math
from typing import Iterable, Sequence

from .contracts import (
    BatchScoringResult,
    CalibratedSlotScore,
    CalibrationObservation,
    CalibrationReport,
    CandidateFeatureRow,
    QueryScoringInput,
)


def shifted_logsumexp(logits: Sequence[float]) -> float:
    """Numerically stable log(sum(exp(x))) via max-shift."""
    if not logits:
        raise ValueError("shifted_logsumexp requires at least one logit")
    for val in logits:
        if not math.isfinite(val):
            raise ValueError(f"non-finite logit {val!r}")
    max_val = max(logits)
    exp_sum = sum(math.exp(val - max_val) for val in logits)
    return max_val + math.log(exp_sum)


def shifted_softmax(logits: Sequence[float]) -> list[float]:
    """Numerically stable softmax via max-shift."""
    if not logits:
        return []
    for val in logits:
        if not math.isfinite(val):
            raise ValueError(f"non-finite logit {val!r}")
    max_val = max(logits)
    exps = [math.exp(val - max_val) for val in logits]
    denom = sum(exps)
    return [val / denom for val in exps]


def decimal_logsumexp_softmax_reference(
    logits: Sequence[float], precision: int = 50
) -> tuple[float, list[float]]:
    """High-precision Decimal reference for shifted LogSumExp and Softmax."""
    if not logits:
        raise ValueError("empty logits")
    ctx = getcontext().copy()
    ctx.prec = precision
    dec_logits = [Decimal(str(v)) for v in logits]
    max_d = max(dec_logits)
    exps = [ctx.exp(d - max_d) for d in dec_logits]
    denom = sum(exps, Decimal(0))
    lse_d = max_d + ctx.ln(denom)
    probs = [float(e / denom) for e in exps]
    return float(lse_d), probs


def compute_ece(
    confidences: Sequence[float], correctness: Sequence[bool], num_bins: int = 10
) -> float:
    if not confidences:
        return 0.0
    total = len(confidences)
    ece = 0.0
    for b in range(num_bins):
        low = b / num_bins
        high = (b + 1) / num_bins
        in_bin = [
            i
            for i, c in enumerate(confidences)
            if (c >= low if b == 0 else c > low) and c <= high
        ]
        if not in_bin:
            continue
        avg_conf = sum(confidences[i] for i in in_bin) / len(in_bin)
        avg_acc = sum(1.0 for i in in_bin if correctness[i]) / len(in_bin)
        ece += (len(in_bin) / total) * abs(avg_acc - avg_conf)
    return ece


class RunFitScorerService:
    """Batch-invariant candidate slot scorer with shifted LogSumExp, temperature calibration, and OOD energy gate."""

    def __init__(
        self,
        temperature: float = 1.35,
        energy_threshold: float = -1.20,
        mach_min_envelope: float = 0.15,
        mach_max_envelope: float = 0.85,
    ) -> None:
        if temperature <= 0.0:
            raise ValueError(f"temperature must be > 0, got {temperature}")
        self._temperature = temperature
        self._energy_threshold = energy_threshold
        self._mach_min_envelope = mach_min_envelope
        self._mach_max_envelope = mach_max_envelope

    @property
    def temperature(self) -> float:
        return self._temperature

    @property
    def energy_threshold(self) -> float:
        return self._energy_threshold

    def compute_raw_logit(self, row: CandidateFeatureRow) -> float:
        if row.raw_logit_override is not None:
            return float(row.raw_logit_override)
        mach_term = 3.2 - 14.0 * abs(row.mach_gap)
        re_term = 1.1 * math.tanh(row.reynolds_ratio - 0.85)
        turb_term = -2.2 * abs(row.turbulence_delta)
        tag_term = 2.4 * max(0.0, min(1.0, row.tag_overlap_ratio))
        slack_term = 0.45 * min(4.0, max(0.0, row.window_slack_hours))
        return round(mach_term + re_term + turb_term + tag_term + slack_term, 8)

    def score_single(self, item: QueryScoringInput) -> BatchScoringResult:
        """Score a single query's non-padded candidates cleanly."""
        valid_rows = [row for row in item.candidates if not row.is_pad]
        if not valid_rows:
            return BatchScoringResult(
                query_id=item.query_id,
                scores=(),
                free_energy=0.0,
                log_partition=0.0,
                max_prob=0.0,
                is_ood=True,
                ood_reason="NO_VALID_CANDIDATES",
                status_code="OOD_REJECTED",
            )

        raw_logits = [self.compute_raw_logit(row) for row in valid_rows]
        scaled_logits = [z / self._temperature for z in raw_logits]
        log_z = shifted_logsumexp(scaled_logits)
        probs = shifted_softmax(scaled_logits)
        free_energy = -self._temperature * log_z
        max_prob = max(probs)

        ood_reasons: list[str] = []
        if (
            not math.isfinite(item.mach_target)
            or item.mach_target < self._mach_min_envelope
            or item.mach_target > self._mach_max_envelope
        ):
            ood_reasons.append(
                f"MACH_OUT_OF_SUBSONIC_ENVELOPE({item.mach_target})"
            )
        if free_energy > self._energy_threshold:
            ood_reasons.append(
                f"HIGH_FREE_ENERGY({free_energy:.4f}>{self._energy_threshold:.4f})"
            )

        is_ood = len(ood_reasons) > 0
        status_code = "OOD_REJECTED" if is_ood else "CALIBRATED_OK"
        row_status = "OOD_REJECTED" if is_ood else "OK"

        scored = tuple(
            CalibratedSlotScore(
                slot_id=row.slot_id,
                raw_logit=raw_z,
                scaled_logit=sc_z,
                probability=prob,
                status_code=row_status,
            )
            for row, raw_z, sc_z, prob in zip(
                valid_rows, raw_logits, scaled_logits, probs
            )
        )
        return BatchScoringResult(
            query_id=item.query_id,
            scores=scored,
            free_energy=free_energy,
            log_partition=log_z,
            max_prob=max_prob,
            is_ood=is_ood,
            ood_reason="; ".join(ood_reasons) if ood_reasons else "IN_DISTRIBUTION",
            status_code=status_code,
        )

    def pad_batch_inputs(
        self, queries: Sequence[QueryScoringInput], pad_width: int = 8
    ) -> list[QueryScoringInput]:
        """Pad variable-length candidate lists to uniform pad_width using explicit pad sentinel rows."""
        max_len = max((len(q.candidates) for q in queries), default=0)
        target_width = max(pad_width, max_len)
        padded: list[QueryScoringInput] = []
        for q in queries:
            pad_needed = max(0, target_width - len(q.candidates))
            pad_rows = tuple(CandidateFeatureRow.pad_row() for _ in range(pad_needed))
            padded.append(
                QueryScoringInput(
                    query_id=q.query_id,
                    mach_target=q.mach_target,
                    candidates=q.candidates + pad_rows,
                )
            )
        return padded

    def score_batch(
        self, queries: Iterable[QueryScoringInput]
    ) -> list[BatchScoringResult]:
        """Batch-invariant scoring: per-query masking prevents pad rows or peer samples from affecting scores."""
        return [self.score_single(q) for q in queries]

    def evaluate_temperature_calibration(
        self, observations: Sequence[CalibrationObservation]
    ) -> CalibrationReport:
        """Compare ECE before (T=1.0) and after (self._temperature) temperature scaling."""
        if not observations:
            return CalibrationReport(
                ece_before=0.0,
                ece_after=0.0,
                temperature=self._temperature,
                num_samples=0,
                improved=False,
            )

        raw_confs: list[float] = []
        cal_confs: list[float] = []
        correct: list[bool] = []

        for obs in observations:
            raw_probs = shifted_softmax(obs.logits)
            cal_probs = shifted_softmax([z / self._temperature for z in obs.logits])
            pred_raw = max(range(len(raw_probs)), key=lambda i: raw_probs[i])
            pred_cal = max(range(len(cal_probs)), key=lambda i: cal_probs[i])
            raw_confs.append(raw_probs[pred_raw])
            cal_confs.append(cal_probs[pred_cal])
            correct.append(pred_cal == obs.true_index)

        ece_before = compute_ece(raw_confs, correct)
        ece_after = compute_ece(cal_confs, correct)
        return CalibrationReport(
            ece_before=ece_before,
            ece_after=ece_after,
            temperature=self._temperature,
            num_samples=len(observations),
            improved=ece_after <= ece_before,
        )
