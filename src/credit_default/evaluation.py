"""Pure-Python binary metrics and Spark probability extraction."""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal
from typing import Mapping, Sequence

from pyspark.ml.functions import vector_to_array
from pyspark.ml.linalg import VectorUDT
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from credit_default.schemas import LABEL_COLUMN

PROBABILITY_COLUMN = "probability"


@dataclass(frozen=True)
class BinaryMetrics:
    threshold: float
    auc: float
    ks: float
    accuracy: float
    precision: float
    recall: float
    f1: float
    tp: int
    fp: int
    tn: int
    fn: int

    def to_dict(self) -> dict[str, float | int]:
        return {
            "threshold": self.threshold,
            "auc": self.auc,
            "ks": self.ks,
            "accuracy": self.accuracy,
            "precision": self.precision,
            "recall": self.recall,
            "f1": self.f1,
            "tp": self.tp,
            "fp": self.fp,
            "tn": self.tn,
            "fn": self.fn,
        }


def _safe_ratio(numerator: float, denominator: float) -> float:
    if denominator == 0:
        return 0.0
    return float(numerator) / float(denominator)


def _validate_labels_and_scores(
    labels: Sequence[int], scores: Sequence[float]
) -> tuple[list[int], list[float]]:
    if len(labels) == 0:
        raise ValueError("labels must not be empty")
    if len(labels) != len(scores):
        raise ValueError("labels and scores must have the same length")

    validated_labels: list[int] = []
    for label in labels:
        if label is None or label not in (0, 1):
            raise ValueError("labels must contain only 0 or 1")
        validated_labels.append(int(label))

    validated_scores: list[float] = []
    for score in scores:
        try:
            value = float(score)
        except (TypeError, ValueError) as exc:
            raise ValueError("scores must be finite numbers") from exc
        if not math.isfinite(value):
            raise ValueError("scores must be finite numbers")
        validated_scores.append(value)

    return validated_labels, validated_scores


def _require_two_classes(labels: Sequence[int]) -> tuple[int, int]:
    positive_count = sum(1 for label in labels if label == 1)
    negative_count = len(labels) - positive_count
    if positive_count == 0 or negative_count == 0:
        raise ValueError("AUC and KS require both classes")
    return positive_count, negative_count


def _auc_from_validated(labels: list[int], scores: list[float]) -> float:
    positive_count, negative_count = _require_two_classes(labels)
    order = sorted(range(len(scores)), key=lambda index: scores[index])
    rank_sum_positive = 0.0

    index = 0
    while index < len(order):
        end = index + 1
        score = scores[order[index]]
        while end < len(order) and scores[order[end]] == score:
            end += 1
        average_rank = ((index + 1) + end) / 2.0
        positive_in_group = sum(
            1 for position in range(index, end) if labels[order[position]] == 1
        )
        rank_sum_positive += positive_in_group * average_rank
        index = end

    u_statistic = rank_sum_positive - positive_count * (positive_count + 1) / 2.0
    return u_statistic / (positive_count * negative_count)


def _ks_from_validated(labels: list[int], scores: list[float]) -> float:
    positive_count, negative_count = _require_two_classes(labels)
    order = sorted(range(len(scores)), key=lambda index: scores[index], reverse=True)

    cumulative_positive = 0
    cumulative_negative = 0
    maximum_difference = 0.0
    index = 0
    while index < len(order):
        end = index + 1
        score = scores[order[index]]
        while end < len(order) and scores[order[end]] == score:
            end += 1
        for position in range(index, end):
            if labels[order[position]] == 1:
                cumulative_positive += 1
            else:
                cumulative_negative += 1
        tpr = cumulative_positive / positive_count
        fpr = cumulative_negative / negative_count
        maximum_difference = max(maximum_difference, tpr - fpr)
        index = end

    return maximum_difference


def _metrics_at_threshold(
    labels: list[int],
    scores: list[float],
    *,
    threshold: float,
    auc: float,
    ks: float,
) -> BinaryMetrics:
    tp = fp = tn = fn = 0
    for label, score in zip(labels, scores):
        predicted_positive = score >= threshold
        if label == 1 and predicted_positive:
            tp += 1
        elif label == 0 and predicted_positive:
            fp += 1
        elif label == 0:
            tn += 1
        else:
            fn += 1

    total = tp + fp + tn + fn
    accuracy = _safe_ratio(tp + tn, total)
    precision = _safe_ratio(tp, tp + fp)
    recall = _safe_ratio(tp, tp + fn)
    f1 = _safe_ratio(2 * tp, 2 * tp + fp + fn)
    return BinaryMetrics(
        threshold=threshold,
        auc=auc,
        ks=ks,
        accuracy=accuracy,
        precision=precision,
        recall=recall,
        f1=f1,
        tp=tp,
        fp=fp,
        tn=tn,
        fn=fn,
    )


def compute_auc(labels: Sequence[int], scores: Sequence[float]) -> float:
    """Compute ROC AUC with average ranks for tied scores."""
    validated_labels, validated_scores = _validate_labels_and_scores(labels, scores)
    return _auc_from_validated(validated_labels, validated_scores)


def compute_ks(labels: Sequence[int], scores: Sequence[float]) -> float:
    """Compute the maximum KS separation on score-descending groups."""
    validated_labels, validated_scores = _validate_labels_and_scores(labels, scores)
    return _ks_from_validated(validated_labels, validated_scores)


def compute_binary_metrics(
    labels: Sequence[int], scores: Sequence[float], threshold: float
) -> BinaryMetrics:
    """Compute AUC, KS, classification metrics, and confusion counts."""
    try:
        threshold_value = float(threshold)
    except (TypeError, ValueError) as exc:
        raise ValueError("threshold must be finite") from exc
    if not math.isfinite(threshold_value):
        raise ValueError("threshold must be finite")

    validated_labels, validated_scores = _validate_labels_and_scores(labels, scores)
    auc = _auc_from_validated(validated_labels, validated_scores)
    ks = _ks_from_validated(validated_labels, validated_scores)
    return _metrics_at_threshold(
        validated_labels,
        validated_scores,
        threshold=threshold_value,
        auc=auc,
        ks=ks,
    )


def _threshold_grid(step: float) -> list[float]:
    try:
        step_value = float(step)
    except (TypeError, ValueError) as exc:
        raise ValueError("step must be finite and in (0, 1]") from exc
    if not math.isfinite(step_value) or not 0 < step_value <= 1.0:
        raise ValueError("step must be finite and in (0, 1]")

    decimal_step = Decimal(str(step_value))
    decimal_one = Decimal("1")
    thresholds: list[float] = []
    index = 0
    while True:
        candidate = decimal_step * index
        if candidate > decimal_one:
            break
        value = float(candidate)
        if not thresholds or value != thresholds[-1]:
            thresholds.append(value)
        index += 1

    if not thresholds or thresholds[-1] < 1.0 - 1e-12:
        thresholds.append(1.0)
    else:
        thresholds[-1] = 1.0
    return thresholds


def select_threshold(
    labels: Sequence[int],
    scores: Sequence[float],
    *,
    min_recall: float,
    step: float,
) -> BinaryMetrics:
    """Select the F1-optimal threshold that satisfies the recall floor."""
    try:
        recall_floor = float(min_recall)
    except (TypeError, ValueError) as exc:
        raise ValueError("min_recall must be finite and in [0, 1]") from exc
    if not math.isfinite(recall_floor) or not 0.0 <= recall_floor <= 1.0:
        raise ValueError("min_recall must be finite and in [0, 1]")

    validated_labels, validated_scores = _validate_labels_and_scores(labels, scores)
    auc = _auc_from_validated(validated_labels, validated_scores)
    ks = _ks_from_validated(validated_labels, validated_scores)
    candidates = [
        _metrics_at_threshold(
            validated_labels,
            validated_scores,
            threshold=threshold,
            auc=auc,
            ks=ks,
        )
        for threshold in _threshold_grid(step)
    ]
    eligible = [metrics for metrics in candidates if metrics.recall >= recall_floor]
    if not eligible:
        raise ValueError(
            "no threshold satisfies the requested min_recall floor"
        )
    return min(
        eligible,
        key=lambda metrics: (
            -metrics.f1,
            -metrics.precision,
            -metrics.threshold,
        ),
    )


def select_best_candidate(candidates: Mapping[str, BinaryMetrics]) -> str:
    """Choose the best validation candidate with deterministic tie-breaking."""
    if not candidates:
        raise ValueError("candidates must not be empty")
    return min(
        candidates,
        key=lambda name: (
            -candidates[name].auc,
            -candidates[name].f1,
            -candidates[name].precision,
            name,
        ),
    )


def collect_binary_scores(
    prediction_df: DataFrame, *, label_col: str = LABEL_COLUMN
) -> tuple[list[int], list[float]]:
    """Extract labels and positive-class probability from a Spark prediction."""
    required = {label_col, PROBABILITY_COLUMN}
    missing = sorted(required - set(prediction_df.columns))
    if missing:
        raise ValueError(
            "prediction DataFrame is missing required columns: "
            + ", ".join(missing)
        )

    probability_type = prediction_df.schema[PROBABILITY_COLUMN].dataType
    if not isinstance(probability_type, VectorUDT):
        raise ValueError(f"{PROBABILITY_COLUMN} must be a Spark ML vector")

    cast_label = F.col(label_col).cast("int")
    invalid_label = (
        F.col(label_col).isNull()
        | cast_label.isNull()
        | ~cast_label.isin(0, 1)
        | (F.col(label_col).cast("double") != cast_label.cast("double"))
    )
    if prediction_df.filter(invalid_label).limit(1).count() > 0:
        raise ValueError(f"{label_col} must contain only non-null 0 or 1 labels")

    score = vector_to_array(F.col(PROBABILITY_COLUMN))[1]
    invalid_score = (
        score.isNull()
        | F.isnan(score)
        | (F.abs(score) == F.lit(float("inf")))
    )
    if prediction_df.filter(invalid_score).limit(1).count() > 0:
        raise ValueError(
            f"{PROBABILITY_COLUMN} must produce a finite positive-class probability"
        )

    rows = prediction_df.select(
        cast_label.alias("_label"), score.alias("_score")
    ).collect()
    labels = [int(row["_label"]) for row in rows]
    scores = [float(row["_score"]) for row in rows]
    _validate_labels_and_scores(labels, scores)
    return labels, scores


def evaluate_binary_model(
    prediction_df: DataFrame,
    *,
    label_col: str = LABEL_COLUMN,
    threshold: float = 0.5,
) -> BinaryMetrics:
    """Evaluate a Spark prediction DataFrame at a fixed decision threshold."""
    labels, scores = collect_binary_scores(prediction_df, label_col=label_col)
    return compute_binary_metrics(labels, scores, threshold=threshold)
