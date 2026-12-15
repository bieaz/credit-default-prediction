from __future__ import annotations

import math
from dataclasses import FrozenInstanceError, replace

import pytest
from pyspark.ml.linalg import VectorUDT, Vectors
from pyspark.sql.types import DoubleType, IntegerType, StructField, StructType

from credit_default.evaluation import (
    BinaryMetrics,
    _safe_ratio,
    collect_binary_scores,
    compute_auc,
    compute_binary_metrics,
    compute_ks,
    evaluate_binary_model,
    select_best_candidate,
    select_threshold,
)
from credit_default.schemas import LABEL_COLUMN


def _metrics(**overrides) -> BinaryMetrics:
    base = BinaryMetrics(
        threshold=0.5,
        auc=0.75,
        ks=0.5,
        accuracy=0.75,
        precision=1.0,
        recall=0.5,
        f1=2.0 / 3.0,
        tp=1,
        fp=0,
        tn=2,
        fn=1,
    )
    return replace(base, **overrides)


def test_fixed_metrics_example():
    labels = [0, 0, 1, 1]
    scores = [0.1, 0.4, 0.35, 0.8]
    metrics = compute_binary_metrics(labels, scores, threshold=0.5)

    assert (metrics.tp, metrics.fp, metrics.tn, metrics.fn) == (1, 0, 2, 1)
    assert metrics.accuracy == pytest.approx(0.75)
    assert metrics.precision == pytest.approx(1.0)
    assert metrics.recall == pytest.approx(0.5)
    assert metrics.f1 == pytest.approx(2.0 / 3.0)
    assert metrics.auc == pytest.approx(0.75)
    assert metrics.ks == pytest.approx(0.5)


def test_binary_metrics_is_frozen_and_to_dict_has_exact_contract():
    metrics = _metrics()

    assert metrics.to_dict() == {
        "threshold": 0.5,
        "auc": 0.75,
        "ks": 0.5,
        "accuracy": 0.75,
        "precision": 1.0,
        "recall": 0.5,
        "f1": 2.0 / 3.0,
        "tp": 1,
        "fp": 0,
        "tn": 2,
        "fn": 1,
    }
    with pytest.raises(FrozenInstanceError):
        metrics.auc = 0.0


def test_auc_uses_half_credit_for_tied_scores():
    assert compute_auc([0, 1, 0, 1], [0.5, 0.5, 0.5, 0.5]) == pytest.approx(0.5)
    assert compute_ks([0, 1, 0, 1], [0.5, 0.5, 0.5, 0.5]) == pytest.approx(0.0)


def test_auc_and_ks_handle_partial_score_ties():
    labels = [0, 1, 0, 1]
    scores = [0.1, 0.4, 0.4, 0.8]

    assert compute_auc(labels, scores) == pytest.approx(0.875)
    assert compute_ks(labels, scores) == pytest.approx(0.5)


def test_score_equal_to_threshold_is_positive():
    metrics = compute_binary_metrics(
        [0, 1], [0.5, 0.5], threshold=0.5
    )

    assert (metrics.tp, metrics.fp, metrics.tn, metrics.fn) == (1, 1, 0, 0)
    assert metrics.accuracy == pytest.approx(0.5)
    assert metrics.precision == pytest.approx(0.5)
    assert metrics.recall == pytest.approx(1.0)
    assert metrics.f1 == pytest.approx(2.0 / 3.0)


def test_zero_denominator_metrics_are_zero():
    metrics = compute_binary_metrics(
        [0, 0, 1, 1], [0.1, 0.2, 0.3, 0.4], threshold=2.0
    )

    assert (metrics.tp, metrics.fp, metrics.tn, metrics.fn) == (0, 0, 2, 2)
    assert metrics.precision == 0.0
    assert metrics.recall == 0.0
    assert metrics.f1 == 0.0
    assert _safe_ratio(0, 0) == 0.0
    assert _safe_ratio(2, 0) == 0.0
    assert _safe_ratio(2, 4) == pytest.approx(0.5)


@pytest.mark.parametrize("function", [compute_auc, compute_ks])
def test_single_class_rejected_for_auc_ks(function):
    with pytest.raises(ValueError, match="both classes"):
        function([0, 0, 0], [0.1, 0.2, 0.3])

    with pytest.raises(ValueError, match="both classes"):
        function([1, 1, 1], [0.1, 0.2, 0.3])


def test_single_class_rejected_by_combined_metrics():
    with pytest.raises(ValueError, match="both classes"):
        compute_binary_metrics([1, 1], [0.2, 0.8], threshold=0.5)


@pytest.mark.parametrize(
    ("labels", "scores"),
    [
        ([], []),
        ([0, 1], [0.5]),
        ([0], [0.5, 0.6]),
    ],
)
def test_metric_functions_reject_empty_or_mismatched_inputs(labels, scores):
    for function in (compute_auc, compute_ks):
        with pytest.raises(ValueError):
            function(labels, scores)
    with pytest.raises(ValueError):
        compute_binary_metrics(labels, scores, threshold=0.5)


@pytest.mark.parametrize("bad_label", [-1, 2, None, "1"])
def test_metric_functions_reject_invalid_labels(bad_label):
    labels = [0, 1, bad_label]
    scores = [0.1, 0.5, 0.9]

    for function in (compute_auc, compute_ks):
        with pytest.raises(ValueError, match="0 or 1"):
            function(labels, scores)
    with pytest.raises(ValueError, match="0 or 1"):
        compute_binary_metrics(labels, scores, threshold=0.5)


@pytest.mark.parametrize("bad_score", [math.nan, math.inf, -math.inf])
def test_metric_functions_reject_non_finite_scores(bad_score):
    labels = [0, 1]
    scores = [0.2, bad_score]

    for function in (compute_auc, compute_ks):
        with pytest.raises(ValueError, match="finite"):
            function(labels, scores)
    with pytest.raises(ValueError, match="finite"):
        compute_binary_metrics(labels, scores, threshold=0.5)


def test_compute_binary_metrics_rejects_non_finite_threshold():
    with pytest.raises(ValueError, match="threshold"):
        compute_binary_metrics([0, 1], [0.2, 0.8], threshold=math.nan)


def test_select_threshold_filters_recall_and_prefers_larger_threshold_ties():
    labels = [0, 0, 1, 1]
    scores = [0.1, 0.4, 0.35, 0.8]

    selected = select_threshold(
        labels, scores, min_recall=0.75, step=0.01
    )

    assert selected.threshold == pytest.approx(0.35)
    assert selected.recall >= 0.75
    assert (selected.tp, selected.fp, selected.tn, selected.fn) == (2, 1, 1, 0)
    assert selected.f1 == pytest.approx(0.8)
    assert selected.auc == pytest.approx(0.75)
    assert selected.ks == pytest.approx(0.5)


def test_select_threshold_raises_when_recall_is_unreachable():
    with pytest.raises(ValueError, match="recall"):
        select_threshold([0, 1], [0.2, -0.1], min_recall=1.0, step=0.01)


@pytest.mark.parametrize("step", [0.0, -0.1, 1.1, math.nan, math.inf])
def test_select_threshold_rejects_invalid_step(step):
    with pytest.raises(ValueError, match="step"):
        select_threshold([0, 1], [0.2, 0.8], min_recall=0.5, step=step)


@pytest.mark.parametrize("min_recall", [-0.1, 1.1, math.nan, math.inf])
def test_select_threshold_rejects_invalid_min_recall(min_recall):
    with pytest.raises(ValueError, match="min_recall"):
        select_threshold([0, 1], [0.2, 0.8], min_recall=min_recall, step=0.01)


def test_select_best_candidate_orders_by_auc_f1_precision_then_name():
    candidates = {
        "z_tie": _metrics(auc=0.80, f1=0.70, precision=0.80),
        "a_tie": _metrics(auc=0.80, f1=0.70, precision=0.80),
        "precision": _metrics(auc=0.80, f1=0.70, precision=0.90),
        "f1": _metrics(auc=0.80, f1=0.71, precision=0.60),
        "auc": _metrics(auc=0.81, f1=0.10, precision=0.10),
    }

    assert select_best_candidate(candidates) == "auc"
    del candidates["auc"]
    assert select_best_candidate(candidates) == "f1"
    del candidates["f1"]
    assert select_best_candidate(candidates) == "precision"
    del candidates["precision"]
    assert select_best_candidate(candidates) == "a_tie"


def test_select_best_candidate_rejects_empty_mapping():
    with pytest.raises(ValueError, match="candidates"):
        select_best_candidate({})


def test_collect_binary_scores_uses_positive_class_probability(spark):
    df = spark.createDataFrame(
        [
            (0, Vectors.dense([0.9, 0.1])),
            (1, Vectors.dense([0.2, 0.8])),
        ],
        [LABEL_COLUMN, "probability"],
    )

    labels, scores = collect_binary_scores(df)

    assert labels == [0, 1]
    assert scores == pytest.approx([0.1, 0.8])


def test_evaluate_binary_model_applies_requested_threshold(spark):
    df = spark.createDataFrame(
        [
            (0, Vectors.dense([0.9, 0.1])),
            (1, Vectors.dense([0.2, 0.8])),
        ],
        [LABEL_COLUMN, "probability"],
    )

    metrics = evaluate_binary_model(df, threshold=0.5)

    assert (metrics.tp, metrics.fp, metrics.tn, metrics.fn) == (1, 0, 1, 0)
    assert metrics.auc == pytest.approx(1.0)
    assert metrics.ks == pytest.approx(1.0)


def test_collect_binary_scores_rejects_invalid_spark_labels(spark):
    schema = StructType(
        [
            StructField(LABEL_COLUMN, IntegerType(), True),
            StructField("probability", VectorUDT(), True),
        ]
    )

    df = spark.createDataFrame(
        [(2, Vectors.dense([0.5, 0.5]))], schema
    )

    with pytest.raises(ValueError, match="0 or 1"):
        collect_binary_scores(df)
