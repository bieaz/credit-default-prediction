from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.pipeline import PipelineModel
from pyspark.sql import functions as F

from credit_default.config import ModelConfig
from credit_default.evaluation import BinaryMetrics
from credit_default.features import SCALED_FEATURES_COLUMN
from credit_default.imbalance import CLASS_WEIGHT_COLUMN
from credit_default.model_builder import (
    CANDIDATE_NAMES,
    CandidateResult,
    ModelComparisonResult,
    build_classifier,
    train_and_compare,
)
from credit_default.schemas import ID_COLUMN, LABEL_COLUMN, RAW_CSV_SCHEMA
from credit_default.splitting import SPLIT_COLUMN


def _model_config() -> ModelConfig:
    return ModelConfig(
        model_version="s3-test",
        output_dir=Path("/tmp/model"),
        utilization_cap=1.3836,
        debt_ratio_cap=6178.0,
        validation_min_recall=0.5,
        threshold_step=0.05,
        lr_reg_param=0.01,
        lr_max_iter=5,
        gbt_max_depth=2,
        gbt_max_iter=2,
        gbt_step_size=0.1,
        seed=42,
    )


def _raw_row(
    row_id: int,
    label: int,
    utilization: float | None,
    age: int,
    past_due_30: int,
    debt_ratio: float,
    income: float | None,
    open_lines: int,
    past_due_90: int,
    real_estate: int,
    past_due_60: int,
    dependents: int | None,
) -> tuple[object, ...]:
    return (
        row_id,
        label,
        utilization,
        age,
        past_due_30,
        debt_ratio,
        income,
        open_lines,
        past_due_90,
        real_estate,
        past_due_60,
        dependents,
    )


def _rows(start_id: int, count: int, *, label_offset: int = 0) -> list[tuple[object, ...]]:
    rows: list[tuple[object, ...]] = []
    for index in range(count):
        row_id = start_id + index
        utilization = None if index == 4 else 0.1 + 0.17 * index
        income = None if index == 3 else 1800.0 + 175.0 * index
        dependents = None if index == 5 else (index % 3)
        rows.append(
            _raw_row(
                row_id,
                (index + label_offset) % 2,
                utilization,
                23 + 2 * index,
                index % 3,
                100.0 + 90.0 * index,
                income,
                1 + index % 6,
                index % 2,
                index % 3,
                (index + 1) % 2,
                dependents,
            )
        )
    return rows


def _create_split_frames(spark):
    train = spark.createDataFrame(_rows(1, 24), schema=RAW_CSV_SCHEMA).withColumn(
        SPLIT_COLUMN, F.lit("train")
    )
    validation = spark.createDataFrame(
        _rows(101, 12), schema=RAW_CSV_SCHEMA
    ).withColumn(SPLIT_COLUMN, F.lit("validation"))
    test = spark.createDataFrame(_rows(201, 12), schema=RAW_CSV_SCHEMA).withColumn(
        SPLIT_COLUMN, F.lit("test")
    )
    return train, validation, test


@pytest.fixture
def split_frames(spark):
    return _create_split_frames(spark)


@pytest.fixture(scope="module")
def trained_comparison(spark):
    train, validation, test = _create_split_frames(spark)
    result = train_and_compare(train, validation, test, _model_config())
    return result, train, validation, test


def _stage_signature(stage):
    return (type(stage).__name__, stage.extractParamMap())


def test_candidate_names_are_fixed():
    assert CANDIDATE_NAMES == (
        "lr_unweighted",
        "lr_weighted",
        "gbt_unweighted",
        "gbt_weighted",
    )


@pytest.mark.parametrize(
    ("name", "expected_type", "weighted"),
    [
        ("lr_unweighted", LogisticRegression, False),
        ("lr_weighted", LogisticRegression, True),
        ("gbt_unweighted", GBTClassifier, False),
        ("gbt_weighted", GBTClassifier, True),
    ],
)
def test_build_classifier_sets_fixed_parameters(spark, name, expected_type, weighted):
    config = _model_config()
    classifier = build_classifier(name, config)

    assert isinstance(classifier, expected_type)
    assert classifier.getFeaturesCol() == SCALED_FEATURES_COLUMN
    assert classifier.getLabelCol() == LABEL_COLUMN
    weight_param = classifier.getParam("weightCol")
    if weighted:
        assert classifier.isSet(weight_param)
        assert classifier.getWeightCol() == CLASS_WEIGHT_COLUMN
    else:
        assert not classifier.isSet(weight_param)

    if expected_type is LogisticRegression:
        assert classifier.getFamily() == "binomial"
        assert classifier.getElasticNetParam() == pytest.approx(0.0)
        assert classifier.getRegParam() == pytest.approx(config.lr_reg_param)
        assert classifier.getMaxIter() == config.lr_max_iter
        assert classifier.getStandardization() is False
    else:
        assert classifier.getMaxDepth() == config.gbt_max_depth
        assert classifier.getMaxIter() == config.gbt_max_iter
        assert classifier.getStepSize() == pytest.approx(config.gbt_step_size)
        assert classifier.getSeed() == config.seed


def test_build_classifier_rejects_unknown_candidate(spark):
    with pytest.raises(ValueError, match="unknown candidate"):
        build_classifier("random_forest", _model_config())


def test_train_and_compare_returns_four_fixed_candidates(trained_comparison):
    result, train, validation, test = trained_comparison

    assert isinstance(result, ModelComparisonResult)
    assert tuple(candidate.name for candidate in result.candidates) == CANDIDATE_NAMES
    assert result.best_name in CANDIDATE_NAMES
    assert result.best_pipeline is next(
        candidate.pipeline
        for candidate in result.candidates
        if candidate.name == result.best_name
    )
    best_candidate = next(
        candidate for candidate in result.candidates if candidate.name == result.best_name
    )
    assert isinstance(best_candidate, CandidateResult)
    assert result.test_metrics.threshold == pytest.approx(
        best_candidate.validation_metrics.threshold
    )
    assert result.test_metrics.tp + result.test_metrics.fp + result.test_metrics.tn + result.test_metrics.fn == test.count()
    for candidate in result.candidates:
        assert isinstance(candidate.validation_metrics, BinaryMetrics)
        assert len(candidate.pipeline.stages) == 6


def test_candidates_share_identical_feature_stages(trained_comparison):
    result, _, _, _ = trained_comparison

    feature_stages = [
        _stage_signature(stage) for stage in result.candidates[0].pipeline.stages[:-1]
    ]
    for candidate in result.candidates[1:]:
        assert [
            _stage_signature(stage) for stage in candidate.pipeline.stages[:-1]
        ] == feature_stages


def test_candidate_metadata_and_weight_columns_are_fixed(trained_comparison):
    result, _, _, _ = trained_comparison
    expected_metadata = {
        "lr_unweighted": ("logistic_regression", "none"),
        "lr_weighted": ("logistic_regression", "class_weight"),
        "gbt_unweighted": ("gbt_classifier", "none"),
        "gbt_weighted": ("gbt_classifier", "class_weight"),
    }

    for candidate in result.candidates:
        assert (candidate.model_type, candidate.imbalance_strategy) == expected_metadata[
            candidate.name
        ]
        classifier = candidate.pipeline.stages[-1]
        weight_param = classifier.getParam("weightCol")
        if candidate.imbalance_strategy == "class_weight":
            assert classifier.isSet(weight_param)
            assert classifier.getWeightCol() == CLASS_WEIGHT_COLUMN
        else:
            assert not classifier.isSet(weight_param)


def test_weights_are_not_required_for_validation_prediction(trained_comparison):
    result, _, validation, _ = trained_comparison
    assert CLASS_WEIGHT_COLUMN not in validation.columns

    for candidate in result.candidates:
        predictions = candidate.pipeline.transform(validation)
        assert "probability" in predictions.columns
        assert predictions.limit(1).count() == 1


def test_test_labels_do_not_affect_selection(trained_comparison):
    first, train, validation, test = trained_comparison
    config = _model_config()
    flipped_test = test.withColumn(
        LABEL_COLUMN, (F.lit(1) - F.col(LABEL_COLUMN)).cast("int")
    )

    second = train_and_compare(train, validation, flipped_test, config)

    assert first.best_name == second.best_name
    assert [candidate.name for candidate in first.candidates] == [
        candidate.name for candidate in second.candidates
    ]
    assert [
        candidate.validation_metrics.to_dict() for candidate in first.candidates
    ] == [
        candidate.validation_metrics.to_dict() for candidate in second.candidates
    ]


@pytest.mark.parametrize("bad_split", ["validation", "test", "", None])
def test_train_and_compare_rejects_non_train_split(
    spark, split_frames, bad_split
):
    train, validation, test = split_frames
    invalid_train = train.withColumn(
        SPLIT_COLUMN,
        F.when(F.col(ID_COLUMN) == 1, F.lit(bad_split)).otherwise(
            F.col(SPLIT_COLUMN)
        ),
    )

    with pytest.raises(ValueError, match="dataset_split"):
        train_and_compare(invalid_train, validation, test, _model_config())


def test_best_pipeline_rejects_inconsistent_result():
    metrics = BinaryMetrics(
        threshold=0.5,
        auc=0.5,
        ks=0.0,
        accuracy=0.5,
        precision=0.0,
        recall=0.0,
        f1=0.0,
        tp=0,
        fp=0,
        tn=1,
        fn=1,
    )
    result = ModelComparisonResult(
        candidates=(),
        best_name="missing",
        test_metrics=metrics,
    )

    with pytest.raises(ValueError, match="best_name"):
        _ = result.best_pipeline
