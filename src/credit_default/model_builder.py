"""Deterministic LR/GBT candidate training and validation-based selection."""

from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.ml import Estimator, Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.pipeline import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from credit_default.config import ModelConfig
from credit_default.evaluation import (
    BinaryMetrics,
    collect_binary_scores,
    evaluate_binary_model,
    select_best_candidate,
    select_threshold,
)
from credit_default.features import SCALED_FEATURES_COLUMN, build_feature_stages
from credit_default.imbalance import CLASS_WEIGHT_COLUMN, add_class_weights
from credit_default.schemas import LABEL_COLUMN
from credit_default.splitting import SPLIT_COLUMN

CANDIDATE_NAMES = (
    "lr_unweighted",
    "lr_weighted",
    "gbt_unweighted",
    "gbt_weighted",
)

_CANDIDATE_METADATA = {
    "lr_unweighted": ("logistic_regression", "none"),
    "lr_weighted": ("logistic_regression", "class_weight"),
    "gbt_unweighted": ("gbt_classifier", "none"),
    "gbt_weighted": ("gbt_classifier", "class_weight"),
}


@dataclass(frozen=True)
class CandidateResult:
    name: str
    model_type: str
    imbalance_strategy: str
    validation_metrics: BinaryMetrics
    pipeline: PipelineModel = field(repr=False, compare=False)


@dataclass(frozen=True)
class ModelComparisonResult:
    candidates: tuple[CandidateResult, ...]
    best_name: str
    test_metrics: BinaryMetrics

    @property
    def best_pipeline(self) -> PipelineModel:
        for candidate in self.candidates:
            if candidate.name == self.best_name:
                return candidate.pipeline
        raise ValueError(f"best_name {self.best_name!r} is not among candidates")


def build_classifier(candidate_name: str, config: ModelConfig) -> Estimator:
    """Build one of the four fixed LR/GBT candidates."""
    if candidate_name not in _CANDIDATE_METADATA:
        raise ValueError(f"unknown candidate: {candidate_name}")

    weighted = candidate_name.endswith("_weighted")
    if candidate_name.startswith("lr_"):
        params: dict[str, object] = {
            "featuresCol": SCALED_FEATURES_COLUMN,
            "labelCol": LABEL_COLUMN,
            "family": "binomial",
            "elasticNetParam": 0.0,
            "regParam": config.lr_reg_param,
            "maxIter": config.lr_max_iter,
            "standardization": False,
        }
        if weighted:
            params["weightCol"] = CLASS_WEIGHT_COLUMN
        return LogisticRegression(**params)

    params = {
        "featuresCol": SCALED_FEATURES_COLUMN,
        "labelCol": LABEL_COLUMN,
        "maxDepth": config.gbt_max_depth,
        "maxIter": config.gbt_max_iter,
        "stepSize": config.gbt_step_size,
        "seed": config.seed,
    }
    if weighted:
        params["weightCol"] = CLASS_WEIGHT_COLUMN
    return GBTClassifier(**params)


def _validate_training_split(train_df: DataFrame) -> None:
    if SPLIT_COLUMN not in train_df.columns:
        return
    non_train = F.col(SPLIT_COLUMN).isNull() | F.coalesce(
        F.col(SPLIT_COLUMN).cast("string") != F.lit("train"), F.lit(True)
    )
    if train_df.filter(non_train).limit(1).count() > 0:
        raise ValueError(
            f"{SPLIT_COLUMN} must contain only 'train' rows for model training"
        )


def train_and_compare(
    train_df: DataFrame,
    validation_df: DataFrame,
    test_df: DataFrame,
    config: ModelConfig,
) -> ModelComparisonResult:
    """Fit shared preprocessing once, compare four candidates, and test the winner."""
    _validate_training_split(train_df)

    preprocessor = Pipeline(stages=build_feature_stages(config)).fit(train_df)
    weighted_train = add_class_weights(preprocessor.transform(train_df)).cache()

    candidates: list[CandidateResult] = []
    try:
        for candidate_name in CANDIDATE_NAMES:
            classifier = build_classifier(candidate_name, config)
            fitted_classifier = classifier.fit(weighted_train)
            pipeline = PipelineModel(
                stages=[*preprocessor.stages, fitted_classifier]
            )

            validation_predictions = pipeline.transform(validation_df)
            labels, scores = collect_binary_scores(validation_predictions)
            validation_metrics = select_threshold(
                labels,
                scores,
                min_recall=config.validation_min_recall,
                step=config.threshold_step,
            )
            model_type, imbalance_strategy = _CANDIDATE_METADATA[candidate_name]
            candidates.append(
                CandidateResult(
                    name=candidate_name,
                    model_type=model_type,
                    imbalance_strategy=imbalance_strategy,
                    validation_metrics=validation_metrics,
                    pipeline=pipeline,
                )
            )
    finally:
        weighted_train.unpersist()

    candidate_tuple = tuple(candidates)
    best_name = select_best_candidate(
        {
            candidate.name: candidate.validation_metrics
            for candidate in candidate_tuple
        }
    )
    best_candidate = next(
        candidate for candidate in candidate_tuple if candidate.name == best_name
    )

    test_predictions = best_candidate.pipeline.transform(test_df)
    test_metrics = evaluate_binary_model(
        test_predictions,
        threshold=best_candidate.validation_metrics.threshold,
    )
    return ModelComparisonResult(
        candidates=candidate_tuple,
        best_name=best_name,
        test_metrics=test_metrics,
    )
