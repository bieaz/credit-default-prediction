"""Shared feature engineering and preprocessing stages for model training."""

from __future__ import annotations

from pyspark.ml import Estimator, Transformer
from pyspark.ml.feature import Imputer, SQLTransformer, StandardScaler, VectorAssembler

from credit_default.cleaning import build_cleaning_sql
from credit_default.config import ModelConfig

MODEL_FEATURE_COLUMNS = (
    "revolving_utilization_capped",
    "age",
    "NumberOfTime30-59DaysPastDueNotWorse",
    "debt_ratio_capped",
    "monthly_income_log",
    "NumberOfOpenCreditLinesAndLoans",
    "NumberOfTimes90DaysLate",
    "NumberRealEstateLoansOrLines",
    "NumberOfTime60-89DaysPastDueNotWorse",
    "NumberOfDependents",
    "total_past_due",
    "income_per_person",
    "has_income",
    "has_dependents",
)

IMPUTED_FEATURE_COLUMNS = tuple(
    f"{column}__imputed" for column in MODEL_FEATURE_COLUMNS
)
FEATURES_COLUMN = "features"
SCALED_FEATURES_COLUMN = "scaled_features"


def build_feature_sql(config: ModelConfig) -> str:
    """Build deterministic model feature derivations from cleaned columns."""
    utilization_cap = repr(float(config.utilization_cap))
    debt_ratio_cap = repr(float(config.debt_ratio_cap))
    expressions = [
        (
            "CASE WHEN `RevolvingUtilizationOfUnsecuredLines` IS NULL "
            "THEN NULL ELSE LEAST("
            "`RevolvingUtilizationOfUnsecuredLines`, "
            f"{utilization_cap}) END AS `revolving_utilization_capped`"
        ),
        (
            "CASE WHEN `DebtRatio` IS NULL THEN NULL ELSE LEAST("
            f"`DebtRatio`, {debt_ratio_cap}) END AS `debt_ratio_capped`"
        ),
        (
            "CASE WHEN `MonthlyIncome` IS NULL THEN NULL "
            "ELSE LOG1P(`MonthlyIncome`) END AS `monthly_income_log`"
        ),
        (
            "CAST(`NumberOfTime30-59DaysPastDueNotWorse` AS DOUBLE) "
            "+ CAST(`NumberOfTimes90DaysLate` AS DOUBLE) "
            "+ CAST(`NumberOfTime60-89DaysPastDueNotWorse` AS DOUBLE) "
            "AS `total_past_due`"
        ),
        (
            "CASE WHEN `MonthlyIncome` IS NULL OR `NumberOfDependents` IS NULL "
            "OR `NumberOfDependents` < 0 THEN NULL "
            "ELSE `MonthlyIncome` / (`NumberOfDependents` + 1) END "
            "AS `income_per_person`"
        ),
        (
            "CASE WHEN `MonthlyIncome` IS NULL THEN 0.0 ELSE 1.0 END "
            "AS `has_income`"
        ),
        (
            "CASE WHEN `NumberOfDependents` > 0 THEN 1.0 ELSE 0.0 END "
            "AS `has_dependents`"
        ),
    ]
    return "SELECT *,\n  " + ",\n  ".join(expressions) + "\nFROM __THIS__"


def build_feature_stages(config: ModelConfig) -> list[Estimator | Transformer]:
    """Return the fixed preprocessing stages fitted only on training data."""
    return [
        SQLTransformer(statement=build_cleaning_sql()),
        SQLTransformer(statement=build_feature_sql(config)),
        Imputer(
            strategy="median",
            inputCols=list(MODEL_FEATURE_COLUMNS),
            outputCols=list(IMPUTED_FEATURE_COLUMNS),
        ),
        VectorAssembler(
            inputCols=list(IMPUTED_FEATURE_COLUMNS),
            outputCol=FEATURES_COLUMN,
            handleInvalid="error",
        ),
        StandardScaler(
            inputCol=FEATURES_COLUMN,
            outputCol=SCALED_FEATURES_COLUMN,
            withMean=True,
            withStd=True,
        ),
    ]
