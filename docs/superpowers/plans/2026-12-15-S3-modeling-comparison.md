# S3 建模与对比实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** 使用 Spark MLlib Pipeline 完成特征工程、类别不平衡对比、逻辑回归与 GBT 公平比较，保存可重载的最佳 `PipelineModel` 与完整元数据，并将评估结果写入和回读 MySQL。

**Architecture:** `features.py` 复用 S2 的逐行清洗 SQL，并在同一 Pipeline 中完成截断、派生特征、训练集拟合的中位数 `Imputer`、`VectorAssembler` 和 `StandardScaler`。`model_builder.py` 只拟合一次共享特征预处理，再分别拟合 LR/GBT 的无权重和类别权重候选；`evaluation.py` 只用验证集选择阈值和最佳模型；`model_artifacts.py` 保存完整 `PipelineModel`、`metadata.json` 并执行重载一致性验证；`jobs/train_model.py` 串联训练、测试集单次评估、MySQL 写入和回读。

**Tech Stack:** Python 3.11、PySpark 3.5.1、Spark MLlib `Pipeline`/`PipelineModel`、Spark SQL `SQLTransformer`、MySQL 8.x、MySQL Connector/J 8.4.0、pytest 8.3.5、Hadoop/YARN 3.4.3

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

**执行状态：** 已完成（2026-12-15 用户验收；实现提交 `320819a`）。S2 已于 2026-12-15 验收完成。
**文档状态：** 已冻结（2026-12-19 统一归档；历史执行计划）。

> **历史计划说明：** 本计划保留批准时的任务和验收方案。文中旧证据目录和已删除文档引用属于历史方案，不再执行；现行规则见 `AGENTS.md` 和阶段开发日志。

## Global Constraints

- 本计划只推进 S3；不实现 Kafka、Structured Streaming、Watermark、在线推理、Dashboard、FastAPI、MLflow、Airflow、Docker 或监控功能。
- S3 开始时才创建唯一开发日志 `docs/dev-log/2026-12-15-S3-modeling-comparison.md`；后续会话只更新该日志，不创建 `session-2` 等重复日志。S2 日志保持冻结边界，不把 S3 内容写回 S2 日志。
- `row_id` 和 `SeriousDlqin2yrs` 永远不得进入 `MODEL_FEATURE_COLUMNS`、`VectorAssembler.inputCols` 或模型训练特征。
- 训练读取 `config.cleaned_data_path` 中已经按 `dataset_split` 持久化的 Parquet；不得读取 `cs-test.csv` 参与训练、调参或评估，也不得重新按标签划分数据。
- 训练集只用于拟合 `Imputer`、`StandardScaler` 和分类器；验证集只用于阈值选择与候选模型选择；内部 `test` 分区只在最佳模型确定后评估一次。
- 清洗只能复用 `credit_default.cleaning.build_cleaning_sql()`；不得在特征模块另写一套清洗规则。特征 Pipeline 保留 `row_id` 和标签列用于评估与重载核对，但不将其送入 `VectorAssembler`。
- 缺失值只能由 Pipeline 内训练集拟合的 `Imputer(strategy="median")` 填补；不得把训练集均值、中位数或分位数硬编码到流式代码或预测代码。
- 训练集固定的极端值上限为 `RevolvingUtilizationOfUnsecuredLines=1.3836`（train 99.5% 分位）和 `DebtRatio=6178.0`（train 99.5% 分位）；上限写入模型配置和元数据，并随保存的 Pipeline 执行。
- 类别权重公式固定为 `total_count / (2 * class_count)`，只加到训练数据；验证集和测试集不得携带训练权重。
- 类别不平衡对比必须说明训练依据与适用边界：类别权重只改变训练目标中的样本权重，不改变数据分布；加权候选要与未加权基准一起比较，并记录其对召回、精度和概率校准的影响。
- 四个公平比较候选固定为 `lr_unweighted`、`lr_weighted`、`gbt_unweighted`、`gbt_weighted`；所有候选共用同一份已拟合的特征预处理阶段。
- 决策规则固定为 `probability >= threshold`；阈值在 `[0.00, 1.00]` 上按配置步长搜索，只保留验证集 `recall >= validation_min_recall` 的阈值，再依次最大化 F1、Precision 和较大的阈值。
- 最佳模型选择只使用验证集指标，排序键固定为 `(-validation_auc, -validation_f1, -validation_precision, model_name)`；测试集不得参与模型选择或参数调整。
- 模型产物固定保存在 `<model.output_dir>/pipeline_model/` 和 `<model.output_dir>/metadata.json`，默认 `models/best_pipeline_model/`；模型大产物不提交 Git。
- MySQL `model_comparison` 使用覆盖写入，写入后必须通过 Spark JDBC 回读并核对 5 行（4 个验证集候选 + 1 个最佳模型测试集结果）。
- MySQL 密码只能来自本地 `.env` 或进程环境；不得写入 YAML、Python 默认值、元数据、摘要、日志、证据或 Git。元数据只手工序列化不含 MySQL 的配置字段。
- 所有 Python 命令使用项目 `.venv/bin/python`；Spark 本地测试和正式提交都必须显式设置 `PYSPARK_PYTHON` 与 `PYSPARK_DRIVER_PYTHON` 为项目 `.venv` 的 Python。
- 遵循“开发中留证据，开发完成后写报告”：每个任务验证后立即记录命令、退出码、数量、失败/修复到 `reports/s3/evidence/` 或 S3 日志；代码稳定后再重跑最终流程并写报告提纲，正式实验报告留到阶段验收后。
- AI 不得自行 `git commit`。每项提交前必须先报告拟提交文件、提交信息和验证结果，并获得用户在当次对话中的明确授权。

## Review Focus

- 特征泄漏：即使输入包含 `row_id`、标签、清洗标记和 `dataset_split`，模型向量也只能包含固定的 14 个业务特征；由 Task 2 的 `test_model_feature_columns_exclude_id_and_label` 与 `test_vector_assembler_uses_only_feature_columns` 固定。
- 训练权重越界：类别权重只能出现在训练分支，验证/测试及重载输入不得计算或携带权重；由 Task 3 的 `test_add_class_weights_rejects_non_train_split` 和 Task 5 的 `test_weights_are_not_required_for_validation_prediction` 固定。
- 测试集泄漏：即使内部测试集标签被替换，最佳模型和所有验证集指标也必须完全不变；由 Task 5 的 `test_test_labels_do_not_affect_selection` 固定。
- 缺失值与零分母：全空特征必须在训练集拟合后得到有限向量；阈值过高导致零预测正例时 precision/F1 必须返回 0 而不是异常/NaN，而 AUC/KS 对单类别输入必须抛出 `ValueError`；由 Task 2 的 `test_feature_pipeline_imputes_using_training_medians` 和 Task 4 的 `test_zero_denominator_metrics_are_zero`、`test_single_class_rejected_for_auc_ks` 固定。
- 重载与元数据边界：保存后重新加载的模型必须产生一致概率和分类结果，元数据必须完整且不包含 MySQL 密码；由 Task 6 的 `test_reloaded_pipeline_matches_original_predictions` 和 `test_metadata_contains_required_fields_without_secrets` 固定。

## File Structure

- `src/credit_default/config.py`：新增 `ModelConfig`，在 `AppConfig` 中加载可选 `model` 配置节。
- `configs/local.yaml`、`configs/yarn.yaml`：固定 S3 模型、截断、阈值和训练参数。
- `src/credit_default/features.py`：模型特征顺序、派生 SQL、Imputer/Assembler/Scaler 阶段。
- `src/credit_default/imbalance.py`：训练集类别权重计算。
- `src/credit_default/evaluation.py`：AUC、KS、分类指标、阈值选择和候选排序。
- `src/credit_default/model_builder.py`：LR/GBT 候选构建、共享预处理和训练选择。
- `src/credit_default/model_artifacts.py`：模型保存、元数据、重载验证和 MySQL 指标记录组装。
- `jobs/train_model.py`：读取清洗 Parquet，执行完整 S3 训练流程。
- `scripts/run_train.sh`：复用 S2 运行脚本模式提交训练作业。
- `sql/schema.sql`、`scripts/init_mysql.sh`：新增并校验 `model_comparison` 表。
- `tests/test_config.py`、`tests/test_features.py`、`tests/test_imbalance.py`、`tests/test_evaluation.py`、`tests/test_model_builder.py`、`tests/test_model_artifacts.py`、`tests/test_train_model.py`、`tests/test_train_script.sh`、`tests/integration/test_s3_model.py`：对应测试。
- `docs/dev-log/2026-12-15-S3-modeling-comparison.md`：执行阶段创建的唯一 S3 开发日志。
- `reports/s3/model_summary.json`、`reports/s3/evidence/README.md`、`reports/s3/experiment-report-outline.md`：最终运行摘要、证据索引和报告提纲。

### Task 1: 模型配置与训练参数边界

**Files:**
- Modify: `src/credit_default/config.py`
- Modify: `configs/local.yaml`
- Modify: `configs/yarn.yaml`
- Test: `tests/test_config.py`

**Interfaces:**
- Consumes: 现有 `AppConfig`、`SplitConfig`、`MySQLConfig`、`load_config()`。
- Produces: `ModelConfig` 冻结数据类，字段固定为 `model_version: str`、`output_dir: Path`、`utilization_cap: float`、`debt_ratio_cap: float`、`validation_min_recall: float`、`threshold_step: float`、`lr_reg_param: float`、`lr_max_iter: int`、`gbt_max_depth: int`、`gbt_max_iter: int`、`gbt_step_size: float`、`seed: int`。
- Produces: `AppConfig.model: ModelConfig`，默认值固定为 `model_version="s3-v1"`、`output_dir=PROJECT_ROOT/"models"/"best_pipeline_model"`、`utilization_cap=1.3836`、`debt_ratio_cap=6178.0`、`validation_min_recall=0.60`、`threshold_step=0.01`、`lr_reg_param=0.01`、`lr_max_iter=100`、`gbt_max_depth=5`、`gbt_max_iter=50`、`gbt_step_size=0.1`、`seed=42`。
- 约束：`load_config()` 对缺少 `model` 节的旧测试 YAML 仍返回上述默认值；相对 `output_dir` 解析为基于 `PROJECT_ROOT` 的绝对 `Path`，不转换成 `file:` URI。

- [x] **Step 1: 写模型配置失败测试**

在 `tests/test_config.py` 增加测试，至少包含以下断言：

```python
def test_model_config_defaults_keep_legacy_yaml_compatible(tmp_path):
    config = load_config(config_path=_write_config(tmp_path / "legacy.yaml"), environ={})
    assert config.model.model_version == "s3-v1"
    assert config.model.output_dir == PROJECT_ROOT / "models" / "best_pipeline_model"
    assert config.model.utilization_cap == pytest.approx(1.3836)
    assert config.model.debt_ratio_cap == pytest.approx(6178.0)
    assert config.model.validation_min_recall == pytest.approx(0.60)
    assert config.model.seed == 42


def test_local_and_yarn_configs_load_explicit_model_section():
    local = load_config(config_path=PROJECT_ROOT / "configs" / "local.yaml", environ={})
    yarn = load_config(config_path=PROJECT_ROOT / "configs" / "yarn.yaml", environ={})
    assert local.model == yarn.model
    assert local.model.output_dir.is_absolute()
```

参数化断言以下非法配置在加载配置时抛出 `ValueError`：任一浮点参数非有限，或 `utilization_cap <= 0`、`debt_ratio_cap <= 0`、`validation_min_recall` 不在 `(0, 1)`、`threshold_step` 不在 `(0, 1]`、`lr_reg_param < 0`、`lr_max_iter <= 0`、`gbt_max_depth <= 0`、`gbt_max_iter <= 0`、`gbt_step_size` 不在 `(0, 1]`。

- [x] **Step 2: 运行测试确认 RED**

Run: `PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_config.py -q`

Expected: FAIL，原因是 `ModelConfig` 尚不存在或 `AppConfig.model` 缺失。

- [x] **Step 3: 实现 `ModelConfig` 与 YAML 配置**

在 `src/credit_default/config.py` 定义 `ModelConfig` 和私有 `_validate_model()`（先拒绝非有限值，再校验范围），并在 `load_config()` 中用 `raw.get("model") or {}` 读取可选配置节。`AppConfig` 新增 `model: ModelConfig`。`configs/local.yaml` 和 `configs/yarn.yaml` 增加固定 `model` 节：

```yaml
model:
  model_version: s3-v1
  output_dir: models/best_pipeline_model
  utilization_cap: 1.3836
  debt_ratio_cap: 6178.0
  validation_min_recall: 0.60
  threshold_step: 0.01
  lr_reg_param: 0.01
  lr_max_iter: 100
  gbt_max_depth: 5
  gbt_max_iter: 50
  gbt_step_size: 0.1
  seed: 42
```

- [x] **Step 4: 运行测试确认 GREEN**

Run: `PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_config.py -q`

Expected: PASS。

- [x] **Step 5: 记录接口与提交边界**

在 S3 开发日志记录 `ModelConfig` 的 before/after、非法配置行为和验证输出。向用户报告拟提交文件、提交信息和测试结果并请求当次授权；得到授权后才提交，建议提交信息为 `feat: add s3 model training configuration`。

### Task 2: 特征 SQL 与共享预处理 Pipeline

**Files:**
- Create: `src/credit_default/features.py`
- Create: `tests/test_features.py`

**Interfaces:**
- Consumes: `credit_default.cleaning.build_cleaning_sql()`、`credit_default.config.ModelConfig`、`credit_default.schemas.LABEL_COLUMN`、`credit_default.schemas.ID_COLUMN`。
- Produces: `MODEL_FEATURE_COLUMNS: tuple[str, ...]`，顺序固定为：

```python
(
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
```

- Produces: `IMPUTED_FEATURE_COLUMNS: tuple[str, ...]`，每项为 `<feature>__imputed`；`FEATURES_COLUMN = "features"`；`SCALED_FEATURES_COLUMN = "scaled_features"`。
- Produces: `build_feature_sql(config: ModelConfig) -> str`。
- Produces: `build_feature_stages(config: ModelConfig) -> list[Transformer | Estimator]`（`Transformer`、`Estimator` 从 `pyspark.ml` 导入），顺序固定为：清洗 `SQLTransformer`、特征 `SQLTransformer`、`Imputer`、`VectorAssembler`、`StandardScaler`。

- [x] **Step 1: 写特征工程失败测试**

在 `tests/test_features.py` 中至少写以下测试：

```python
def test_model_feature_columns_exclude_id_and_label():
    assert ID_COLUMN not in MODEL_FEATURE_COLUMNS
    assert LABEL_COLUMN not in MODEL_FEATURE_COLUMNS
    assert len(MODEL_FEATURE_COLUMNS) == 14


def test_vector_assembler_uses_only_feature_columns():
    stages = build_feature_stages(_model_config())
    assembler = next(stage for stage in stages if isinstance(stage, VectorAssembler))
    assert assembler.getInputCols() == list(IMPUTED_FEATURE_COLUMNS)
    assert ID_COLUMN not in assembler.getInputCols()
    assert LABEL_COLUMN not in assembler.getInputCols()
```

再用一行带 `row_id`、标签、极端值、缺失依赖和缺失收入的测试数据，断言特征 SQL 产生：利用率截断为 `1.3836`、`DebtRatio` 截断为 `6178.0`、`MonthlyIncome` 的 `log1p`、三个逾期字段之和、`income_per_person`、`has_income`、`has_dependents`，并保留 `row_id` 和 `SeriousDlqin2yrs`。另写 `test_feature_pipeline_imputes_using_training_medians`：训练数据中每个特征至少有一个非空值且某特征有多个缺失，拟合后对验证集中一行原始特征输入均为 NULL 的记录调用 `transform()`，断言 `features` 与 `scaled_features` 长度均为 14 且无 NULL/非有限值。

- [x] **Step 2: 运行测试确认 RED**

Run: `PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_features.py -q`

Expected: FAIL，原因是 `credit_default.features` 尚不存在。

- [x] **Step 3: 实现特征 SQL 和五个预处理阶段**

`build_feature_sql(config)` 必须生成 `SELECT *, ... FROM __THIS__`，固定派生规则如下：

```sql
revolving_utilization_capped =
  CASE WHEN `RevolvingUtilizationOfUnsecuredLines` IS NULL THEN NULL
       ELSE LEAST(`RevolvingUtilizationOfUnsecuredLines`, <utilization_cap>) END
debt_ratio_capped =
  CASE WHEN `DebtRatio` IS NULL THEN NULL
       ELSE LEAST(`DebtRatio`, <debt_ratio_cap>) END
monthly_income_log =
  CASE WHEN `MonthlyIncome` IS NULL THEN NULL ELSE LOG1P(`MonthlyIncome`) END
total_past_due =
  CAST(`NumberOfTime30-59DaysPastDueNotWorse` AS DOUBLE)
  + CAST(`NumberOfTimes90DaysLate` AS DOUBLE)
  + CAST(`NumberOfTime60-89DaysPastDueNotWorse` AS DOUBLE)
income_per_person =
  CASE WHEN `MonthlyIncome` IS NULL OR `NumberOfDependents` IS NULL
            OR `NumberOfDependents` < 0
       THEN NULL
       ELSE `MonthlyIncome` / (`NumberOfDependents` + 1) END
has_income = CASE WHEN `MonthlyIncome` IS NULL THEN 0.0 ELSE 1.0 END
has_dependents = CASE WHEN `NumberOfDependents` > 0 THEN 1.0 ELSE 0.0 END
```

`build_feature_stages(config)` 固定返回：

1. `SQLTransformer(statement=build_cleaning_sql())`，复用 S2 逐行清洗；该 SQL 的固定投影只输出 `RAW_COLUMNS` 与 `CLEANING_FLAG_COLUMNS`，因此保留 `row_id` 与标签，但不会保留输入中的 `dataset_split` 或临时权重。
2. `SQLTransformer(statement=build_feature_sql(config))`。
3. `Imputer(strategy="median", inputCols=list(MODEL_FEATURE_COLUMNS), outputCols=list(IMPUTED_FEATURE_COLUMNS))`。
4. `VectorAssembler(inputCols=list(IMPUTED_FEATURE_COLUMNS), outputCol=FEATURES_COLUMN, handleInvalid="error")`。
5. `StandardScaler(inputCol=FEATURES_COLUMN, outputCol=SCALED_FEATURES_COLUMN, withMean=True, withStd=True)`。

第二个 `SQLTransformer` 的 `SELECT *` 只作用于第一阶段已经固定的列集合；`VectorAssembler.inputCols` 固定为 14 个 `IMPUTED_FEATURE_COLUMNS`，因此任何额外列都不会进入模型向量。

- [x] **Step 4: 运行测试确认 GREEN**

Run: `PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_features.py -q`

Expected: PASS；确认派生规则、缺失值处理、特征顺序和防泄漏断言全部通过。

- [x] **Step 5: 记录接口与提交边界**

在 S3 日志记录特征列清单、`before/after` 接口、训练集拟合边界和 RED→GREEN 输出；请求当次提交授权，建议提交信息为 `feat: add shared model feature pipeline`。

### Task 3: 训练集类别权重

**Files:**
- Create: `src/credit_default/imbalance.py`
- Create: `tests/test_imbalance.py`

**Interfaces:**
- Consumes: `credit_default.schemas.LABEL_COLUMN`、`credit_default.splitting.SPLIT_COLUMN`。
- Produces: `CLASS_WEIGHT_COLUMN = "class_weight"`。
- Produces: `add_class_weights(train_df: DataFrame, *, label_col: str = LABEL_COLUMN) -> DataFrame`。返回新 DataFrame，增加 `class_weight`，其中每个类别权重为 `total_count / (2 * class_count)`；输入为空、只有一个类别、标签存在空值/非 0/1，或输入含 `dataset_split` 且存在非 `"train"`（含 NULL）时抛出 `ValueError`。

- [x] **Step 1: 写类别权重失败测试**

在 `tests/test_imbalance.py` 增加测试并固定以下行为：

```python
def test_add_class_weights_uses_balanced_formula(spark):
    df = spark.createDataFrame([(0,), (0,), (0,), (1,)], ["SeriousDlqin2yrs"])
    result = add_class_weights(df)
    weights = {row["SeriousDlqin2yrs"]: row["class_weight"] for row in result.collect()}
    assert weights[1] == pytest.approx(2.0)
    assert weights[0] == pytest.approx(4.0 / 6.0)
```

另写测试断言：`test_add_class_weights_rejects_non_train_split` 验证输入包含 `dataset_split != "train"`（含 NULL）时抛出 `ValueError`；只有单一标签或标签非 0/1 时抛出 `ValueError`；原 DataFrame 不新增列。

- [x] **Step 2: 运行测试确认 RED**

Run: `PYTHONPATH=src PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_imbalance.py -q`

Expected: FAIL，原因是 `credit_default.imbalance` 尚不存在。

- [x] **Step 3: 实现权重计算与训练集保护**

`add_class_weights()` 用一次 Spark 聚合取得 `total_count`、`positive_count` 和 `negative_count`，生成：

```python
positive_weight = total_count / (2.0 * positive_count)
negative_weight = total_count / (2.0 * negative_count)
```

如果输入存在 `dataset_split` 列且任何值不是 `"train"`（含 NULL），在计算权重前抛出 `ValueError`。权重列只由调用方传给分类器的 `weightCol`，不得写回验证集或测试集。

- [x] **Step 4: 运行测试确认 GREEN**

Run: `PYTHONPATH=src PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_imbalance.py -q`

Expected: PASS。

- [x] **Step 5: 记录接口与提交边界**

在 S3 日志记录权重公式、仅训练集约束和测试输出；请求当次提交授权，建议提交信息为 `feat: add training-only class weights`。

### Task 4: 评估指标、阈值选择与候选排序

**Files:**
- Create: `src/credit_default/evaluation.py`
- Create: `tests/test_evaluation.py`

**Interfaces:**
- Consumes: `credit_default.schemas.LABEL_COLUMN`、Spark DataFrame 的 `probability` 向量。
- Produces: `BinaryMetrics` 冻结数据类，字段 `threshold: float`、`auc: float`、`ks: float`、`accuracy: float`、`precision: float`、`recall: float`、`f1: float`、`tp: int`、`fp: int`、`tn: int`、`fn: int`，并提供 `to_dict() -> dict[str, float | int]`。
- Produces: `compute_auc(labels: Sequence[int], scores: Sequence[float]) -> float`。
- Produces: `compute_ks(labels: Sequence[int], scores: Sequence[float]) -> float`。
- Produces: `compute_binary_metrics(labels: Sequence[int], scores: Sequence[float], threshold: float) -> BinaryMetrics`。
- Produces: `select_threshold(labels: Sequence[int], scores: Sequence[float], *, min_recall: float, step: float) -> BinaryMetrics`。
- Produces: `select_best_candidate(candidates: Mapping[str, BinaryMetrics]) -> str`。
- Produces: `collect_binary_scores(prediction_df: DataFrame, *, label_col: str = LABEL_COLUMN) -> tuple[list[int], list[float]]`。
- Produces: `evaluate_binary_model(prediction_df: DataFrame, *, label_col: str = LABEL_COLUMN, threshold: float = 0.5) -> BinaryMetrics`。

- [x] **Step 1: 写指标与阈值失败测试**

在 `tests/test_evaluation.py` 固定以下主测试：

```python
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
```

另写测试覆盖：相同分数时 AUC 为 `0.5`；`score == threshold` 判为正类；`test_zero_denominator_metrics_are_zero` 覆盖阈值过高、无预测正例时 `precision/recall/f1` 返回 `0.0`，以及 `_safe_ratio(0, 0) == 0.0`；`test_single_class_rejected_for_auc_ks` 验证单类别输入在 AUC/KS 计算中抛出 `ValueError`；标签为空、长度不一致、非 0/1 标签或非有限分数抛出 `ValueError`；`select_threshold()` 只选择 `recall >= min_recall` 的阈值并在 F1、Precision 相同时选择较大阈值；`select_best_candidate()` 先按验证集 AUC，再按 F1、Precision、候选名排序，空映射抛出 `ValueError`。

- [x] **Step 2: 运行测试确认 RED**

Run: `PYTHONPATH=src .venv/bin/python -m pytest tests/test_evaluation.py -q`

Expected: FAIL，原因是 `credit_default.evaluation` 尚不存在。

- [x] **Step 3: 实现纯 Python 指标与 Spark 概率提取**

`compute_auc()` 使用按分数排序并取平均秩的 Mann-Whitney U 统计量（`O(n log n)`，并列分数按 0.5 处理，不对 22k 条验证样本做两两比较）；`compute_ks()` 按分数降序分组计算累计 TPR 与 FPR 的最大差值；分类阈值统一使用 `score >= threshold`。`_safe_ratio(numerator, denominator)` 在分母为 0 时返回 `0.0`；`compute_binary_metrics()` 用它计算分类指标，但 AUC/KS 需要两个类别，单类别输入抛出 `ValueError`。`collect_binary_scores()` 使用 `pyspark.ml.functions.vector_to_array(F.col("probability"))[1]` 提取正类概率，并校验标签只能是 0/1。

`select_threshold()` 生成去重后的 `0.00` 到 `1.00`（含端点）步长网格，先计算一次 AUC/KS，再在网格上计算阈值相关指标，过滤 `recall >= min_recall`，按 `(-f1, -precision, -threshold)` 排序取第一个；没有候选时抛出 `ValueError`。`select_best_candidate()` 不接受测试集参数，按 `(-auc, -f1, -precision, name)` 返回最佳候选名。

- [x] **Step 4: 运行测试确认 GREEN**

Run: `PYTHONPATH=src .venv/bin/python -m pytest tests/test_evaluation.py -q`

Expected: PASS。

- [x] **Step 5: 记录接口与提交边界**

在 S3 日志记录指标定义、阈值规则、排序规则和固定测试输出；请求当次提交授权，建议提交信息为 `feat: add model evaluation and threshold selection`。

### Task 5: LR/GBT 候选构建与公平训练

**Files:**
- Create: `src/credit_default/model_builder.py`
- Create: `tests/test_model_builder.py`

**Interfaces:**
- Consumes: `build_feature_stages()`、`add_class_weights()`、`collect_binary_scores()`、`select_threshold()`、`select_best_candidate()`、`evaluate_binary_model()`。
- Produces: `CANDIDATE_NAMES = ("lr_unweighted", "lr_weighted", "gbt_unweighted", "gbt_weighted")`。
- Produces: `CandidateResult` 冻结数据类，字段 `name: str`、`model_type: str`、`imbalance_strategy: str`、`validation_metrics: BinaryMetrics`、`pipeline: PipelineModel`（`repr=False, compare=False`）。
- Produces: `ModelComparisonResult` 冻结数据类，字段 `candidates: tuple[CandidateResult, ...]`、`best_name: str`、`test_metrics: BinaryMetrics`，并提供只读属性 `best_pipeline: PipelineModel`（返回 `best_name` 对应候选的已拟合完整 PipelineModel）。
- Produces: `build_classifier(candidate_name: str, config: ModelConfig) -> Estimator`。
- Produces: `train_and_compare(train_df: DataFrame, validation_df: DataFrame, test_df: DataFrame, config: ModelConfig) -> ModelComparisonResult`。

- [x] **Step 1: 写候选模型失败测试**

在 `tests/test_model_builder.py` 中构造含 `row_id`、标签、原始字段、`dataset_split` 和缺失值的小数据集，`model` 参数使用 `lr_max_iter=5`、`gbt_max_iter=2`、`gbt_max_depth=2` 以保持测试快速。至少断言：

```python
def test_train_and_compare_returns_four_fixed_candidates(spark):
    result = train_and_compare(train_df, validation_df, test_df, config)
    assert tuple(candidate.name for candidate in result.candidates) == CANDIDATE_NAMES
    assert result.best_name in CANDIDATE_NAMES


def _stage_signature(stage):
    return (type(stage).__name__, stage.extractParamMap())


def test_candidates_share_identical_feature_stages(spark):
    result = train_and_compare(train_df, validation_df, test_df, config)
    feature_stages = [_stage_signature(stage) for stage in result.candidates[0].pipeline.stages[:-1]]
    for candidate in result.candidates[1:]:
        assert [_stage_signature(stage) for stage in candidate.pipeline.stages[:-1]] == feature_stages
```

再覆盖：加权候选分类器设置 `weightCol="class_weight"`、未加权候选不是；`test_weights_are_not_required_for_validation_prediction` 验证使用没有 `class_weight` 列的验证集调用完整候选 Pipeline 可以成功；`test_test_labels_do_not_affect_selection` 用同一 train/validation 和翻转标签后的 test 分别调用 `train_and_compare()`，断言 `best_name` 与所有验证集指标完全相同。

- [x] **Step 2: 运行测试确认 RED**

Run: `PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_model_builder.py -q`

Expected: FAIL，原因是 `credit_default.model_builder` 尚不存在。

- [x] **Step 3: 实现共享预处理、候选分类器和验证集选择**

`train_and_compare()` 固定按以下顺序执行：

1. 先验证 `train_df`：若含 `dataset_split` 列，任何非 `"train"`（含 NULL）都必须抛出 `ValueError`；然后在 `train_df` 上拟合一次 `Pipeline(stages=build_feature_stages(config))`，得到共享 `preprocessor_model`；不得用验证集或测试集拟合。
2. 用 `preprocessor_model.transform(train_df)` 得到训练特征，再对预处理后的训练数据调用 `add_class_weights()`；`class_weight` 必须在清洗 SQL 之后添加，避免被清洗 `SELECT` 丢弃。
3. 对四个固定候选依次构建分类器、拟合、组装完整的 `PipelineModel(stages=[*preprocessor_model.stages, fitted_classifier])`。
4. 分类器参数必须为：
   - LR：`featuresCol=SCALED_FEATURES_COLUMN`、`labelCol=LABEL_COLUMN`、`family="binomial"`、`elasticNetParam=0.0`、`regParam=config.lr_reg_param`、`maxIter=config.lr_max_iter`、`standardization=False`（特征已由共享 `StandardScaler` 处理，避免 LR 内部再次缩放）；仅 `lr_weighted` 设置 `weightCol=CLASS_WEIGHT_COLUMN`。
   - GBT：`featuresCol=SCALED_FEATURES_COLUMN`、`labelCol=LABEL_COLUMN`、`maxDepth=config.gbt_max_depth`、`maxIter=config.gbt_max_iter`、`stepSize=config.gbt_step_size`、`seed=config.seed`；仅 `gbt_weighted` 设置 `weightCol=CLASS_WEIGHT_COLUMN`。
5. 每个候选在 `validation_df` 上 `transform()`，从 `probability` 向量索引 1 提取正类概率，调用 `select_threshold(labels, scores, min_recall=config.validation_min_recall, step=config.threshold_step)`，生成 `CandidateResult`。
6. 用 `select_best_candidate({c.name: c.validation_metrics for c in candidates})` 得到 `best_name`。
7. 只有在 `best_name` 确定后，才对最佳候选的完整 Pipeline 调用一次 `test_df` 转换，并按最佳候选的 `validation_metrics.threshold` 计算 `test_metrics`。

候选顺序、模型类型与不平衡策略固定映射如下：

```text
lr_unweighted  -> logistic_regression / none
lr_weighted    -> logistic_regression / class_weight
gbt_unweighted -> gbt_classifier / none
gbt_weighted   -> gbt_classifier / class_weight
```

- [x] **Step 4: 运行测试确认 GREEN**

Run: `PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_model_builder.py -q`

Expected: PASS；四个候选训练、共享特征阶段、训练权重和测试集隔离测试全部通过。

- [x] **Step 5: 记录接口与提交边界**

在 S3 日志记录候选配置、共享预处理原因、测试集单次评估边界、类别不平衡对比依据与适用边界（权重不改变数据分布；加权候选可能提高少数类召回但会影响概率校准，必须与验证集阈值一并解释），以及 RED→GREEN 输出；请求当次提交授权，建议提交信息为 `feat: add deterministic lr and gbt model comparison`。

### Task 6: 模型产物、元数据与重载验证

**Files:**
- Create: `src/credit_default/model_artifacts.py`
- Create: `tests/test_model_artifacts.py`

**Interfaces:**
- Consumes: `ModelComparisonResult`、`BinaryMetrics`、`AppConfig`、`PipelineModel`。
- Produces: `PIPELINE_DIRNAME = "pipeline_model"`、`METADATA_FILENAME = "metadata.json"`、`MODEL_COMPARISON_TABLE = "model_comparison"`。
- Produces: `REQUIRED_METADATA_KEYS`，至少包含 `model_version`、`model_name`、`model_type`、`imbalance_strategy`、`feature_columns`、`label_column`、`decision_threshold`、`utilization_cap`、`debt_ratio_cap`、`spark_version`、`trained_at`、`train_count`、`validation_count`、`test_count`、`positive_rate`、`training_config`、`validation_metrics`、`test_metrics`、`candidate_validation`。
- Produces: `build_model_metadata(result: ModelComparisonResult, *, config: AppConfig, spark_version: str, trained_at: str, train_count: int, validation_count: int, test_count: int, positive_rate: float) -> dict[str, object]`。
- Produces: `write_model_artifacts(pipeline: PipelineModel, metadata: Mapping[str, object], output_dir: Path) -> dict[str, str]`，返回包含 `model_dir` 与 `metadata_path` 的路径映射。
- Produces: `verify_reloaded_pipeline(pipeline: PipelineModel, output_dir: Path, evaluation_df: DataFrame, *, decision_threshold: float, probability_tolerance: float = 1e-6) -> dict[str, object]`。
- Produces: `MODEL_COMPARISON_COLUMNS` 与 `MODEL_COMPARISON_SCHEMA`，列顺序固定为 `model_version`、`model_name`、`evaluation_split`、`model_type`、`imbalance_strategy`、`decision_threshold`、`auc`、`ks`、`accuracy`、`precision`、`recall`、`f1`、`tp`、`fp`、`tn`、`fn`、`is_best`、`spark_version`、`trained_at`。
- Produces: `comparison_records(result: ModelComparisonResult, *, config: AppConfig, spark_version: str, trained_at: str) -> list[dict[str, object]]`，固定返回 5 条记录：4 条验证集候选和 1 条最佳模型测试集记录；`is_best` 为整数 `0/1`。

- [x] **Step 1: 写模型产物与元数据失败测试**

在 `tests/test_model_artifacts.py` 中至少写以下测试：

```python
def test_metadata_contains_required_fields_without_secrets(spark, trained_result, config_with_secret):
    metadata = build_model_metadata(
        trained_result, config=config_with_secret, spark_version=spark.version,
        trained_at="2026-12-15T08:00:00+00:00",
        train_count=100, validation_count=20, test_count=20, positive_rate=0.08,
    )
    assert REQUIRED_METADATA_KEYS <= set(metadata)
    assert "row_id" not in metadata["feature_columns"]
    assert "SeriousDlqin2yrs" not in metadata["feature_columns"]
    assert "s3-secret" not in json.dumps(metadata)


def test_reloaded_pipeline_matches_original_predictions(spark, trained_result, test_df, config_with_secret, tmp_path):
    metadata = build_model_metadata(
        trained_result, config=config_with_secret, spark_version=spark.version,
        trained_at="2026-12-15T08:00:00+00:00",
        train_count=100, validation_count=20, test_count=test_df.count(),
        positive_rate=0.08,
    )
    write_model_artifacts(trained_result.best_pipeline, metadata, tmp_path)
    verification = verify_reloaded_pipeline(
        trained_result.best_pipeline, tmp_path, test_df,
        decision_threshold=metadata["decision_threshold"],
    )
    assert verification["compared_count"] == test_df.count()
    assert verification["max_probability_diff"] <= 1e-6
    assert verification["default_prediction_mismatches"] == 0
    assert verification["threshold_prediction_mismatches"] == 0
```

另写测试：`write_model_artifacts()` 重复写入同一目录成功；元数据缺少必需键、特征列表包含 `row_id` 或标签时抛出 `ValueError`；`comparison_records()` 返回 5 条记录且只有最佳模型的验证/测试两条记录 `is_best == 1`；最佳模型测试记录的指标和阈值与 `result.test_metrics` 一致。

- [x] **Step 2: 运行测试确认 RED**

Run: `PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_model_artifacts.py -q`

Expected: FAIL，原因是 `credit_default.model_artifacts` 尚不存在。

- [x] **Step 3: 实现保存、元数据和重载核对**

`build_model_metadata()` 把 `utilization_cap` 和 `debt_ratio_cap` 写到顶层，并手工组装 `training_config`，只包含 `app_env`、`spark_master`、`split`（转为 dict）和 `ModelConfig` 全部字段（含两个截断上限；`Path` 转为字符串），禁止序列化整个 `AppConfig` 或 `MySQLConfig`。`candidate_validation` 以候选名为键保存验证指标字典；`positive_rate` 表示训练集正类比例。`MODEL_COMPARISON_SCHEMA` 与 DDL 对齐：字符串列用 `StringType`，指标列用 `DoubleType`，`tp/fp/tn/fn` 用 `LongType`，`is_best` 用 `IntegerType`。

`write_model_artifacts()` 先校验必需键和特征泄漏，再创建 `output_dir`，删除旧的 `pipeline_model/` 后保存 Pipeline，最后写入 UTF-8、稳定缩进的 `metadata.json`。`verify_reloaded_pipeline()` 使用 `PipelineModel.load()` 重载模型，通过 `row_id` 连接原模型和重载模型在 `evaluation_df` 上的输出，比较正类概率、默认分类结果和按 `decision_threshold` 生成的分类结果；任何数量不一致、概率差超过 `probability_tolerance` 或分类不一致都抛出 `RuntimeError`。成功时返回 `compared_count`、`max_probability_diff`、`default_prediction_mismatches`、`threshold_prediction_mismatches`。

- [x] **Step 4: 运行测试确认 GREEN**

Run: `PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_model_artifacts.py -q`

Expected: PASS。

- [x] **Step 5: 记录接口与提交边界**

在 S3 日志记录模型目录、元数据字段、重载核对阈值和测试输出；请求当次提交授权，建议提交信息为 `feat: save and verify model artifacts`。

### Task 7: 训练入口与 MySQL 模型对比表

**Files:**
- Create: `jobs/train_model.py`
- Modify: `sql/schema.sql`
- Modify: `scripts/init_mysql.sh`
- Modify: `tests/test_mysql_scripts.sh`
- Create: `tests/test_train_model.py`
- Create: `tests/integration/test_s3_model.py`

**Interfaces:**
- Consumes: `load_config()`、`credit_default.splitting.SplitFrames`、`credit_default.splitting.SPLIT_COLUMN`、`train_and_compare()`、`build_model_metadata()`、`write_model_artifacts()`、`verify_reloaded_pipeline()`、`comparison_records()`、`mysql_io.write_dataframe()`、`mysql_io.read_table()`。
- Produces: `load_cleaned_splits(spark: SparkSession, cleaned_path: str) -> SplitFrames`，读取持久化 `dataset_split`，返回 `train`、`validation`、`test` 三个视图；缺少必需列、`dataset_split` 出现 NULL 或非法值、任一分区为空、`row_id` 为 NULL 或不唯一时抛出 `ValueError`。
- Produces: `run_training(spark: SparkSession, config: AppConfig, *, output_dir: Path | None = None, summary_path: Path = Path("reports/s3/model_summary.json")) -> dict[str, object]`。
- MySQL 新增表固定为 `model_comparison`，列与 `MODEL_COMPARISON_COLUMNS` 一致，主键为 `(model_name, evaluation_split)`。

- [x] **Step 1: 写训练入口和数据库契约失败测试**

在 `tests/test_train_model.py` 中覆盖：

```python
def test_load_cleaned_splits_uses_persisted_split_only(spark, tmp_path):
    splits = load_cleaned_splits(spark, tmp_path.as_uri())
    assert splits.train.count() == 2
    assert splits.validation.count() == 1
    assert splits.test.count() == 1


def test_load_cleaned_splits_rejects_duplicate_row_id(spark, tmp_path):
    with pytest.raises(ValueError, match="row_id"):
        load_cleaned_splits(spark, duplicate_path.as_uri())
```

再覆盖缺失必需列、空分区、非法 `dataset_split` 值。在 `tests/test_mysql_scripts.sh` 中把 `model_comparison` 加入必需 DDL 列表，并把 `init_mysql.sh` 必须校验的表数量更新为 6。

- [x] **Step 2: 运行测试确认 RED**

Run: `PYTHONPATH=src PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_train_model.py -q`

Run: `bash tests/test_mysql_scripts.sh`

Expected: 两者均 FAIL，原因是训练入口、训练测试或 `model_comparison` DDL/校验尚不存在。

- [x] **Step 3: 增加 MySQL 表并实现训练作业**

在 `sql/schema.sql` 增加：

```sql
CREATE TABLE IF NOT EXISTS model_comparison (
  model_version VARCHAR(64) NOT NULL,
  model_name VARCHAR(64) NOT NULL,
  evaluation_split VARCHAR(16) NOT NULL,
  model_type VARCHAR(32) NOT NULL,
  imbalance_strategy VARCHAR(32) NOT NULL,
  decision_threshold DOUBLE NOT NULL,
  auc DOUBLE NOT NULL,
  ks DOUBLE NOT NULL,
  accuracy DOUBLE NOT NULL,
  precision DOUBLE NOT NULL,
  recall DOUBLE NOT NULL,
  f1 DOUBLE NOT NULL,
  tp BIGINT NOT NULL,
  fp BIGINT NOT NULL,
  tn BIGINT NOT NULL,
  fn BIGINT NOT NULL,
  is_best TINYINT NOT NULL,
  spark_version VARCHAR(32) NOT NULL,
  trained_at VARCHAR(40) NOT NULL,
  PRIMARY KEY (model_name, evaluation_split)
);
```

在 `scripts/init_mysql.sh` 的必需表列表中增加 `model_comparison`，并把完成提示改为 6 张表。

`jobs/train_model.py` 的 `run_training()` 固定执行：

1. 从 `config.cleaned_data_path` 读取清洗 Parquet，不读取原始 CSV 或 `cs-test.csv`。
2. 校验持久化列包含 `RAW_COLUMNS`、`CLEANING_FLAG_COLUMNS` 和 `SPLIT_COLUMN`，拒绝 NULL/非法 `dataset_split`，并按 `dataset_split` 取得三个分区。
3. 统计三个分区的行数和训练集正类比例，调用 `train_and_compare(train, validation, test, config.model)`。
4. 用当前 UTC 时间和 `spark.version` 调用 `build_model_metadata()`，写入 `output_dir or config.model.output_dir`。
5. 调用 `verify_reloaded_pipeline()` 对内部测试集核对概率和分类一致性；该步骤只比较预测一致性，不重新计算或选择模型指标，也不参与调参。
6. 用 `spark.createDataFrame(records, schema=MODEL_COMPARISON_SCHEMA)` 组装 `model_comparison`，调用 `write_dataframe(..., "model_comparison", "overwrite", config.mysql)`。
7. 用 `read_table()` 回读，核对总行数为 5、最佳模型的测试集记录存在且 `auc/ks/recall/f1/threshold` 与内存结果在 `1e-12` 内一致。
8. 确保摘要父目录存在并写入 `reports/s3/model_summary.json`，内容至少包含 `model_version`、`best_model_name`、`model_type`、`imbalance_strategy`、`decision_threshold`、`train_count`、`validation_count`、`test_count`、`positive_rate`、`candidate_validation`、`validation_metrics`、`test_metrics`、`reload_verification`、`mysql_readback_count`、`model_dir`；不得包含 MySQL 密码。

`tests/integration/test_s3_model.py` 只在 `RUN_MYSQL_INTEGRATION=1` 时运行，使用真实 `configs/local.yaml`、临时模型输出目录和临时摘要路径（避免覆盖 `reports/s3/model_summary.json`）调用 `run_training()`，验证 `pipeline_model/`、`metadata.json`、5 行 MySQL 记录和重载结果。

- [x] **Step 4: 运行测试确认 GREEN**

Run: `PYTHONPATH=src PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_train_model.py -q`

Run: `bash tests/test_mysql_scripts.sh`

Run: `bash scripts/init_mysql.sh`

Run: `RUN_MYSQL_INTEGRATION=1 PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/integration/test_s3_model.py -q`

Expected: 全部 PASS，退出码 0，且 `model_comparison` 表已由正式初始化脚本创建。

- [x] **Step 5: 记录接口与提交边界**

在 S3 日志记录训练入口、MySQL 表结构、回读验证和实际测试输出；请求当次提交授权，建议提交信息为 `feat: add s3 training job and model metrics table`。

### Task 8: 运行脚本、真实训练、证据与报告交接

**Files:**
- Create: `scripts/run_train.sh`
- Create: `tests/test_train_script.sh`
- Create after real runs: `reports/s3/model_summary.json`
- Create after real runs: `reports/s3/evidence/README.md`
- Create after real runs: `reports/s3/experiment-report-outline.md`
- Modify during execution: `docs/dev-log/2026-12-15-S3-modeling-comparison.md`
- Modify at session end: `docs/dev-log/INDEX.md`、`docs/PROJECT_STATE.md`

**Interfaces:**
- Produces: `scripts/run_train.sh [configs/local.yaml|configs/yarn.yaml]`，复用 `init_mysql.sh`、`bootstrap_jdbc.sh`、`package_src.sh`、`spark-submit` 流程。
- Produces: 可复现的本地/YARN 训练日志、MySQL 回读证据、模型目录/元数据/重载验证证据和 S3 报告提纲。

- [x] **Step 1: 写运行脚本契约测试**

创建 `tests/test_train_script.sh`，断言 `scripts/run_train.sh` 存在且可通过 `bash -n`；脚本包含 `init_mysql.sh`、`bootstrap_jdbc.sh`、`package_src.sh`、`spark-submit`、`jobs/train_model.py`；设置 `PYSPARK_PYTHON` 和 `PYSPARK_DRIVER_PYTHON`；不出现 `set -x`、明文 `MYSQL_PASSWORD` 输出或 `mysql -p` 形式。

- [x] **Step 2: 运行脚本测试确认 RED**

Run: `bash tests/test_train_script.sh`

Expected: FAIL，原因是 `scripts/run_train.sh` 尚不存在。

- [x] **Step 3: 实现 `scripts/run_train.sh`**

仿照 `scripts/run_batch_eda.sh`，脚本固定执行：

```text
加载 .env -> 校验配置文件 -> init_mysql.sh -> bootstrap_jdbc.sh
-> package_src.sh -> 解析 spark_master -> spark-submit jobs/train_model.py --config <config>
```

使用 `--name s3-model-training`，加载固定 JDBC JAR，设置 `CREDIT_DEFAULT_PROJECT_ROOT`、`PYTHONPATH`、`PYSPARK_PYTHON` 和 `PYSPARK_DRIVER_PYTHON`，最后 `chmod +x scripts/run_train.sh`。

- [x] **Step 4: 运行脚本测试确认 GREEN**

Run: `bash tests/test_train_script.sh && bash -n scripts/*.sh`

Expected: PASS，退出码 0。

- [x] **Step 5: 执行完整测试与集群状态检查**

Run: `PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q`

Run: `bash scripts/cluster.sh status`

Expected: pytest 全部通过；HDFS、YARN、ZooKeeper、Kafka、MySQL 五项健康检查均为 OK。若服务未启动，先由用户按项目流程启动；不得编造健康状态。

- [x] **Step 6: 本地真实训练并采集证据**

Run: `bash scripts/run_train.sh configs/local.yaml`

Expected: 退出码 0；输入应为 S2 固定清洗数据 `train=104610`、`validation=22454`、`test=22327`（以实际清洗 Parquet 的确定性分组计数为准；当前 S2 基线为 `train=104610`、`validation=22454`、`test=22327`）；生成 `models/best_pipeline_model/pipeline_model/` 与 `metadata.json`；MySQL `model_comparison` 5 行；4 个候选在验证集完成比较；重载概率最大差异 `<= 1e-6` 且分类不一致数为 0。

将完整命令、退出码、候选验证指标、最佳模型、测试集指标、模型文件清单、MySQL 回读结果和重载验证结果保存到 `reports/s3/evidence/` 对应文本日志。不得在日志中打印 `.env` 或密码。

- [x] **Step 7: YARN 真实训练验证**

Run: `bash scripts/run_train.sh configs/yarn.yaml`

Expected: 退出码 0；从 HDFS 读取清洗 Parquet；YARN Application 状态为 `FINISHED / SUCCEEDED`；MySQL 回读仍为 5 行；模型产物和重载验证成功。记录 Application ID、最终状态和关键计数；明确 Application ID、时间戳和运行时长属于可变化标识。

- [x] **Step 8: 生成 S3 证据索引与报告提纲**

按 `原实验报告写作规范（文件已删除）` 在 `reports/s3/evidence/README.md` 记录：日期、Git commit、配置、输入基准、各证据文件、可复现数字、不可逐字复现项、已执行项和已知限制。至少保存环境、集群、测试、本地训练、MySQL/JDBC、重载验证、YARN 训练、模型产物和 `git diff --check` 证据。最终截图只能在代码稳定并完成最终重跑后从真实日志/产物生成，不得伪造。

在 `reports/s3/experiment-report-outline.md` 编写 S3 正式报告提纲，单列“类别不平衡策略依据与适用边界”，说明未加权/类别权重对比、阈值选择取舍、概率校准风险以及权重不进入验证/测试/推理的约束；正式实验报告留到 S3 用户验收后完成。

- [x] **Step 9: 更新阶段文档并停在工作区**

在唯一 S3 开发日志补齐接口 before/after、AI 协助内容、人工验证方式、失败与修复、证据路径和实际命令输出。将 `docs/dev-log/INDEX.md` 的 S3 行更新为“待验收”，并更新 `docs/PROJECT_STATE.md` 当前阶段和下一步；S3 不得自行标记“已完成”，等待用户验收。

Run: `git diff --check`

Expected: 无输出，退出码 0。

向用户报告拟提交文件、提交信息和全部验证结果，等待当次提交授权；不得自行执行 `git commit`。

## 验收标准

- [x] 特征 Pipeline 包含共享清洗、7 类派生特征/截断、训练集拟合的 `Imputer`、`VectorAssembler` 和 `StandardScaler`，且 `row_id` 与标签不在模型特征中。
- [x] LR 与 GBT 各有未加权和类别加权候选，四个候选共用完全相同的特征阶段，权重只在训练集计算和使用。
- [x] 类别不平衡策略的训练依据、对比结果和适用边界（含概率校准与阈值解释）已在 S3 日志和报告提纲中说明。
- [x] 阈值选择只使用验证集并满足 `validation_min_recall=0.60`；最佳模型只按验证集 AUC/F1/Precision 排序；内部测试集只在选择后评估一次。
- [x] 指标包含 AUC、KS、Accuracy、Precision、Recall、F1 和 TP/FP/TN/FN；固定样例和边界测试覆盖并列分数、阈值边界和零分母。
- [x] 保存完整 `PipelineModel` 和 `metadata.json`；元数据包含模型版本、模型类型、不平衡策略、特征列、标签列、阈值、Spark 版本、训练时间、分区计数、正类比例、训练配置、验证/测试指标和候选对比。
- [x] `PipelineModel` 重载后概率最大绝对误差 `<= 1e-6`，默认分类与阈值分类结果完全一致。
- [x] `model_comparison` 写入 5 行（4 个验证候选 + 1 个最佳测试结果），Spark JDBC 回读核对通过。
- [x] 本地 `local[2]` 和 Spark on YARN 均完成真实训练，完整 pytest、Shell 契约、集群健康检查和 `git diff --check` 通过。
- [x] S3 证据索引、模型摘要和报告提纲来自实际运行；没有密码、原始数据、JDBC JAR 或大模型产物进入 Git。
- [x] S3 已于 2026-12-15 经用户验收完成；实现提交为 `320819a`；开发日志已冻结。
