# S1 数据与 Schema 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 为 Give Me Some Credit 数据建立可复现的显式 Schema、路径配置、数据质量画像、无泄漏数据划分和第一批 pytest 测试。

**Architecture:** `config.py` 负责本地与 YARN 资源路径及划分参数；`schemas.py` 固定 CSV 字段和类型；`data.py` 只负责按 Schema 读取；`quality.py` 只统计、不修改数据；`splitting.py` 使用带种子的稳定哈希划分数据。命令行画像任务消费这些模块并输出可审计 JSON，不进入清洗、EDA、建模或流处理。

**Tech Stack:** Python 3.11、PySpark 3.5.1、pytest 8.3.5、PyYAML 6.x

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

**执行状态：** 任务 1—7 已完成实现和验证；用户于 2026-12-13 明确验收，阶段状态为 `已完成`；2026-12-14 已通过 fast-forward 合并到 `main`。
**文档状态：** 已冻结（2026-12-19 统一归档；历史执行计划）。

## Global Constraints

- 本计划只推进 S1；不实现清洗、EDA、特征工程、模型、Kafka、MySQL 或 Dashboard。
- CSV 必须使用显式 Schema，禁止依赖 Spark 类型推断。
- 本地路径必须解析为 `file://` URI；YARN 配置中的 `hdfs://` URI 必须原样保留。
- 本地 `.env` 不得提交 Git，配置样例不得包含真实密码。
- 监督评估只使用训练集内部划分；`cs-test.csv` 标签全部为空，只用于后续模拟流。
- 固定随机种子为 `42`，训练/验证/测试比例为 `0.70/0.15/0.15`。
- 划分采用 `xxhash64(row_id, seed)` 的稳定哈希桶，不把 `row_id` 或标签作为模型特征。
- 所有测试和画像任务使用项目 `.venv/bin/python`。
- 每个任务先写失败测试，观察预期 RED，再写最小实现并验证 GREEN。

## Review Focus

- Spark 默认文件系统可能指向 HDFS：本地裸路径会被误判为 HDFS；配置加载器必须输出 `file://` URI，并有测试固定该行为。
- 原始 CSV 首列表头为空：读取器必须依靠显式 Schema 跳过表头并把首列命名为 `row_id`，不能产生 `_c0`。
- 测试集标签列为空：标签字段必须可空；`require_label=False` 必须允许全部为空，`require_label=True` 必须拒绝空标签或非 0/1 标签。
- 重复记录不能以 `row_id` 参与判定：质量画像必须在排除 `row_id` 后统计重复副本。
- 数据泄漏：训练、验证、测试必须互斥且覆盖全部训练数据；标签字段不得出现在 `FEATURE_COLUMNS` 中。

---

### Task 1: 测试基础与显式 Schema

**Files:**
- Create: `pytest.ini`
- Create: `tests/conftest.py`
- Create: `tests/test_schemas.py`
- Create: `src/credit_default/schemas.py`
- Modify: none

**Interfaces:**
- Consumes: PySpark 3.5.1。
- Produces: `RAW_CSV_SCHEMA: StructType`、`RAW_COLUMNS: tuple[str, ...]`、`FEATURE_COLUMNS: tuple[str, ...]`、`ID_COLUMN = "row_id"`、`LABEL_COLUMN = "SeriousDlqin2yrs"`。

- [x] **Step 1: 建立 pytest 路径与本地 Spark fixture**

`pytest.ini` 使用 `pythonpath = src`、`testpaths = tests`。`tests/conftest.py` 提供 `spark` fixture，使用 `local[2]`、关闭 UI、设置 `spark.sql.shuffle.partitions=2`，测试结束后停止会话。

- [x] **Step 2: 写 Schema 失败测试**

`tests/test_schemas.py` 至少包含：

```python
def test_raw_csv_schema_has_exact_fields_and_types():
    expected = [
        ("row_id", IntegerType()),
        ("SeriousDlqin2yrs", IntegerType()),
        ("RevolvingUtilizationOfUnsecuredLines", DoubleType()),
        ("age", IntegerType()),
        ("NumberOfTime30-59DaysPastDueNotWorse", IntegerType()),
        ("DebtRatio", DoubleType()),
        ("MonthlyIncome", DoubleType()),
        ("NumberOfOpenCreditLinesAndLoans", IntegerType()),
        ("NumberOfTimes90DaysLate", IntegerType()),
        ("NumberRealEstateLoansOrLines", IntegerType()),
        ("NumberOfTime60-89DaysPastDueNotWorse", IntegerType()),
        ("NumberOfDependents", IntegerType()),
    ]

def test_feature_columns_exclude_identifier_and_label():
    assert ID_COLUMN not in FEATURE_COLUMNS
    assert LABEL_COLUMN not in FEATURE_COLUMNS
```

- [x] **Step 3: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_schemas.py -q`
Expected: FAIL，原因是 `credit_default.schemas` 尚不存在。

- [x] **Step 4: 实现最小 Schema 模块**

在 `src/credit_default/schemas.py` 定义上述常量；`FEATURE_COLUMNS` 为除 `row_id` 和标签外的 10 个字段。

- [x] **Step 5: 运行测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_schemas.py -q`
Expected: PASS。

- [x] **Step 6: 提交**

```bash
git add pytest.ini tests/conftest.py tests/test_schemas.py src/credit_default/schemas.py
git commit -m "feat: define explicit credit default schema"
```

### Task 2: 配置模型、本地/YARN 路径与覆盖规则

**Files:**
- Create: `configs/local.yaml`
- Create: `configs/yarn.yaml`
- Create: `src/credit_default/config.py`
- Create: `tests/test_config.py`
- Modify: `requirements.txt`
- Modify: `requirements.lock.txt`

**Interfaces:**
- Consumes: `configs/{APP_ENV}.yaml`、可选 `.env`、进程环境变量。
- Produces:

```python
@dataclass(frozen=True)
class SplitConfig:
    seed: int
    train_ratio: float
    validation_ratio: float
    test_ratio: float

@dataclass(frozen=True)
class AppConfig:
    app_env: str
    project_root: Path
    spark_master: str
    raw_training_path: str
    raw_test_path: str
    cleaned_data_path: str
    replay_data_path: str
    split: SplitConfig

def load_config(
    env_file: str | Path | None = None,
    config_path: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> AppConfig
```

- [x] **Step 1: 安装并声明 YAML 依赖**

将 `PyYAML==6.0.2` 写入 `requirements.txt` 并安装到 `.venv`；重新生成 `requirements.lock.txt`，只允许新增/更新与 PyYAML 直接相关的锁定项。

- [x] **Step 2: 写配置文件与加载器失败测试**

`tests/test_config.py` 至少覆盖：

```python
def test_local_config_returns_file_uris_for_relative_paths(...)
def test_yarn_config_preserves_hdfs_uris(...)
def test_environment_overrides_config_values(tmp_path)
def test_invalid_split_ratios_raise_value_error(tmp_path)
def test_missing_config_file_raises_file_not_found(tmp_path)
```

本地配置断言路径以 `file://` 开头且为绝对 URI；YARN 配置断言 `hdfs://localhost:9000/` 前缀保持不变。

- [x] **Step 3: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_config.py -q`
Expected: FAIL，原因是 `credit_default.config` 尚不存在。

- [x] **Step 4: 创建 YAML 配置**

`configs/local.yaml` 使用相对数据路径和 `spark.master: local[2]`；`configs/yarn.yaml` 使用 HDFS 训练/测试/输出路径和 `spark.master: yarn`。训练集固定为 `cs-training.csv`，测试集固定为 `cs-test.csv`，划分参数固定为 `42` 和 `0.70/0.15/0.15`。

- [x] **Step 5: 实现最小配置加载器**

加载顺序为 YAML、可选 `.env`、显式 `environ`。支持覆盖 `APP_ENV`、`SPARK_MASTER`、`RAW_TRAINING_PATH`、`RAW_TEST_PATH`、`CLEAN_DATA_PATH`、`REPLAY_DATA_PATH`、`SPLIT_SEED`、`TRAIN_RATIO`、`VALIDATION_RATIO`、`TEST_RATIO`。相对资源路径按项目根目录解析并转为 `file://` URI；带 scheme 的 URI 原样保留；比例非正或总和不为 1 时抛出 `ValueError`。

- [x] **Step 6: 运行测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_config.py -q`
Expected: PASS。

- [x] **Step 7: 提交**

```bash
git add configs/local.yaml configs/yarn.yaml src/credit_default/config.py tests/test_config.py requirements.txt requirements.lock.txt
git commit -m "feat: add environment-aware data configuration"
```

### Task 3: 显式 Schema CSV 读取器

**Files:**
- Create: `src/credit_default/data.py`
- Create: `tests/test_data.py`
- Modify: none

**Interfaces:**
- Consumes: `SparkSession`、资源路径字符串、`RAW_CSV_SCHEMA`。
- Produces: `read_raw_csv(spark: SparkSession, path: str, *, require_label: bool) -> DataFrame`。

- [x] **Step 1: 写读取器失败测试**

`tests/test_data.py` 使用 `tmp_path` 写出带空首列表头的训练/测试样例行，至少断言：

```python
def test_reader_uses_explicit_schema_and_names_blank_first_header_as_row_id(spark, tmp_path)
def test_reader_allows_null_labels_when_label_is_not_required(spark, tmp_path)
def test_reader_rejects_null_or_invalid_labels_when_label_is_required(spark, tmp_path)
```

- [x] **Step 2: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_data.py -q`
Expected: FAIL，原因是 `credit_default.data` 尚不存在。

- [x] **Step 3: 实现最小读取器**

使用 `header=True`、`mode=FAILFAST` 和 `RAW_CSV_SCHEMA` 读取；`require_label=True` 时，如果标签为空或不在 `{0, 1}` 中则抛出 `ValueError`。读取器只返回 DataFrame，不删除行、不填补缺失值、不改变数据。

- [x] **Step 4: 运行测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_data.py -q`
Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add src/credit_default/data.py tests/test_data.py
git commit -m "feat: read raw credit data with explicit schema"
```

### Task 4: 只读数据质量画像

**Files:**
- Create: `src/credit_default/quality.py`
- Create: `tests/test_quality.py`
- Modify: none

**Interfaces:**
- Consumes: 已按 `RAW_CSV_SCHEMA` 读取的训练或测试 DataFrame。
- Produces:

```python
@dataclass(frozen=True)
class DataQualityReport:
    row_count: int
    distinct_row_id_count: int
    duplicate_row_count: int
    null_counts: dict[str, int]
    label_counts: dict[str, int]
    invalid_label_count: int
    age_out_of_range_count: int
    nonpositive_monthly_income_count: int
    negative_revolving_utilization_count: int
    special_past_due_code_count: int

    def to_dict(self) -> dict[str, object]

def profile_dataframe(df: DataFrame) -> DataQualityReport
```

- [x] **Step 1: 写画像失败测试**

`tests/test_quality.py` 构造包含重复业务行、空收入、空标签、非法标签、年龄异常、负利用率和 96/98 特殊编码的小 DataFrame，断言每类计数准确，并断言重复统计排除 `row_id`。

- [x] **Step 2: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_quality.py -q`
Expected: FAIL，原因是 `credit_default.quality` 尚不存在。

- [x] **Step 3: 实现最小画像函数**

一次聚合完成行数、唯一 `row_id` 数、空值、标签分布和各项异常计数；重复副本按除 `row_id` 外的字段分组后计算 `sum(count - 1)`。该函数不修改输入 DataFrame。

- [x] **Step 4: 运行测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_quality.py -q`
Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add src/credit_default/quality.py tests/test_quality.py
git commit -m "feat: profile raw data without mutation"
```

### Task 5: 稳定、无泄漏的数据划分

**Files:**
- Create: `src/credit_default/splitting.py`
- Create: `tests/test_splitting.py`
- Modify: none

**Interfaces:**
- Consumes: 训练 DataFrame、`SplitConfig`。
- Produces:

```python
SPLIT_COLUMN = "dataset_split"

@dataclass(frozen=True)
class SplitFrames:
    train: DataFrame
    validation: DataFrame
    test: DataFrame

def assign_dataset_split(df: DataFrame, split: SplitConfig) -> DataFrame
def split_dataframe(df: DataFrame, split: SplitConfig) -> SplitFrames
```

- [x] **Step 1: 写划分失败测试**

`tests/test_splitting.py` 至少断言：相同种子重复执行得到相同 `row_id -> dataset_split` 映射；三个划分的 `row_id` 互斥且并集等于输入；比例为 70/15/15 且误差不超过 1 个百分点；换种子后至少一条记录改变；`LABEL_COLUMN` 不在 `FEATURE_COLUMNS` 中。

- [x] **Step 2: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_splitting.py -q`
Expected: FAIL，原因是 `credit_default.splitting` 尚不存在。

- [x] **Step 3: 实现最小稳定哈希划分**

`bucket = pmod(xxhash64(row_id, seed), 10000)`；前 `7000` 为 `train`，后 `1500` 为 `validation`，其余为 `test`。阈值由 `SplitConfig` 计算并校验。

- [x] **Step 4: 运行测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_splitting.py -q`
Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add src/credit_default/splitting.py tests/test_splitting.py
git commit -m "feat: add deterministic leakage-safe data split"
```

### Task 6: 可复现画像报告任务

**Files:**
- Create: `src/credit_default/reporting.py`
- Create: `jobs/s1_profile_data.py`
- Create: `scripts/run_s1_profile.sh`
- Create: `tests/test_reporting.py`
- Modify: none

**Interfaces:**
- Consumes: 训练 DataFrame、测试 DataFrame、`SplitConfig`、配置路径和输出路径。
- Produces: `build_s1_report(train_df, test_df, split_config) -> dict[str, object]`；JSON 报告文件。

- [x] **Step 1: 写报告聚合失败测试**

`tests/test_reporting.py` 使用小型训练/测试 DataFrame，断言报告包含 `schema`、`training`、`testing`、`split` 四部分；训练部分包含质量画像，测试部分明确 `label_absent_by_design=True`，划分部分包含三个 split 的行数和正例率。

- [x] **Step 2: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_reporting.py -q`
Expected: FAIL，原因是 `credit_default.reporting` 尚不存在。

- [x] **Step 3: 实现最小报告聚合**

报告只汇总只读统计，不写出数据、不生成清洗结果。JSON 使用 UTF-8、缩进 2 和稳定键顺序。

- [x] **Step 4: 实现命令行入口与运行脚本**

`jobs/s1_profile_data.py` 接受 `--config` 和 `--output`，创建 SparkSession，读取训练/测试 CSV，生成报告并写 JSON。`scripts/run_s1_profile.sh` 加载 `.env`、设置 `PYTHONPATH=src`，调用 `spark-submit`。

- [x] **Step 5: 运行测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_reporting.py -q`
Expected: PASS。

- [x] **Step 6: 提交**

```bash
git add src/credit_default/reporting.py jobs/s1_profile_data.py scripts/run_s1_profile.sh tests/test_reporting.py
git commit -m "feat: add reproducible s1 data profile report"
```

### Task 7: 真实数据验收、文档与阶段交接

**Files:**
- Create: `docs/data/credit-default-data.md`
- Create: `tests/integration/test_real_data.py`
- Create: `reports/s1/data_profile.json`
- Create: `docs/dev-log/2026-12-13-S1-data-schema.md`
- Modify: `docs/dev-log/2026-12-12-S0-foundation.md`
- Modify: `docs/dev-log/INDEX.md`
- Modify: `docs/PROJECT_STATE.md`
- Modify: `docs/BACKLOG.md`
- Modify: `docs/superpowers/plans/INDEX.md`
- Modify: `docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`

**Interfaces:**
- Consumes: 前六个任务的模块和真实 CSV。
- Produces: 真实数据证据、字段字典、唯一 S1 日志；用户验收后更新为 `已完成` 状态。

- [x] **Step 1: 写真实数据集成测试**

`tests/integration/test_real_data.py` 断言训练集 150000 行、测试集 101503 行；训练标签正例 10026；测试标签全空；`row_id` 唯一；显式 Schema 可读取；稳定哈希划分结果与当前真实数据一致且三个划分正例率均在总体正例率 `0.06684` 的 `0.001` 范围内。

- [x] **Step 2: 运行真实数据测试确认结果**

Run: `.venv/bin/python -m pytest tests/integration/test_real_data.py -q`
Expected: PASS。若数据文件校验和与 S0 记录不一致，停止并记录真实异常，不修改测试迁就数据。

- [x] **Step 3: 生成并复核真实画像报告**

Run: `bash scripts/run_s1_profile.sh configs/local.yaml reports/s1/data_profile.json`
Expected: 生成 JSON；训练/测试行数、空值、重复副本、标签分布和划分统计可审计。

- [x] **Step 4: 编写数据说明**

`docs/data/credit-default-data.md` 记录数据来源、两个 SHA-256 校验值、12 个字段的类型和业务含义、缺失统计、异常编码、训练/验证/测试划分规则、`cs-test` 无标签限制和 S4 回放字段规则（`application_id = cs-test-{row_id}`、`event_time` 由回放虚拟时钟生成、`ingest_time` 由生产者记录）。

- [x] **Step 5: 运行完整验收命令**

Run: `.venv/bin/python -m pytest -q`
Expected: 全部 Python 测试通过。

Run: `bash tests/test_cluster_script.sh`
Expected: S0 Shell 测试继续通过。

Run: `git diff --check`
Expected: 无输出。

- [x] **Step 6: 更新阶段文档**

将 S0 日志状态改为 `已完成` 并注明用户于 2026-12-13 验收；更新 S0 计划、索引和路线图状态。创建唯一 S1 日志，记录真实数据发现、接口变化、RED→GREEN 证据和 AI 使用声明。用户验收后，将 S1 日志、`PROJECT_STATE.md` 和相关索引更新为 `已完成`，并冻结 S1 日志。

- [x] **Step 7: 提交**

```bash
git add docs/data docs/dev-log docs/PROJECT_STATE.md docs/BACKLOG.md docs/superpowers/plans reports/s1 tests/integration
git commit -m "docs: complete s1 data and schema evidence"
```

## 验收标准

- 显式 Schema 与真实 CSV 字段、类型完全一致。
- `configs/local.yaml` 与 `configs/yarn.yaml` 可在不修改业务代码的情况下切换。
- 配置加载器不会把本地相对路径误交给 HDFS。
- 数据质量画像覆盖规模、空值、重复副本、标签、年龄和已知异常编码。
- 70/15/15 划分稳定、互斥、全覆盖，且不使用测试集标签。
- 第一批 pytest 覆盖 Schema、配置、读取器、质量画像、划分和报告契约。
- 真实数据画像 JSON、数据字典和阶段日志均有实际命令证据。
- S1 未实现任何 S2 及后续阶段功能。
