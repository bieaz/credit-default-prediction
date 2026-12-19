# S2 清洗与 EDA 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 建立批流共用的信用卡申请数据清洗口径，生成可复核的 Parquet、4 类 EDA 结果、图表和 MySQL 表，并用 Spark JDBC 完成真实写入与读取验证。

**Architecture:** `cleaning.py` 用 `SQLTransformer` 兼容 SQL 完成逐行清洗，并在批处理入口中执行确定性去重；`eda.py` 只消费带 `dataset_split` 的清洗数据且只统计 `train` 分区；`eda_reporting.py` 将小型聚合表转成 JSON 和 PNG；`mysql_io.py` 统一 JDBC 参数、写入与读取。`jobs/batch_eda.py` 串联读取、清洗、划分、Parquet、EDA、MySQL，运行脚本负责 MySQL 初始化、JDBC 驱动、源码打包和 `spark-submit`。

**Tech Stack:** Python 3.11、PySpark 3.5.1、Spark SQL `SQLTransformer`、pandas 2.2.3、Matplotlib 3.9.2、MySQL 8.x、MySQL Connector/J 8.4.0、pytest 8.3.5、Hadoop/YARN 3.4.3

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

**执行状态：** 已完成（2026-12-15 用户验收；实现提交 `cee59f2`）。现行过程记录见 `docs/dev-log/2026-12-14-S2-cleaning-eda.md`。
**文档状态：** 已冻结（2026-12-19 统一归档；历史执行计划）。

> **历史计划说明：** 本计划保留批准时的任务和验收方案。文中 `reports/s2/evidence/`、截图和已删除文档引用属于历史方案，不再执行；现行规则见 `AGENTS.md` 和阶段开发日志。

## Global Constraints

- 本计划只推进 S2；不实现特征工程、模型训练、Kafka、Structured Streaming、Watermark、Dashboard 或其他 S3 及后续阶段功能。
- S2 开始时创建唯一日志 `docs/dev-log/2026-12-14-S2-cleaning-eda.md`，后续会话只修订该日志；不得创建 `session-2` 等重复日志。
- 每个阶段开发日志必须记录接口变更、AI 协助内容、人工验证方式和实际命令输出。
- 遵循“开发中留证据，开发完成后写报告”：每个任务验证后立即把命令、输出、数量、失败/修复和截图索引写入 `reports/s2/evidence/` 或 S2 日志；代码稳定后再从零重跑并采集最终报告截图。详见 `原实验报告写作规范（文件已删除）`。
- `cs-test.csv` 的标签全部为空，只能作为后续无标签回放数据，不得用于监督 EDA、训练或调参。
- 清洗默认使用显式 Schema 已保证的类型；不得依赖 Spark 类型推断。
- 完全重复记录按“排除 `row_id` 后的全部原始业务字段”识别，确定性保留最小 `row_id`。
- 年龄 `<18` 或 `>100` 保留原值并标记；`MonthlyIncome <= 0` 转为 NULL 并标记；逾期字段的 `96/98` 转为 NULL 并标记；循环授信利用率负值转为 NULL 并标记。
- 信用卡利用率和 `DebtRatio` 的极端值在 S2 保留并统计，不做任意硬截断；截断策略只能在 S3 根据训练数据决定。
- 缺失值不得在 S2 用固定常量或训练集统计量填补；统一留给 S3 的 Spark ML `Imputer`。
- `row_id` 和 `SeriousDlqin2yrs` 不得成为模型特征。
- EDA 只统计 `dataset_split == "train"`，不得接触 validation 或内部 holdout test，更不得使用 `cs-test.csv` 调参。
- 批处理清理和未来流式处理必须共用 `build_cleaning_sql()`；批次级全局去重只在批处理中执行，并在日志中明确该边界。
- MySQL 密码只能来自本地 `.env` 或进程环境；不得写入 YAML、Python 默认值、命令输出、日志、测试快照或 Git。
- JDBC JAR 固定为 `com.mysql:mysql-connector-j:8.4.0`，下载后 SHA-256 必须为 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`；JAR 不提交 Git。
- 所有 Python 命令使用项目 `.venv/bin/python`；所有正式 Spark 作业使用项目内 `.venv` 的 Python 路径。
- 先写失败测试并观察预期 RED，再写最小实现并确认 GREEN。
- AI 执行任何 `git commit` 前，必须先报告拟提交文件、提交信息和验证结果，并获得用户在当次对话中的明确授权；每项授权只对指定提交生效。

## Review Focus

- `SQLTransformer` 必须能在 `FROM __THIS__` 契约下执行，并返回原始 12 列加 4 个显式异常标记；测试由 Task 1 的 `test_build_cleaning_sql_is_sqltransformer_compatible` 固定。
- 去重不得把 `row_id` 当作业务字段，且重复记录保留最小 `row_id`；测试由 Task 1 的 `test_clean_applications_deduplicates_without_using_row_id` 固定。
- `require_label=False` 只能允许空标签，不能放行非空且非 `0/1` 的标签；测试由 Task 1 的参数化标签测试固定。
- EDA 聚合只能使用训练内部 `train` 分区，validation/test 不得改变任何计数；测试由 Task 2 的 `test_build_eda_tables_uses_train_split_only` 固定。
- JDBC 连接不得泄露密码、表名必须经过安全校验，且最终必须由 Spark JDBC 写入后重新读取并核对计数；测试与验收分别由 Task 4、Task 6 和 Task 7 固定。

## File Structure

- `src/credit_default/cleaning.py`：共享清洗 SQL、批处理清洗、标签校验和清洗前后摘要。
- `src/credit_default/eda.py`：5 张 EDA 聚合表及固定分桶规则。
- `src/credit_default/eda_reporting.py`：EDA JSON 和 4 张 PNG 的确定性输出。
- `src/credit_default/mysql_io.py`：MySQL 配置到 JDBC URL/属性、DataFrame 写入和读取。
- `src/credit_default/config.py`：扩展 `MySQLConfig` 和 `AppConfig.mysql`，保留 S1 路径与划分配置。
- `sql/schema.sql`：S2 的 5 张 MySQL EDA 表。
- `scripts/init_mysql.sh`：幂等创建数据库并应用表结构。
- `scripts/bootstrap_jdbc.sh`：幂等下载并校验固定版本 JDBC JAR。
- `scripts/package_src.sh`：为 YARN 打包 `src/credit_default`。
- `scripts/run_batch_eda.sh`：统一本地/YARN 的 S2 批处理入口。
- `jobs/batch_eda.py`：S2 编排入口，负责 Parquet、EDA、图表、MySQL 写入及回读验证。
- `tests/test_cleaning.py`、`tests/test_eda.py`、`tests/test_eda_reporting.py`、`tests/test_mysql_io.py`、`tests/test_batch_eda.py`：S2 单元测试。
- `tests/integration/test_real_s2_cleaning.py`、`tests/integration/test_s2_mysql.py`：真实数据与真实 JDBC 验收。
- `docs/dev-log/2026-12-14-S2-cleaning-eda.md`：S2 唯一开发日志。
- `原实验报告写作规范（文件已删除）`：证据采集、截图和实验报告写作指南；Task 8 必须读取并按其执行。
- `reports/s2/eda_summary.json`：可提交的 EDA 汇总证据。
- `reports/figures/s2/*.png`：本地可再生成的图表产物；是否纳入 Git 由用户验收时决定，当前 `.gitignore` 默认不提交。
- `reports/s2/evidence/`：S2 原始命令日志、证据索引和最终报告截图；由 Task 8 建立并核对。

---

### Task 1: 共享清洗 SQL 与批处理清洗

**Files:**
- Create: `src/credit_default/cleaning.py`
- Create: `tests/test_cleaning.py`
- Create: `docs/dev-log/2026-12-14-S2-cleaning-eda.md`
- Modify: `docs/dev-log/INDEX.md`

**Interfaces:**
- Consumes: `credit_default.schemas` 中的 `RAW_COLUMNS`、`ID_COLUMN`、`LABEL_COLUMN`；`credit_default.quality` 中的 `PAST_DUE_COLUMNS`、`SPECIAL_PAST_DUE_CODES`、`MIN_VALID_AGE`、`MAX_VALID_AGE`。
- Produces: `AGE_OUT_OF_RANGE_COLUMN = "age_out_of_range"`、`INVALID_MONTHLY_INCOME_COLUMN = "invalid_monthly_income"`、`INVALID_REVOLVING_UTILIZATION_COLUMN = "invalid_revolving_utilization"`、`SPECIAL_PAST_DUE_COLUMN = "has_special_past_due_code"`、`CLEANING_FLAG_COLUMNS: tuple[str, ...]`。
- Produces: `build_cleaning_sql() -> str`。
- Produces: `clean_applications(df: DataFrame, *, require_label: bool) -> DataFrame`。
- Produces: `summarize_cleaning(raw_df: DataFrame, cleaned_df: DataFrame) -> dict[str, object]`。

- [x] **Step 1: 创建 S2 唯一日志并写清洗失败测试**

开始时创建 `docs/dev-log/2026-12-14-S2-cleaning-eda.md`，状态写为“进行中”，并在 `docs/dev-log/INDEX.md` 增加 S2 行。日志先记录 S2 输入、输出、阶段边界和 AI 使用声明，不预填验收结果。

`tests/test_cleaning.py` 至少包含以下测试：

```python
def test_build_cleaning_sql_is_sqltransformer_compatible(spark, raw_frame):
    sql = build_cleaning_sql()
    assert "FROM __THIS__" in sql
    transformed = SQLTransformer(statement=sql).transform(raw_frame)
    assert transformed.columns == [*RAW_COLUMNS, *CLEANING_FLAG_COLUMNS]

def test_clean_applications_deduplicates_without_using_row_id(spark, duplicate_frame):
    cleaned = clean_applications(duplicate_frame, require_label=True)
    assert cleaned.count() == 1
    assert cleaned.first()["row_id"] == 1

def test_clean_applications_maps_invalid_values_and_preserves_extremes(spark, invalid_frame):
    row = clean_applications(invalid_frame, require_label=True).first()
    assert row[INVALID_MONTHLY_INCOME_COLUMN] is True
    assert row["MonthlyIncome"] is None
    assert row[SPECIAL_PAST_DUE_COLUMN] is True
    assert row["NumberOfTimes90DaysLate"] is None
    assert row[INVALID_REVOLVING_UTILIZATION_COLUMN] is True
    assert row["RevolvingUtilizationOfUnsecuredLines"] is None
    assert row[AGE_OUT_OF_RANGE_COLUMN] is True
    assert row["DebtRatio"] == 1000.0

@pytest.mark.parametrize("labels, require_label", [([None, 0], True), ([2, 0], True), ([2, 0], False)])
def test_clean_applications_rejects_missing_required_or_invalid_labels(
    spark, label_frame, labels, require_label
):
    with pytest.raises(ValueError, match="SeriousDlqin2yrs"):
        clean_applications(label_frame(labels), require_label=require_label)

def test_clean_applications_allows_missing_labels_when_not_required(spark, label_frame):
    cleaned = clean_applications(label_frame([None, 0]), require_label=False)
    assert cleaned.count() == 2
```

测试数据还必须覆盖：非正收入为空时不标记为“非正”、负数利用率到 NULL、3 个逾期字段中的 `96/98` 都替换为 NULL、合法利用率 `2.5` 和合法 `DebtRatio` 被保留、同一业务行 `row_id=20` 与 `row_id=10` 只保留 `10`。

`summarize_cleaning()` 测试固定以下键：

```python
{
    "raw_row_count": int,
    "cleaned_row_count": int,
    "removed_duplicate_count": int,
    "age_out_of_range_count": int,
    "invalid_monthly_income_count": int,
    "invalid_revolving_utilization_count": int,
    "special_past_due_code_row_count": int,
    "label_counts": {"0": int, "1": int},
    "cleaned_null_counts": {column: int for column in RAW_COLUMNS},
}
```

- [x] **Step 2: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_cleaning.py -q`

Expected: FAIL，原因是 `credit_default.cleaning` 尚不存在。

- [x] **Step 3: 实现共享 SQL 与批处理清洗**

`build_cleaning_sql()` 必须生成单条 `SELECT ... FROM __THIS__`，输出顺序为 `RAW_COLUMNS` 后接 `CLEANING_FLAG_COLUMNS`。字段命名为带连字符的原字段时使用反引号。固定规则如下：

```sql
CASE WHEN age < 18 OR age > 100 THEN true ELSE false END AS age_out_of_range
CASE WHEN MonthlyIncome IS NOT NULL AND MonthlyIncome <= 0
     THEN CAST(NULL AS DOUBLE) ELSE MonthlyIncome END AS MonthlyIncome
CASE WHEN MonthlyIncome IS NOT NULL AND MonthlyIncome <= 0
     THEN true ELSE false END AS invalid_monthly_income
CASE WHEN RevolvingUtilizationOfUnsecuredLines IS NOT NULL
          AND RevolvingUtilizationOfUnsecuredLines < 0
     THEN CAST(NULL AS DOUBLE) ELSE RevolvingUtilizationOfUnsecuredLines END
     AS RevolvingUtilizationOfUnsecuredLines
CASE WHEN RevolvingUtilizationOfUnsecuredLines IS NOT NULL
          AND RevolvingUtilizationOfUnsecuredLines < 0
     THEN true ELSE false END AS invalid_revolving_utilization
```

三个逾期字段分别按以下形式处理：

```sql
CASE WHEN `NumberOfTimes90DaysLate` IN (96, 98)
     THEN CAST(NULL AS INT) ELSE `NumberOfTimes90DaysLate` END
     AS `NumberOfTimes90DaysLate`
```

`has_special_past_due_code` 必须对三个清洗前逾期字段使用 `IN (96, 98)` 做 OR 判断；`DebtRatio`、非负利用率和合法收入不得截断。

`clean_applications()` 的顺序固定为：

1. 先校验标签：`require_label=True` 要求非空且仅 0/1；`require_label=False` 允许空值，但任何非空非 0/1 值仍抛 `ValueError`。
2. 使用 `Window.partitionBy(*business_columns).orderBy(F.col(ID_COLUMN).asc())` 标记重复，`business_columns = [column for column in RAW_COLUMNS if column != ID_COLUMN]`，只保留 `row_number == 1`。
3. 对去重后的数据应用 `SQLTransformer(statement=build_cleaning_sql())`。
4. 返回包含 12 个原始字段和 4 个异常标记的 DataFrame；不在此函数中增加 `dataset_split`，不改写源数据。

`summarize_cleaning()` 通过 Spark 聚合计算上述固定键；`cleaned_null_counts` 必须针对清洗后 12 个原始字段统计。

- [x] **Step 4: 运行测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_cleaning.py -q`

Expected: PASS；SQLTransformer、标签、去重和异常标记测试全部通过。

- [x] **Step 5: 更新日志接口记录并请求提交授权**

在 S2 日志记录 Task 1 的接口 before/after、批处理去重与流式只共用逐行 SQL 的边界、RED→GREEN 输出。向用户报告拟提交文件和验证结果，获得明确授权后执行：

```bash
git add src/credit_default/cleaning.py tests/test_cleaning.py docs/dev-log/2026-12-14-S2-cleaning-eda.md docs/dev-log/INDEX.md
git commit -m "feat: add shared credit data cleaning rules"
```

### Task 2: 5 张 EDA 聚合表

**Files:**
- Create: `src/credit_default/eda.py`
- Create: `tests/test_eda.py`

**Interfaces:**
- Consumes: 已带 `dataset_split` 和 Task 1 四个异常标记的清洗 DataFrame；`RAW_COLUMNS`、`ID_COLUMN`、`LABEL_COLUMN`、`SPLIT_COLUMN`。
- Produces: `EDA_TABLE_NAMES: dict[str, str]`，逻辑键到 MySQL 表的固定映射。
- Produces: `build_eda_tables(df: DataFrame) -> dict[str, DataFrame]`。
- 返回字典的键固定为 `column_profile`、`default_rate_by_utilization`、`default_rate_by_age`、`default_rate_by_delinquency`、`missing_income_analysis`。

- [x] **Step 1: 写 EDA 分桶和分区隔离失败测试**

`tests/test_eda.py` 使用包含 train/validation/test 的小型 DataFrame，至少断言：

```python
def test_build_eda_tables_uses_train_split_only(spark, assigned_eda_frame):
    tables = build_eda_tables(assigned_eda_frame)
    total = tables["default_rate_by_utilization"].agg(F.sum("row_count")).first()[0]
    assert total == 4  # 只有 4 行属于 train

def test_utilization_buckets_are_fixed_and_ordered(eda_tables):
    rows = eda_tables["default_rate_by_utilization"].orderBy("bucket_order").collect()
    assert [row["bucket"] for row in rows] == [
        "negative_invalid", "missing", "zero", "(0, 0.3)",
        "[0.3, 0.6)", "[0.6, 0.9)", "[0.9, 1.0]", "> 1.0",
    ]

def test_age_delinquency_and_income_tables_have_expected_columns(eda_tables):
    for key in (
        "default_rate_by_age",
        "default_rate_by_delinquency",
        "missing_income_analysis",
    ):
        assert eda_tables[key].columns == [
            "bucket_order", "bucket", "row_count", "default_count", "default_rate"
        ]
```

测试还必须断言：validation/test 中即使存在正例也不进入任何聚合；`default_count` 只统计标签 `1`；`default_rate = default_count / row_count` 并保留 8 位小数；`column_profile` 每个 `RAW_COLUMNS` 恰好一行且包含 `column_name`、`data_type`、`null_count`、`null_rate`、`distinct_count`、`min_value`、`max_value`。

固定分桶如下：

```text
利用率：
negative_invalid, missing, zero, (0, 0.3), [0.3, 0.6),
[0.6, 0.9), [0.9, 1.0], > 1.0

年龄：
<18, 18-25, 26-35, 36-45, 46-55, 56-65, 66-100, >100, missing

逾期严重程度：
special_code（has_special_past_due_code=true）、all_missing（三字段均为 NULL）、
none（合计 0）、1（合计 1）、2-3（合计 2—3）、4+（合计 >=4）

收入状态：
nonpositive（invalid_monthly_income=true）、missing（清洗后为 NULL 且非 nonpositive）、valid
```

- [x] **Step 2: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_eda.py -q`

Expected: FAIL，原因是 `credit_default.eda` 尚不存在。

- [x] **Step 3: 实现 EDA 聚合**

`build_eda_tables()` 首先执行 `train_df = df.filter(F.col(SPLIT_COLUMN) == "train")`，并在缺少 `dataset_split` 列时抛出 `ValueError`。4 张比率表都输出统一列 `bucket_order`、`bucket`、`row_count`、`default_count`、`default_rate`，并按 `bucket_order` 排序。空分组的比率为 NULL，不得写成 0。

`column_profile` 每个原始字段输出一行；`data_type` 使用 Spark schema 的 `simpleString()`；`null_rate` 为 `null_count / train row_count` 并保留 8 位小数；`min_value`、`max_value` 转为字符串，确保 MySQL 可写入。

`EDA_TABLE_NAMES` 固定为：

```python
{
    "column_profile": "eda_column_profile",
    "default_rate_by_utilization": "eda_default_rate_by_utilization",
    "default_rate_by_age": "eda_default_rate_by_age",
    "default_rate_by_delinquency": "eda_default_rate_by_delinquency",
    "missing_income_analysis": "eda_missing_income_analysis",
}
```

- [x] **Step 4: 运行测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_eda.py -q`

Expected: PASS；所有分桶、列顺序、违约率、列画像和 train-only 测试通过。

- [x] **Step 5: 记录接口并请求提交授权**

在 S2 日志记录 EDA 表的业务问题、分桶阈值和 train-only 证据。向用户报告拟提交文件、验证结果，获得明确授权后执行：

```bash
git add src/credit_default/eda.py tests/test_eda.py docs/dev-log/2026-12-14-S2-cleaning-eda.md
git commit -m "feat: add train-only eda aggregations"
```

### Task 3: EDA JSON 与 4 张图表

**Files:**
- Create: `src/credit_default/eda_reporting.py`
- Create: `tests/test_eda_reporting.py`
- Modify: `requirements.txt`
- Modify: `requirements.lock.txt`

**Interfaces:**
- Consumes: Task 2 的 `dict[str, DataFrame]`。
- Produces: `write_eda_outputs(tables: dict[str, DataFrame], figure_dir: Path, summary_path: Path) -> None`。
- 生成 `reports/figures/s2/default_rate_by_utilization.png`。
- 生成 `reports/figures/s2/default_rate_by_age.png`。
- 生成 `reports/figures/s2/default_rate_by_delinquency.png`。
- 生成 `reports/figures/s2/missing_income_analysis.png`。
- 生成 `reports/s2/eda_summary.json`。

- [x] **Step 1: 写图表和 JSON 失败测试**

`tests/test_eda_reporting.py` 使用 5 个小型聚合 DataFrame 调用 `write_eda_outputs()`，断言：

```python
def test_write_eda_outputs_creates_four_png_and_summary(spark, eda_tables, tmp_path):
    figure_dir = tmp_path / "figures"
    summary_path = tmp_path / "s2" / "eda_summary.json"
    write_eda_outputs(eda_tables, figure_dir, summary_path)

    expected = {
        "default_rate_by_utilization.png",
        "default_rate_by_age.png",
        "default_rate_by_delinquency.png",
        "missing_income_analysis.png",
    }
    assert {path.name for path in figure_dir.glob("*.png")} == expected
    assert all((figure_dir / name).stat().st_size > 0 for name in expected)
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert set(summary["tables"]) == {
        "column_profile", "default_rate_by_utilization",
        "default_rate_by_age", "default_rate_by_delinquency",
        "missing_income_analysis",
    }
    assert summary["figures"] == sorted(expected)
```

另需断言 JSON 可被 UTF-8 读取、键顺序稳定、没有 Spark Row 或 NaN 对象，且重复执行会覆盖而不是追加。

- [x] **Step 2: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_eda_reporting.py -q`

Expected: FAIL，原因是 `credit_default.eda_reporting` 或 Matplotlib 尚不存在。

- [x] **Step 3: 实现图表输出并固定依赖**

`eda_reporting.py` 在导入 pyplot 前调用 `matplotlib.use("Agg")`；只对小型聚合表调用 `toPandas()`，不把全量清洗数据拉到 driver。图表标题和标签使用英文，避免服务器缺少中文字体导致空方块。x 轴按 `bucket_order`，y 轴为 `default_rate`；`missing_income_analysis` 同样输出收入状态违约率。

JSON 固定格式：

```json
{
  "figures": ["default_rate_by_age.png", "..."],
  "tables": {
    "column_profile": [{"column_name": "...", "...": "..."}],
    "default_rate_by_utilization": [{"bucket": "...", "...": "..."}],
    "default_rate_by_age": [],
    "default_rate_by_delinquency": [],
    "missing_income_analysis": []
  }
}
```

`requirements.txt` 增加 `matplotlib==3.9.2`；安装后重新生成锁定文件：

```bash
.venv/bin/python -m pip install matplotlib==3.9.2
.venv/bin/python -m pip freeze | LC_ALL=C sort > requirements.lock.txt
```

- [x] **Step 4: 运行测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_eda_reporting.py -q`

Expected: PASS；4 张 PNG 均存在且非空，JSON 包含 5 张表，重复执行覆盖成功。

- [x] **Step 5: 记录输出契约并请求提交授权**

在 S2 日志记录图表业务问题、英文标签决策、Matplotlib 版本和 JSON 字段。向用户报告拟提交文件、验证结果，获得明确授权后执行：

```bash
git add src/credit_default/eda_reporting.py tests/test_eda_reporting.py requirements.txt requirements.lock.txt docs/dev-log/2026-12-14-S2-cleaning-eda.md
git commit -m "feat: add eda charts and summary output"
```

### Task 4: MySQL 配置与 JDBC DataFrame 封装

**Files:**
- Modify: `src/credit_default/config.py`
- Modify: `tests/test_config.py`
- Create: `src/credit_default/mysql_io.py`
- Create: `tests/test_mysql_io.py`
- Modify: `configs/local.yaml`
- Modify: `configs/yarn.yaml`

**Interfaces:**
- Produces: `MySQLConfig(host: str, port: int, database: str, user: str, password: str)`，其中 `password` 使用 `dataclasses.field(repr=False)`。
- Produces: `AppConfig.mysql: MySQLConfig`。
- Produces: `MYSQL_ENV_KEYS: tuple[str, ...]` 和 `mysql_environ(environ: Mapping[str, str]) -> dict[str, str]`，只提取 `MYSQL_HOST`、`MYSQL_PORT`、`MYSQL_DATABASE`、`MYSQL_USER`、`MYSQL_PASSWORD`。
- Produces: `jdbc_url(config: MySQLConfig) -> str`。
- Produces: `jdbc_options(config: MySQLConfig) -> dict[str, str]`。
- Produces: `validate_table_name(table_name: str) -> str`；只接受 `^[A-Za-z_][A-Za-z0-9_]*$`，失败时抛出 `ValueError`。
- Produces: `write_dataframe(df: DataFrame, table_name: str, mode: str, config: MySQLConfig) -> None`。
- Produces: `read_table(spark: SparkSession, table_name: str, config: MySQLConfig) -> DataFrame`。

- [x] **Step 1: 写配置与 JDBC 失败测试**

`tests/test_config.py` 增加：

```python
def test_mysql_config_defaults_and_password_is_hidden_from_repr():
    config = load_config(config_path=PROJECT_ROOT / "configs" / "local.yaml", environ={})
    assert config.mysql.host == "127.0.0.1"
    assert config.mysql.port == 3306
    assert config.mysql.database == "credit_default"
    assert "secret" not in repr(config.mysql)

def test_mysql_environ_only_keeps_mysql_keys():
    env = mysql_environ({"SPARK_MASTER": "yarn", "MYSQL_HOST": "db", "MYSQL_PASSWORD": "secret"})
    assert env == {"MYSQL_HOST": "db", "MYSQL_PASSWORD": "secret"}
```

`tests/test_mysql_io.py` 增加：

```python
def test_jdbc_url_uses_mysql8_connection_options():
    assert jdbc_url(_mysql_config()) == (
        "jdbc:mysql://127.0.0.1:3306/credit_default"
        "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia%2FShanghai"
    )

def test_jdbc_options_include_credentials_and_driver():
    options = jdbc_options(_mysql_config(password="secret"))
    assert options["user"] == "credit_user"
    assert options["password"] == "secret"
    assert options["driver"] == "com.mysql.cj.jdbc.Driver"

@pytest.mark.parametrize("table_name", ["eda; DROP TABLE x", "schema.table", ""])
def test_jdbc_functions_reject_unsafe_table_names(table_name):
    with pytest.raises(ValueError, match="table_name"):
        validate_table_name(table_name)
```

还需测试 `MYSQL_HOST`、`MYSQL_PORT`、`MYSQL_DATABASE`、`MYSQL_USER`、`MYSQL_PASSWORD` 可覆盖 YAML，同时只传 MySQL 环境映射时 `SPARK_MASTER` 仍来自所选 YAML。

- [x] **Step 2: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_config.py tests/test_mysql_io.py -q`

Expected: FAIL，原因是 `MySQLConfig`、`mysql_environ` 和 `credit_default.mysql_io` 尚不存在。

- [x] **Step 3: 实现配置与 JDBC 封装**

`configs/local.yaml` 和 `configs/yarn.yaml` 增加不含密码的 `mysql` 段，默认值为 `host: 127.0.0.1`、`port: 3306`、`database: credit_default`、`user: credit_user`。`MYSQL_PASSWORD` 只能从 `.env` 或显式环境映射读取，YAML 不得出现密码键值。

`load_config()` 在缺少 `mysql` 段时仍使用同一组非秘密默认值，保证 S1 测试继续通过。`mysql_environ()` 只返回 MySQL 键，防止 shell `source .env` 后 `SPARK_MASTER=yarn` 覆盖显式选择的 `configs/local.yaml`。

`mysql_io.py` 固定：

```python
JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"
TABLE_NAME_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
```

`jdbc_options()` 返回 `url`、`user`、`password`、`driver`；`write_dataframe()` 只允许 `overwrite` 或 `append`，使用 `.option("truncate", "true")` 配合 `overwrite` 保留已建表结构；`read_table()` 使用相同 options 和 `dbtable`。函数不得打印 options 或 password。

- [x] **Step 4: 运行测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_config.py tests/test_mysql_io.py -q`

Expected: PASS；S1 配置测试也继续通过，密码不出现在 `repr`，危险表名被拒绝。

- [x] **Step 5: 记录接口并请求提交授权**

在 S2 日志记录 `AppConfig` 新增字段、环境变量优先级、兼容 S1 的默认值和 JDBC 安全边界。向用户报告拟提交文件、验证结果，获得明确授权后执行：

```bash
git add src/credit_default/config.py src/credit_default/mysql_io.py tests/test_config.py tests/test_mysql_io.py configs/local.yaml configs/yarn.yaml docs/dev-log/2026-12-14-S2-cleaning-eda.md
git commit -m "feat: add mysql jdbc configuration and io"
```

### Task 5: MySQL 建表、初始化与 JDBC 驱动脚本

**Files:**
- Create: `sql/schema.sql`
- Create: `scripts/init_mysql.sh`
- Create: `scripts/bootstrap_jdbc.sh`
- Create: `tests/test_mysql_scripts.sh`
- Create: `lib/jdbc/.gitkeep`
- Modify: `.gitignore`

**Interfaces:**
- Consumes: `MYSQL_HOST`、`MYSQL_PORT`、`MYSQL_DATABASE`、`MYSQL_USER`、`MYSQL_PASSWORD`。
- Produces: 幂等的 `scripts/init_mysql.sh` 和 `scripts/bootstrap_jdbc.sh`。
- Produces: Task 2 的 5 张表及主键。

- [x] **Step 1: 写脚本与 DDL 失败测试**

`tests/test_mysql_scripts.sh` 先检查文件存在、Shell 语法合法，并断言 `sql/schema.sql` 包含以下 5 个表：

```text
eda_column_profile
eda_default_rate_by_utilization
eda_default_rate_by_age
eda_default_rate_by_delinquency
eda_missing_income_analysis
```

测试还必须断言 `.gitignore` 忽略 `lib/jdbc/*.jar` 但允许 `lib/jdbc/.gitkeep`，且脚本源码不包含 `echo "$MYSQL_PASSWORD"`、`set -x` 或把密码拼进 `mysql -p...` 命令。

- [x] **Step 2: 运行 Shell 测试确认 RED**

Run: `bash tests/test_mysql_scripts.sh`

Expected: FAIL，原因是 SQL 和两个脚本尚不存在。

- [x] **Step 3: 实现 DDL 与脚本**

`schema.sql` 固定表结构：

```sql
CREATE TABLE IF NOT EXISTS eda_column_profile (
  column_name VARCHAR(128) PRIMARY KEY,
  data_type VARCHAR(64) NOT NULL,
  null_count BIGINT NOT NULL,
  null_rate DOUBLE,
  distinct_count BIGINT NOT NULL,
  min_value VARCHAR(128),
  max_value VARCHAR(128)
);

CREATE TABLE IF NOT EXISTS eda_default_rate_by_utilization (
  bucket_order INT NOT NULL,
  bucket VARCHAR(64) NOT NULL,
  row_count BIGINT NOT NULL,
  default_count BIGINT NOT NULL,
  default_rate DOUBLE,
  PRIMARY KEY (bucket_order, bucket)
);
```

另外三张比率表使用相同五列和主键：`eda_default_rate_by_age`、`eda_default_rate_by_delinquency`、`eda_missing_income_analysis`。

`init_mysql.sh` 必须：

1. 从项目根目录读取 `.env`。
2. 校验数据库名仅含字母、数字和下划线，且 `MYSQL_USER`、`MYSQL_PASSWORD` 非空。
3. 使用 `MYSQL_PWD` 环境变量认证，不把密码放到命令行。
4. 执行 `CREATE DATABASE IF NOT EXISTS`。
5. 以 `MYSQL_DATABASE` 为默认数据库执行 `sql/schema.sql`。
6. 查询 `SHOW TABLES` 并确认 5 张表存在。

`bootstrap_jdbc.sh` 必须使用：

```text
URL=https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar
SHA256=d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5
DEST=lib/jdbc/mysql-connector-j-8.4.0.jar
```

下载到临时文件、校验 SHA-256、成功后再移动到目标路径；若目标已存在且校验一致则跳过。失败必须非零退出，不得写入半个 JAR。`.gitignore` 增加：

```gitignore
lib/jdbc/*.jar
!lib/jdbc/.gitkeep
```

- [x] **Step 4: 运行脚本测试与驱动下载**

Run: `bash tests/test_mysql_scripts.sh`

Expected: PASS。

Run: `bash scripts/bootstrap_jdbc.sh`

Expected: 输出下载或已存在信息，退出码 0，目标 JAR 的 SHA-256 与固定值一致。

- [x] **Step 5: 记录脚本接口并请求提交授权**

在 S2 日志记录表结构、主键、密码处理方式、驱动版本和 SHA-256。向用户报告拟提交文件、验证结果，获得明确授权后执行：

```bash
git add sql/schema.sql scripts/init_mysql.sh scripts/bootstrap_jdbc.sh tests/test_mysql_scripts.sh lib/jdbc/.gitkeep .gitignore docs/dev-log/2026-12-14-S2-cleaning-eda.md
git commit -m "feat: add mysql schema and jdbc bootstrap scripts"
```

### Task 6: S2 批处理编排与本地/YARN 运行入口

**Files:**
- Create: `jobs/batch_eda.py`
- Create: `scripts/package_src.sh`
- Create: `scripts/run_batch_eda.sh`
- Create: `tests/test_batch_eda.py`

**Interfaces:**
- Consumes: Task 1—5 的清洗、EDA、图表、MySQL 和脚本接口。
- Produces: `run_batch(spark: SparkSession, config: AppConfig, *, cleaned_output: str | None = None, figure_dir: Path = Path("reports/figures/s2"), summary_path: Path = Path("reports/s2/eda_summary.json")) -> dict[str, object]`。
- Produces: `jobs/batch_eda.py --config <path> [--cleaned-output <path>]`。
- Produces: `scripts/run_batch_eda.sh [configs/local.yaml|configs/yarn.yaml]`。

- [x] **Step 1: 写批处理编排失败测试**

`tests/test_batch_eda.py` 使用小型 DataFrame 和临时本地路径，monkeypatch `write_dataframe()` 与 `read_table()` 记录 5 次写入和 5 次读取，断言：

```python
def test_run_batch_writes_cleaned_parquet_eda_outputs_and_mysql(spark, tmp_path, monkeypatch):
    result = run_batch(
        spark,
        config,
        cleaned_output=(tmp_path / "cleaned").as_uri(),
        figure_dir=tmp_path / "figures",
        summary_path=tmp_path / "reports" / "eda_summary.json",
    )
    assert result["raw_row_count"] == 3
    assert result["cleaned_row_count"] == 2
    assert result["removed_duplicate_count"] == 1
    assert spark.read.parquet((tmp_path / "cleaned").as_uri()).count() == 2
    assert len(written_tables) == 5
    assert len(readback_counts) == 5
    assert result["mysql_readback_counts"] == expected_table_counts
```

另需断言：`run_batch()` 在 EDA 前追加 `dataset_split`；调用 `build_eda_tables()` 时只传 train 逻辑；MySQL 回读计数不一致时抛出 `RuntimeError`；`mysql_environ(os.environ)` 不会把 `SPARK_MASTER` 传给 `load_config()`。

`tests/test_batch_eda.py` 还运行 `bash -n scripts/run_batch_eda.sh scripts/package_src.sh`，并检查 `--help` 显示本地和 YARN 用法。

- [x] **Step 2: 运行测试确认 RED**

Run: `.venv/bin/python -m pytest tests/test_batch_eda.py -q`

Expected: FAIL，原因是 `jobs.batch_eda` 和运行脚本尚不存在。

- [x] **Step 3: 实现批处理编排**

`jobs/batch_eda.py` 的 `run_batch()` 固定执行：

1. `read_raw_csv(spark, config.raw_training_path, require_label=True)`。
2. `clean_applications(raw, require_label=True)`。
3. `assign_dataset_split(cleaned, config.split)`。
4. 写出 `cleaned_output or config.cleaned_data_path`，格式为 Parquet、`mode("overwrite")`。
5. 重新读取 Parquet 并核对行数、原始字段和 `dataset_split`。
6. `build_eda_tables(assigned)`。
7. `write_eda_outputs(tables, figure_dir, summary_path)`。
8. 按 `EDA_TABLE_NAMES` 将 5 张表以 `mode="overwrite"` 写入 MySQL。
9. 用 `read_table()` 逐表回读并比较计数；任一不一致立即 `RuntimeError`。
10. 返回 `summarize_cleaning()`、Parquet 行数、5 张表行数、图文件数等可打印摘要。

`main()` 只把 MySQL 键传给配置：

```python
config = load_config(
    config_path=args.config,
    environ=mysql_environ(os.environ),
)
```

`scripts/package_src.sh` 使用 `zip -r` 生成 `dist/credit_default_src.zip`，内容顶层为 `credit_default/`，重复执行覆盖旧包。

`scripts/run_batch_eda.sh` 固定顺序：

```text
source .env
-> scripts/init_mysql.sh
-> scripts/bootstrap_jdbc.sh
-> scripts/package_src.sh
-> 从 YAML 读取 master（只传 MySQL 环境映射）
-> spark-submit --master ... --jars ... --py-files ... jobs/batch_eda.py
```

同时设置 `PYSPARK_PYTHON` 和 `PYSPARK_DRIVER_PYTHON` 为项目 `.venv/bin/python`，不输出密码。`configs/local.yaml` 必须实际使用 `local[2]`，`configs/yarn.yaml` 必须实际使用 `yarn`，不能被 `.env` 中的 `SPARK_MASTER=yarn` 意外覆盖 local 作业。

- [x] **Step 4: 运行测试和本地 smoke 命令确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_batch_eda.py -q`

Expected: PASS。

Run: `bash -n scripts/run_batch_eda.sh scripts/package_src.sh`

Expected: 退出码 0。

Run: `bash scripts/package_src.sh`

Expected: `dist/credit_default_src.zip` 存在且包含 `credit_default/` 顶层目录。

- [x] **Step 5: 记录编排接口并请求提交授权**

在 S2 日志记录批处理数据流、MySQL 回读失败策略、源码打包和 `.env` 隔离策略。向用户报告拟提交文件、验证结果，获得明确授权后执行：

```bash
git add jobs/batch_eda.py scripts/package_src.sh scripts/run_batch_eda.sh tests/test_batch_eda.py docs/dev-log/2026-12-14-S2-cleaning-eda.md
git commit -m "feat: add s2 batch eda orchestration"
```

### Task 7: 真实数据、真实 MySQL、YARN 验收与阶段交接

**Files:**
- Create: `tests/integration/test_real_s2_cleaning.py`
- Create: `tests/integration/test_s2_mysql.py`
- Modify: `tests/test_config.py`
- Modify: `docs/data/credit-default-data.md`
- Modify: `configs/README.md`
- Modify: `README.md`
- Modify: `docs/BACKLOG.md`
- Modify: `docs/dev-log/2026-12-14-S2-cleaning-eda.md`
- Modify: `docs/dev-log/INDEX.md`
- Modify: `docs/PROJECT_STATE.md`
- Modify: `docs/superpowers/plans/INDEX.md`
- Modify: `.env.example`（只更新变量说明，不写真实密码）

**Interfaces:**
- Consumes: 全部 S2 模块、真实训练 CSV、本地 MySQL 和 HDFS/YARN。
- Produces: 真实清洗/EDA 测试、JDBC 回读测试、S2 图表和 JSON、开发日志和阶段状态证据。

- [x] **Step 1: 写真实数据与 MySQL 集成测试**

`tests/integration/test_real_s2_cleaning.py` 读取真实训练 CSV，断言：

```python
assert raw.count() == 150000
assert cleaned.count() == 149391
assert raw_profile.duplicate_row_count == 609
assert cleaned.filter(F.col(SPECIAL_PAST_DUE_COLUMN)).count() == 225
assert cleaned.filter(F.col(INVALID_MONTHLY_INCOME_COLUMN)).count() == 1616
assert cleaned.filter(F.col(AGE_OUT_OF_RANGE_COLUMN)).count() == 14
assert cleaned.filter(
    F.col(PAST_DUE_COLUMNS[0]).isin(96, 98)
    | F.col(PAST_DUE_COLUMNS[1]).isin(96, 98)
    | F.col(PAST_DUE_COLUMNS[2]).isin(96, 98)
).count() == 0
```

再将清洗结果划分并断言：三个 split 行数之和等于 149391；`train`、`validation`、`test` 互斥；EDA 表总行数等于 train 行数；4 个图路径由 `write_eda_outputs()` 生成且非空。

`tests/integration/test_s2_mysql.py` 使用 `pytest.mark.skipif(os.getenv("RUN_MYSQL_INTEGRATION") != "1", reason="...")`；运行时：

1. 读取 `configs/local.yaml` 和项目 `.env` 中的 MySQL 配置。
2. 从 `config.cleaned_data_path` 重新读取 Parquet。
3. 重新构造 5 张 EDA 表。
4. 用 `read_table()` 从 MySQL 读取 5 张表。
5. 对每张表比较本地聚合行数和 JDBC 回读行数；任一张不一致失败。
6. 用 MySQL CLI 只执行 `SHOW TABLES` 或 `SELECT COUNT(*)` 作为辅助证据，但核心断言必须经过 Spark JDBC。

- [x] **Step 2: 运行完整单元测试和差异检查**

Run: `.venv/bin/python -m pytest -q`

Expected: S1 和 S2 全部单元测试通过。

Run: `git diff --check`

Expected: 无输出，退出码 0。

- [x] **Step 3: 在本地集群真实运行 S2**

先确认集群健康：

Run: `bash scripts/cluster.sh status`

Expected: HDFS、YARN、ZooKeeper、Kafka、MySQL 五项均 OK。

Run: `bash scripts/init_mysql.sh`

Expected: 数据库和 5 张 EDA 表存在。

Run: `bash scripts/run_batch_eda.sh configs/local.yaml`

Expected: 退出码 0；生成 `data/cleaned/applications`、`reports/s2/eda_summary.json` 和 4 张 PNG；日志打印 150000 原始行、149391 清洗行、609 去重行和 5 张 MySQL 表回读计数。

Run:

```bash
RUN_MYSQL_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_s2_mysql.py -q
```

Expected: PASS；5 张表均通过 Spark JDBC 回读并与本地聚合计数一致。

- [x] **Step 4: 在 YARN 真实运行 S2**

先把训练 CSV 放入 HDFS：

```bash
hdfs dfs -mkdir -p /data/give-me-some-credit/raw
hdfs dfs -put -f data/raw/give-me-some-credit/cs-training.csv \
  /data/give-me-some-credit/raw/cs-training.csv
```

Run: `hdfs dfs -ls /data/give-me-some-credit/raw/cs-training.csv`

Expected: 文件存在且大小与本地训练 CSV 一致。

Run: `bash scripts/run_batch_eda.sh configs/yarn.yaml`

Expected: `spark-submit` 在 YARN 完成，HDFS 清洗 Parquet 可列出，MySQL 5 张表回读计数与本地运行一致。

Run: `bash scripts/cluster.sh status && bash tests/test_cluster_script.sh`

Expected: 五项集群健康检查 OK，Shell 基线测试 PASS。

- [x] **Step 5: 更新文档和唯一阶段日志，暂不标记待验收**

在 `docs/data/credit-default-data.md` 记录 S2 清洗规则、4 类 EDA 业务问题和固定分桶；在 `configs/README.md` 记录 MySQL 非秘密配置和 `.env` 密码边界；在 `README.md` 记录 S2 运行命令和产物路径；在 `docs/BACKLOG.md` 把已完成事项标记完成。

在唯一 S2 日志记录：

- 真实清洗前后行数和每一类异常数量；
- 4 张图表对应的业务问题；
- 5 张 MySQL 表的结构、主键和写入模式；
- 本地与 YARN 的实际命令、输出、失败和修复；
- 接口 before/after、兼容性处理；
- AI 协助内容、人工验证过程和结果；
- 未解决风险与 S3 入口条件。

此步骤只记录实现与验证事实，不把阶段标记为 `待验收`。Task 8 完成最终证据和截图后，再统一把 `docs/PROJECT_STATE.md`、`docs/dev-log/INDEX.md` 和本计划索引更新为 `待验收`。只有用户明确验收后，才改为 `已完成` 并冻结日志。

- [x] **Step 6: 验证无密码泄露并请求提交授权**

Run:

```bash
git diff -- . ':!AGENTS.md' ':!.env.example' ':!tests' ':!docs' \
  | grep -nE 'MYSQL_PASSWORD=[^[:space:]]+|mysql[[:space:]].*-p[^[:space:]]+' \
  && exit 1 || true
```

Expected: 无输出；没有真实密码或密码拼接命令。测试和文档中的示例密码不作为运行时凭据。

向用户报告拟提交文件、提交消息和全部验证结果，获得明确授权后再执行：

```bash
git add src tests jobs scripts sql configs requirements.txt requirements.lock.txt reports/s2 docs .gitignore .env.example
git commit -m "feat: implement s2 cleaning and eda validation"
```

不要执行 `git add .env`、`git add lib/jdbc/*.jar`、原始 CSV 或未获授权的 `AGENTS.md`。

### Task 8: 实验证据采集、报告截图与写作交接

**Files:**
- Create: `reports/s2/evidence/README.md`
- Create: `reports/s2/evidence/00-environment.txt`
- Create: `reports/s2/evidence/01-cluster-status.txt`
- Create: `reports/s2/evidence/02-tests.log`
- Create: `reports/s2/evidence/03-local-batch.log`
- Create: `reports/s2/evidence/04-mysql-tables.txt`
- Create: `reports/s2/evidence/05-jdbc-readback.log`
- Create: `reports/s2/evidence/06-yarn-batch.log`
- Create: `reports/s2/evidence/07-hdfs-cleaned-files.txt`
- Create: `reports/s2/evidence/08-diff-check.txt`
- Create: `reports/s2/evidence/screenshots/`（最终截图，由人工按清单采集）
- Create: `reports/s2/experiment-report-outline.md`
- Read: `原实验报告写作规范（文件已删除）`
- Modify: `docs/dev-log/2026-12-14-S2-cleaning-eda.md`
- Modify: `docs/PROJECT_STATE.md`
- Modify: `docs/dev-log/INDEX.md`
- Modify: `docs/superpowers/plans/INDEX.md`

**Interfaces:**
- Consumes: Task 1—7 的最终实现、测试、真实本地运行、真实 MySQL/JDBC 验证和 YARN 运行结果。
- Produces: 可追溯的 S2 证据目录、证据索引、最终截图清单和实验报告提纲；正式报告正文在阶段验收后根据这些材料撰写。

- [x] **Step 1: 建立证据目录和索引**

先阅读 `原实验报告写作规范（文件已删除）`，然后创建 `reports/s2/evidence/README.md`。索引至少记录：S2 最终 commit、运行日期、环境版本、配置文件、输入数据行数和哈希、基准计数、证据文件清单、截图清单、可复现项和不可逐字复现项。

证据目录固定为：

```text
reports/s2/evidence/
├── README.md
├── 00-environment.txt
├── 01-cluster-status.txt
├── 02-tests.log
├── 03-local-batch.log
├── 04-mysql-tables.txt
├── 05-jdbc-readback.log
├── 06-yarn-batch.log
├── 07-hdfs-cleaned-files.txt
├── 08-diff-check.txt
└── screenshots/
```

不要在证据、截图或报告中写入真实密码、`.env` 内容、JAR、原始 CSV 或大体积临时输出。

- [x] **Step 2: 固定 commit 并从零重跑最终流程**

在代码和测试稳定后停止修改实现，记录 `git rev-parse HEAD`；如果工作树有未提交改动，记录 `git status --short` 并在证据索引中说明该证据对应的实际工作树状态。执行：

```bash
set -o pipefail
mkdir -p reports/s2/evidence/screenshots

.venv/bin/python --version 2>&1 \
  | tee reports/s2/evidence/00-environment.txt
git rev-parse HEAD 2>&1 \
  | tee -a reports/s2/evidence/00-environment.txt

bash scripts/cluster.sh status 2>&1 \
  | tee reports/s2/evidence/01-cluster-status.txt

.venv/bin/python -m pytest -q 2>&1 \
  | tee reports/s2/evidence/02-tests.log

bash scripts/run_batch_eda.sh configs/local.yaml 2>&1 \
  | tee reports/s2/evidence/03-local-batch.log
```

然后采集 MySQL 辅助证据（认证信息只从 `.env` 读取，不输出密码）：

```bash
set -a
source .env
set +a

MYSQL_PWD="$MYSQL_PASSWORD" mysql \
  -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" "$MYSQL_DATABASE" \
  -e "SHOW TABLES; SELECT 'eda_column_profile' AS table_name, COUNT(*) AS row_count FROM eda_column_profile UNION ALL SELECT 'eda_default_rate_by_utilization', COUNT(*) FROM eda_default_rate_by_utilization UNION ALL SELECT 'eda_default_rate_by_age', COUNT(*) FROM eda_default_rate_by_age UNION ALL SELECT 'eda_default_rate_by_delinquency', COUNT(*) FROM eda_default_rate_by_delinquency UNION ALL SELECT 'eda_missing_income_analysis', COUNT(*) FROM eda_missing_income_analysis;" \
  2>&1 | tee reports/s2/evidence/04-mysql-tables.txt

RUN_MYSQL_INTEGRATION=1 .venv/bin/python \
  -m pytest tests/integration/test_s2_mysql.py -q 2>&1 \
  | tee reports/s2/evidence/05-jdbc-readback.log
```

最后运行 YARN 和输出目录检查：

```bash
hdfs dfs -mkdir -p /data/give-me-some-credit/raw
hdfs dfs -put -f data/raw/give-me-some-credit/cs-training.csv \
  /data/give-me-some-credit/raw/cs-training.csv

bash scripts/run_batch_eda.sh configs/yarn.yaml 2>&1 \
  | tee reports/s2/evidence/06-yarn-batch.log

hdfs dfs -ls /data/give-me-some-credit/cleaned/applications 2>&1 \
  | tee reports/s2/evidence/07-hdfs-cleaned-files.txt

git diff --check 2>&1 \
  | tee reports/s2/evidence/08-diff-check.txt
```

Expected：集群五项健康检查 OK；pytest 全部通过；本地日志出现 `raw_row_count=150000`、`cleaned_row_count=149391`、`removed_duplicate_count=609`；MySQL 5 张表存在；JDBC 回读测试通过；YARN 作业退出码 0；HDFS 清洗目录存在；`git diff --check` 无输出。

- [x] **Step 3: 采集最终报告截图**

最终截图只在上述最终流程成功后采集，命名和内容固定为：

| 文件名 | 必须展示的内容 | 对应证据 |
|---|---|---|
| `screenshots/01-cluster-status.png` | `bash scripts/cluster.sh status` 和五项 OK | `01-cluster-status.txt` |
| `screenshots/02-cleaning-counts.png` | 清洗前后行数、去重数、异常标记数 | `03-local-batch.log` |
| `screenshots/03-eda-summary.png` | `reports/s2/eda_summary.json` 的关键聚合结果 | `reports/s2/eda_summary.json` |
| `screenshots/04-eda-figures.png` | 4 张 EDA PNG 的文件名或并排预览 | `reports/figures/s2/` |
| `screenshots/05-mysql-tables.png` | `SHOW TABLES` 和 5 张表计数 | `04-mysql-tables.txt` |
| `screenshots/06-jdbc-readback.png` | Spark JDBC 回读测试通过 | `05-jdbc-readback.log` |
| `screenshots/07-yarn-application.png` | YARN 作业状态、Application ID、成功结束 | `06-yarn-batch.log` |
| `screenshots/08-hdfs-output.png` | HDFS 清洗 Parquet 目录文件列表 | `07-hdfs-cleaned-files.txt` |
| `screenshots/09-test-result.png` | pytest 通过数量 | `02-tests.log` |
| `screenshots/10-environment.png` | Python、Spark、配置和 Git commit | `00-environment.txt` |

截图中必须能看到命令和关键输出。密码、token 和 `.env` 内容不得入镜。图表优先直接使用生成的 PNG，不要只截图片查看器。若某张截图无法获得，必须在证据索引中写明原因，不能用占位图或伪造结果替代。

- [x] **Step 4: 核对证据完整性和可复现性**

逐项检查：

```bash
test -s reports/s2/evidence/README.md
test -s reports/s2/evidence/00-environment.txt
test -s reports/s2/evidence/01-cluster-status.txt
test -s reports/s2/evidence/02-tests.log
test -s reports/s2/evidence/03-local-batch.log
test -s reports/s2/evidence/04-mysql-tables.txt
test -s reports/s2/evidence/05-jdbc-readback.log
test -s reports/s2/evidence/06-yarn-batch.log
test -s reports/s2/evidence/07-hdfs-cleaned-files.txt
test -f reports/s2/evidence/08-diff-check.txt
find reports/s2/evidence/screenshots -maxdepth 1 -type f -name '*.png' -print
```

Expected：除允许为空的 `08-diff-check.txt` 外，所有文本证据非空；截图为实际存在的 PNG。然后人工对照 `README.md` 检查每个截图都能定位到对应命令和结果，并确认没有敏感信息。

- [x] **Step 5: 写报告提纲并更新阶段状态**

依据 `原实验报告写作规范（文件已删除）` 和实际证据创建 `reports/s2/experiment-report-outline.md`。提纲至少包含：

- S2 的研究问题和范围；
- 数据、清洗规则和 EDA 方法；
- 4 张图分别回答的问题；
- MySQL/JDBC 和本地/YARN 实现；
- 实际结果、测试证据和图表索引；
- 遇到的真实问题及修复；
- 局限、风险和 S3 入口；
- 可复现命令和不可逐字复现项。

提纲只写来自证据的事实；正式报告正文在 S2 验收后完成。随后在 S2 唯一开发日志追加“证据清单、报告提纲、AI 协助内容、人工验证方式”，并把 `docs/PROJECT_STATE.md`、`docs/dev-log/INDEX.md` 和本计划索引统一改为 `待验收`。

- [x] **Step 6: 报告拟提交文件并请求授权**

先向用户报告拟提交的代码、证据索引、截图、报告提纲和文档文件，再报告验证结果与建议提交信息。获得用户当次明确授权后才执行提交；未经授权不得执行 `git commit`。建议提交信息：

```text
docs: capture s2 evidence and report outline
```

不得提交真实密码、`.env`、JDBC JAR、原始数据、未获授权的 `AGENTS.md` 或其他阶段文件。

## 验收标准

- 共享清洗 SQL 可被 `SQLTransformer` 执行，流式阶段能复用；批处理去重规则确定性保留最小 `row_id`。
- 真实训练集清洗后为 149391 行，移除 609 条重复业务副本；年龄、收入、逾期特殊编码和利用率异常均有标记与统计。
- 输出 Parquet 可重新读取，包含 12 个原始字段、4 个清洗标记和 `dataset_split`。
- EDA 只使用 train 分区，生成 5 张聚合表和 4 张非空 PNG；JSON 汇总与图片路径可审计。
- MySQL 5 张 EDA 表由 `sql/schema.sql` 创建，Spark JDBC 写入后能够重新读取且计数一致；不得只凭 CLI 证明 JDBC 可用。
- 本地 `local[2]` 和 YARN 两种模式均可运行同一份代码，配置文件切换不需要改业务代码。
- 完整 pytest、Shell 测试、集群状态和 `git diff --check` 均有实际输出。
- `reports/s2/evidence/README.md`、命令日志、最终截图和 `reports/s2/experiment-report-outline.md` 已建立；证据均对应最终运行的 commit，正式报告在阶段验收后据此撰写。
- 未实现 S3 的 Imputer、模型训练或任何后续阶段功能；未提交真实密码、JAR、原始数据或 `.env`。
