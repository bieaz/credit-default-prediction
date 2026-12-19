# 2026-12-13 S1 数据与 Schema

- 阶段：S1
- 状态：已完成
- 文档状态：已冻结（2026-12-19 统一归档；仅允许带日期的更正）
- 阶段开始日期：2026-12-13
- 用户验收日期：2026-12-13
- 最后更新：2026-12-13（正文）；2026-12-14（第 18 节明确更正）
- 关联计划：`docs/superpowers/plans/2026-12-13-S1-data-schema.md`
- 唯一日志规则：本阶段只维护本文件；未创建同阶段重复日志

## 1. 阶段目标与范围

本阶段建立真实数据的可复现契约：

- 定义原始 CSV 的显式 Schema；
- 记录数据来源、字段字典、校验信息和基础质量画像；
- 建立本地/YARN 配置加载与路径抽象；
- 完成训练/验证/测试划分并检查数据泄漏；
- 明确 `cs-test.csv` 回放数据的字段规则；
- 编写第一批 pytest 测试。

本阶段没有实现：

- 清洗规则、清洗后 Parquet 或 EDA 图表；
- 特征工程、模型训练、模型保存或评估；
- MySQL 业务库表、Kafka topic 或 Streaming 作业；
- FastAPI、MLflow、Airflow、Docker 等作业后增强。

## 2. 阶段开始时的上下文

已读取：

- `docs/PROJECT_STATE.md`
- `docs/dev-log/2026-12-12-S0-foundation.md`
- `docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- `docs/superpowers/plans/2026-12-13-S1-data-schema.md`
- `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- `docs/BACKLOG.md`
- 真实训练集和测试集
- S0 的环境、依赖和 Git 基线

用户已于 2026-12-13 确认 S0 验收，并授权进入 S1。

## 3. 开发过程记录

### 3.1 真实数据只读核验

- 训练集 150000 行、测试集 101503 行；
- 训练标签为 0=139974、1=10026；
- 测试标签 101503 行全部为空；
- 训练集 `MonthlyIncome` 缺失 29731 行、`NumberOfDependents` 缺失 3924 行；
- 测试集 `MonthlyIncome` 缺失 20103 行、`NumberOfDependents` 缺失 2626 行；
- 排除 `row_id` 后，训练集重复业务行额外副本为 609，测试集为 328；
- 逾期字段存在 96/98 特殊编码；
- 原始 CSV 首列表头为空，显式 Schema 将其命名为 `row_id`。

### 3.2 本地 Spark 路径诊断

在本机 Hadoop 默认文件系统为 HDFS 的配置下，Spark 把本地裸路径解释成 HDFS 路径；HDFS 未启动时读取失败。使用 `file://` URI 后读取成功。

因此 S1 固定路径契约：

- 本地相对路径解析为项目根目录下的绝对 `file://` URI；
- 显式 `hdfs://` URI 原样保留；
- 业务代码不硬编码当前机器绝对路径。

### 3.3 S0 Shell 基线失败诊断

初始现象是 `bash tests/test_cluster_script.sh` 返回 1，HDFS、YARN、ZooKeeper、Kafka 未运行，MySQL 正常。主机在 2026-12-13 22:54 重启，原集群进程已经消失。

复核结论：

- 不是安装缺失或启动脚本损坏；
- 直接原因是四项服务未启动；
- S0 契约是重启后手动执行 `bash scripts/cluster.sh start`，没有承诺 systemd 开机自启；
- 启动后五项健康检查全部通过，Shell 测试输出 `[PASS] cluster.sh 帮助与整体状态检查通过`；
- 本阶段不改变“手动启动集群”的工作方式。

### 3.4 S1 实现任务

按计划先写失败测试、观察 RED、再写最小实现：

| Task | 结果 | 提交 |
|---|---|---|
| 1. pytest 基础与显式 Schema | 完成，Schema 测试 2 passed | `df8c0c2` |
| 2. 配置模型与本地/YARN 路径 | 完成，配置测试 5 passed | `9e431a5` |
| 3. 显式 Schema CSV 读取器 | 完成，读取器测试 4 passed | `7fae7d4` |
| 4. 只读数据质量画像 | 完成，画像测试 2 passed | `85c8666` |
| 5. 稳定、无泄漏划分 | 完成，划分测试 5 passed | `8cba5d7` |
| 6. 可复现画像报告 | 完成，报告测试 2 passed | `3c64490` |
| 7. 真实数据、文档与交接 | 完成实现和验证，待用户验收 | 本次 Task 7 提交 |

### 3.5 真实数据发现：字面量 `NA`

真实 CSV 的缺失值不仅是空字段，还包含字面量 `NA`：

- 训练：`MonthlyIncome` 29731、`NumberOfDependents` 3924；
- 测试：`MonthlyIncome` 20103、`NumberOfDependents` 2626。

第一次真实集成读取在 `FAILFAST` 下失败，证明只处理空字段不足。先新增“字面量 NA 和空字段都应为 NULL”的测试，观察修复前失败，再配置：

```python
.option("nullValue", "NA")
.option("emptyValue", "")
```

修复后真实数据可读取，其他非法数值仍由 `FAILFAST` 拒绝。

### 3.6 Task 7 真实验证

- 真实数据集成测试通过；
- 重新生成 `reports/s1/data_profile.json`；
- 完整 Python 测试套件通过；
- 集群五项健康检查通过；
- S0 Shell 测试通过；
- `git diff --check` 无输出。

## 4. 关键决策与 Rulings

| Ruling | 理由 | 代价或影响 |
|---|---|---|
| Task 7 的“创建 S1 日志”解释为更新已存在的唯一日志，不创建重复文件。 | 项目协议要求一阶段一篇日志。 | 仅文档工作流可能有不同理解，不影响运行行为。 |
| 显式传入 `environ={}` 时不自动读取项目 `.env`；只有调用方未提供 `environ` 时才自动加载 `.env`。 | 保证测试确定性，同时保留正式运行的环境加载能力。 | 显式传空环境会刻意跳过 `.env`。 |
| 年龄异常计数口径为 `age < 18 or age > 100`。 | 用明确阈值固定画像口径。 | 若业务口径变化，只需调整 S2 前画像阈值。 |
| 96/98 特殊编码计数按“任一逾期字段为 96/98 的行数”计算。 | 避免同一行因多个特殊单元格被重复计数。 | 不表达特殊编码的单元格总数。 |
| `label_counts` 只统计非空观测标签，空标签由 `null_counts` 记录。 | 防止空标签被伪造成类别。 | 测试集 `label_counts` 自然为空。 |
| pytest Spark fixture 将 `PYSPARK_PYTHON` 和 `PYSPARK_DRIVER_PYTHON` 固定为当前 `sys.executable`。 | 裸 pytest 不加载 `.env`，否则 worker 和 driver 可能使用不同 Python。 | 测试必须用项目 `.venv/bin/python`。 |
| 画像 CLI 显式选择 `--config` 时，YAML 是数据配置权威，CLI 调用 `load_config(..., environ={})`。 | 防止 `.env` 的 `SPARK_MASTER=yarn` 覆盖 local 配置。 | Shell 环境变量不能覆盖该脚本的数据配置。 |
| 新增 `write_s1_report(report, output_path)`。 | 让 UTF-8、缩进和稳定键序可测试，并供 CLI 复用。 | 增加一个小的公共接口，无兼容性破坏。 |
| 字面量 `NA` 与空字段都视为 NULL，同时保留 `FAILFAST`。 | 符合真实数据，同时不静默接受其他坏值。 | 未来若某个字段存在合法字符串 `NA`，需要重新定义解析规则。 |

## 5. 接口变更记录

| 接口或契约 | 修改前 | 修改后 | 影响模块 | 兼容性处理 | 验证 |
|---|---|---|---|---|---|
| `RAW_CSV_SCHEMA`、`RAW_COLUMNS`、`FEATURE_COLUMNS`、`ID_COLUMN`、`LABEL_COLUMN` | 无显式数据契约 | 固定 12 字段；`row_id` 和标签不属于 10 个特征 | `data`、`quality`、`splitting`、`reporting` | 新接口，无旧调用方 | `tests/test_schemas.py` |
| `AppConfig`、`SplitConfig`、`load_config(env_file=None, config_path=None, environ=None)` | 无配置模块 | YAML、显式 `.env`、进程环境变量覆盖；相对本地路径转 `file://` | jobs、scripts、测试 | 新增接口；`environ={}` 不加载默认 `.env` | `tests/test_config.py` |
| `read_raw_csv(spark, path, *, require_label)` | 无读取器 | 显式 Schema、跳过表头、`FAILFAST`、`NA`/空字段为 NULL；可选标签校验 | 画像 job、真实集成测试 | 新增接口；`require_label=False` 支持无标签测试集 | `tests/test_data.py`、`tests/integration/test_real_data.py` |
| `DataQualityReport`、`profile_dataframe(df)` | 无画像接口 | 只读统计行数、唯一 ID、重复副本、空值、标签、年龄、收入、利用率和特殊编码 | 报告模块 | 新接口，不修改输入 DataFrame | `tests/test_quality.py` |
| `assign_dataset_split()`、`split_dataframe()`、`SplitFrames` | 无稳定划分 | `xxhash64(row_id, seed)` 的 10000 桶 70/15/15 划分 | 报告、未来训练 | 新接口；不读取标签，不用于特征 | `tests/test_splitting.py` |
| `build_s1_report()`、`write_s1_report()` | 无报告接口 | 输出 schema、训练/测试画像和划分统计；稳定 UTF-8 JSON | `jobs/s1_profile_data.py` | 新接口，报告只读 | `tests/test_reporting.py` |
| `scripts/run_s1_profile.sh` | 无画像入口 | 加载 `.env` 供 Spark 运行时使用，但显式 YAML 决定数据配置 | 运维、S1 验收 | Shell 变量不覆盖所选 YAML 的数据路径 | 真实画像命令 |

资源契约：

- 本地训练集：`file:///home/bieaz/credit-default-prediction/data/raw/give-me-some-credit/cs-training.csv`
- 本地测试集：`file:///home/bieaz/credit-default-prediction/data/raw/give-me-some-credit/cs-test.csv`
- HDFS 训练集：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv`
- 清洗后 Parquet 计划路径：`data/cleaned/applications/`，S1 未生成
- `cs-test.csv` 标签全空，只用于后续无标签回放

## 6. 文件与目录变更

实现：

- `pytest.ini`
- `tests/conftest.py`
- `src/credit_default/schemas.py`
- `src/credit_default/config.py`
- `src/credit_default/data.py`
- `src/credit_default/quality.py`
- `src/credit_default/splitting.py`
- `src/credit_default/reporting.py`
- `configs/local.yaml`
- `configs/yarn.yaml`
- `jobs/s1_profile_data.py`
- `scripts/run_s1_profile.sh`
- `tests/test_schemas.py`
- `tests/test_config.py`
- `tests/test_data.py`
- `tests/test_quality.py`
- `tests/test_splitting.py`
- `tests/test_reporting.py`

真实数据证据与文档：

- `tests/integration/test_real_data.py`
- `reports/s1/data_profile.json`
- `docs/data/credit-default-data.md`
- 本日志及索引、项目状态、路线图、待做清单更新

依赖：

- `requirements.txt` 增加 `PyYAML==6.0.2`
- `requirements.lock.txt` 已包含 `PyYAML==6.0.2`

没有提交 `.env`、原始 CSV 或真实密码。

## 7. 实现数据流

```text
configs/local.yaml 或 configs/yarn.yaml
        + 显式 .env / 环境变量覆盖
        -> load_config()
        -> AppConfig
        -> read_raw_csv()
        -> profile_dataframe()
        -> assign_dataset_split()
        -> build_s1_report()
        -> reports/s1/data_profile.json
```

质量画像只读；报告任务不写清洗数据、不修改原始 CSV。

## 8. 数据与表结构摘要

- 训练数据：150000 行；
- 测试数据：101503 行；
- 训练标签：0=139974，1=10026；
- 测试标签：全部为空；
- 训练重复业务行额外副本：609；
- 测试重复业务行额外副本：328；
- 训练年龄异常：14；测试年龄异常：3；
- 训练非正收入：1634；测试非正收入：1020；
- 训练特殊逾期编码行：269；测试特殊逾期编码行：214；
- 机器学习特征：除 `row_id` 和 `SeriousDlqin2yrs` 外的 10 列；
- MySQL 表：本阶段不创建；
- Kafka 消息：本阶段不创建；
- S4 回放契约：`application_id = cs-test-{row_id}`，`event_time` 由虚拟时钟生成，`ingest_time` 由生产者记录。

稳定划分真实结果：

| 划分 | 行数 | 正例数 | 正例率 |
|---|---:|---:|---:|
| train | 105040 | 6994 | 0.06658416 |
| validation | 22550 | 1519 | 0.06736142 |
| test | 22410 | 1513 | 0.06751450 |

## 9. 实际执行的命令

```bash
# 真实文件校验
sha256sum data/raw/give-me-some-credit/cs-training.csv \
  data/raw/give-me-some-credit/cs-test.csv

# 分任务测试
.venv/bin/python -m pytest tests/test_schemas.py -q
.venv/bin/python -m pytest tests/test_config.py -q
.venv/bin/python -m pytest tests/test_data.py -q
.venv/bin/python -m pytest tests/test_quality.py -q
.venv/bin/python -m pytest tests/test_splitting.py -q
.venv/bin/python -m pytest tests/test_reporting.py -q

# 真实数据契约和固定划分
.venv/bin/python -m pytest tests/integration/test_real_data.py -q

# 重新生成真实画像
bash scripts/run_s1_profile.sh configs/local.yaml reports/s1/data_profile.json

# 完整 Python 验收
.venv/bin/python -m pytest -q

# 实际工作方式：先确保手动启动的集群健康
bash scripts/cluster.sh status
bash tests/test_cluster_script.sh

# 文档差异格式
git diff --check
```

## 10. 验证结果

| 验证项 | 命令 | 结果 |
|---|---|---|
| Schema 测试 | `pytest tests/test_schemas.py -q` | 2 passed |
| 配置测试 | `pytest tests/test_config.py -q` | 5 passed |
| 读取器测试（含 NA 修复） | `pytest tests/test_data.py -q` | 5 passed |
| 画像测试 | `pytest tests/test_quality.py -q` | 2 passed |
| 划分测试 | `pytest tests/test_splitting.py -q` | 5 passed |
| 报告测试 | `pytest tests/test_reporting.py -q` | 2 passed |
| 真实数据集成测试 | `pytest tests/integration/test_real_data.py -q` | 1 passed |
| 完整 Python 套件 | `.venv/bin/python -m pytest -q` | `22 passed in 23.42s` |
| 真实画像生成 | `bash scripts/run_s1_profile.sh ...` | `S1 profile report written ...`，退出码 0 |
| 集群健康 | `bash scripts/cluster.sh status` | HDFS、YARN、ZooKeeper、Kafka、MySQL 全部 OK |
| S0 Shell 健康检查 | `bash tests/test_cluster_script.sh` | `[PASS] cluster.sh 帮助与整体状态检查通过` |
| 差异格式 | `git diff --check` | 无输出，退出码 0 |

SHA-256：

```text
1bd46da486a5708c58c7b01a034fae2a13b327f6f7b62ea7ba4fe3b5824b24ac  cs-training.csv
bab363a2a807218d32a51f5fc9668b8be7977795065edd386abc8546abaa5b78  cs-test.csv
35f8afde87ef91ee33bae29517733fdf849fee90624d138605723c6c928b81aa  reports/s1/data_profile.json
```

## 11. RED → GREEN 证据

| 行为 | 修复前 | 修复后 |
|---|---|---|
| Schema 不存在 | `credit_default.schemas` 导入失败 | 显式 12 字段测试通过 |
| 配置不存在/路径错误 | 配置模块导入失败；裸本地路径有 HDFS 误解释风险 | 配置测试和 `file://` 契约通过 |
| 读取器不存在 | 读取器导入失败 | 显式 Schema、空标签和标签校验通过 |
| 画像不存在 | 画像模块导入失败 | 只读质量统计测试通过 |
| 划分不存在 | 划分模块导入失败 | 可复现、互斥、全覆盖和比例测试通过 |
| 报告不存在 | 报告模块导入失败 | schema、质量和划分聚合测试通过 |
| 字面量 `NA` | `FAILFAST` 下触发 `NumberFormatException` | `NA`/空字段读为 NULL，真实读取和画像成功 |

## 12. 真实问题与解决

| 问题 | 原因 | 解决 | 结果 |
|---|---|---|---|
| 本地 Spark 读取裸路径失败 | Hadoop 默认文件系统为 HDFS | 本地路径统一输出 `file://` URI | 真实读取成功 |
| 首列表头为空 | 原始导出保留无名索引列 | 显式 Schema 命名为 `row_id` | 无 `_c0`，ID 唯一性可验证 |
| 测试集标签为空 | Kaggle 测试文件不提供标签 | `require_label=False`；报告标注 `label_absent_by_design` | 101503 行全部可读 |
| 字面量 `NA` 导致类型解析失败 | 读取器只把空字段当成空值 | 增加 `nullValue=NA`、`emptyValue=""`，保留 `FAILFAST` | 真实训练/测试读取成功 |
| 裸 pytest 的 worker/driver Python 不一致 | 系统 Python 3.13 与项目 Python 3.11 混用 | fixture 固定 `PYSPARK_PYTHON` 和 `PYSPARK_DRIVER_PYTHON` | 完整套件稳定通过 |
| 集群重启后 Shell 基线失败 | HDFS/YARN/ZooKeeper/Kafka 未启动 | 手动 `cluster.sh start` 后复验 | 状态和 Shell 测试通过 |

## 13. 未解决项与边界

- 数据清洗、缺失值填补、异常值处理和重复行去留留给 S2；
- 96/98 特殊编码只统计，尚未映射；
- HDFS 上的真实训练/测试文件尚未上传；S4 回放方案决定是否上传测试集；
- `requirements.lock.txt` 当前已加入 PyYAML，但最终完整 ML 依赖冻结按 S3-ENV-01 执行；
- Kafka connector、MySQL JDBC、模型和 Dashboard 均未在本阶段实现；
- 集群保持用户确认的手动启动方式，不要求开机自启；
- S1 已于 2026-12-13 通过用户验收；S2 尚未开始。

## 14. S2 入口（尚未开始）

1. S1 验收条件已满足，但必须等待用户明确指示后才能开始 S2；
2. S2 必须保持 S1 已记录的原始契约，不把 `cs-test.csv` 伪装成有标签数据；
3. S1 分支的 Git 集成方式由用户在验收后单独决定。

## 15. 用户验收记录

- 验收时间：2026-12-13；
- 用户决定：明确回复“那就通过”；
- 验收范围：S1 数据与 Schema 全部验收标准；
- 验收依据：`22 passed in 28.27s`、集群五项 OK、S0 Shell 测试通过、画像重新生成后逐字节一致、`git diff --check` 退出码 0；
- 状态变更：`待验收` → `已完成`；
- 日志处理：验收记录写入后冻结，除明确标记的更正外不再修改。

## 16. AI 辅助内容及人工验证方式

- 工具：Codex
- 使用环节：S1 计划执行、测试优先实现、真实数据读取校验、画像报告生成、文档整理
- 辅助内容：生成并修改 Python/Shell 实现、pytest 测试、数据画像和阶段文档
- Codex 执行并记录的验证：
  - 完整 `.venv/bin/python -m pytest -q`：`22 passed in 28.27s`；
  - 真实画像重新生成到临时路径并与 `reports/s1/data_profile.json` 逐字节比较：一致；
  - `bash scripts/cluster.sh status`：HDFS、YARN、ZooKeeper、Kafka、MySQL 全部 OK；
  - `bash tests/test_cluster_script.sh`：通过；
  - `git diff --check`：退出码 0。
- 用户验证方式：复核对验收证据的说明，并于 2026-12-13 明确回复“那就通过”；本次会话未记录用户独立重跑全部命令。
- 是否直接采用：已通过用户验收，作为 S1 阶段结果采用。

## 17. 学习复盘

- 数据文件能被 pandas 读取，不等于 Spark 能按预期解释路径和类型；
- 显式 Schema 和显式空值标记必须由真实数据验证，不能只靠空字段假设；
- 哈希划分必须在标签、比例、互斥和覆盖率上同时验证；
- “测试集”必须区分训练集内部 holdout 与 Kaggle 无标签 `cs-test.csv`；
- 阶段完成与用户验收是两个状态，验证通过后仍应保持“待验收”。

## 18. 明确标注的更正（2026-12-14）

- `s1-data-schema` 已通过 fast-forward 合并到 `main`；`main` 当前包含 S1 的实现和验收文档；
- 此更正不改变 S1 于 2026-12-13 已通过用户验收的结论。
