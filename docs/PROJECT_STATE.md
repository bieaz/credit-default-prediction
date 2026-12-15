# 项目当前状态

> 本文件只记录“现在”的状态。阶段开发历史写入对应阶段的唯一开发日志。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S2 清洗与 EDA
- 阶段状态：待验收
- 最后更新：2026-12-15
- 当前开发模式：分阶段开发；一个阶段只维护一篇开发日志
- 技术方案：模块化批流一体方案 B
- Git 当前分支：`main`
- S2 隔离工作树：`.worktrees/s2-cleaning-eda`（已合并，保留工作树）
- S2 基线提交：`8c84b09`
- S2 实施提交：`cee59f2`（`s2-cleaning-eda`）
- S2 提交状态：已按用户当次授权提交到 `s2-cleaning-eda`，并于 2026-12-15 合并到 `main`
- S1 最终提交：`a77c1a0`
- S1 已通过 fast-forward 合并到 `main`；当前无 Git remote，尚未推送

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 当前阶段目标

S2 建立信用卡申请数据的可复用清洗口径，生成可复核 Parquet、EDA 聚合表、图表和 MySQL 表，并用 Spark JDBC、本地 Spark 和 YARN 完成真实验证。

S2 不包含：

- 特征工程、模型训练、模型保存或评估；
- Kafka、Structured Streaming、Watermark 或 Dashboard；
- FastAPI、MLflow、Airflow、Docker 或监控增强；
- 使用 `cs-test.csv` 进行监督 EDA、训练或调参。

## 已完成

- [x] S0 项目基线与环境，用户验收（2026-12-13）；
- [x] S1 数据与 Schema，用户验收（2026-12-13）；
- [x] S1 通过 fast-forward 合并到 `main`（2026-12-14）；
- [x] S2 唯一实施计划和开发日志；
- [x] 共享清洗 SQL、批处理去重、标签校验和异常标记；
- [x] train-only 5 张 EDA 聚合表；
- [x] `reports/s2/eda_summary.json` 和 4 张 EDA PNG；
- [x] MySQL 配置、5 张 EDA 表、JDBC 写入和回读；
- [x] 本地 `local[2]` 与 Spark on YARN 共用同一批处理代码；
- [x] 真实训练集 150000 行清洗、划分、Parquet 和 EDA；
- [x] 本地批处理、MySQL CLI、Spark JDBC 回读和 YARN 真实验证；
- [x] 完整 pytest、Shell 契约测试、集群健康检查和差异检查；
- [x] S2 证据索引、10 张日志渲染证据卡片、实验报告提纲；
- [x] S2 状态统一为“待验收”；
- [x] S2 实现提交 `cee59f2` 经复验后合并到 `main`（2026-12-15）。

## 未完成

- [ ] S2 用户验收；
- [ ] S3 特征工程与模型训练；
- [ ] S4—S8 后续阶段。

## 当前有效接口

Schema 与读取：

- `credit_default.schemas.RAW_CSV_SCHEMA`
- `credit_default.schemas.RAW_COLUMNS`
- `credit_default.schemas.FEATURE_COLUMNS`
- `credit_default.schemas.ID_COLUMN`
- `credit_default.schemas.LABEL_COLUMN`
- `credit_default.data.read_raw_csv(spark, path, *, require_label)`

配置：

- `credit_default.config.AppConfig`
- `credit_default.config.SplitConfig`
- `credit_default.config.MySQLConfig`
- `credit_default.config.load_config(env_file=None, config_path=None, environ=None)`
- `credit_default.config.mysql_environ(environ)`
- MySQL 密码仅从 `.env` 或进程环境读取，`repr` 中隐藏。

清洗：

- `credit_default.cleaning.build_cleaning_sql() -> str`
- `credit_default.cleaning.clean_applications(df, *, require_label) -> DataFrame`
- `credit_default.cleaning.summarize_cleaning(raw_df, cleaned_df) -> dict[str, object]`
- 清洗标记：`age_out_of_range`、`invalid_monthly_income`、`invalid_revolving_utilization`、`has_special_past_due_code`
- 批处理按排除 `row_id` 的全部业务字段去重，确定性保留最小 `row_id`；未来流式阶段只复用逐行清洗 SQL，不等同于批处理全局去重。

划分与 EDA：

- `credit_default.splitting.assign_dataset_split(df, split)`
- `credit_default.splitting.split_dataframe(df, split)`
- 固定 `seed=42`、`xxhash64(row_id, seed)`、10000 桶、70/15/15；
- `credit_default.eda.EDA_TABLE_NAMES`
- `credit_default.eda.build_eda_tables(df) -> dict[str, DataFrame]`
- EDA 只统计 `dataset_split == "train"`；不读取 validation、内部 holdout test 或无标签 `cs-test.csv` 做监督分析。

输出与 MySQL/JDBC：

- `credit_default.eda_reporting.write_eda_outputs(tables, figure_dir, summary_path)`
- `credit_default.mysql_io.write_dataframe(df, table_name, mode, config)`
- `credit_default.mysql_io.read_table(spark, table_name, config)`
- `jobs/batch_eda.py:run_batch(spark, config, cleaned_output=None, figure_dir=..., summary_path=...)`
- `scripts/run_batch_eda.sh [configs/local.yaml|configs/yarn.yaml]`
- MySQL 物理表：`eda_column_profile`、`eda_default_rate_by_utilization`、`eda_default_rate_by_age`、`eda_default_rate_by_delinquency`、`eda_missing_income_analysis`。

## 当前数据状态

- 原始训练集：150000 行，SHA-256 `1bd46da486a5708c58c7b01a034fae2a13b327f6f7b62ea7ba4fe3b5824b24ac`；
- 原始测试集：101503 行，SHA-256 `bab363a2a807218d32a51f5fc9668b8be7977795065edd386abc8546abaa5b78`；
- 测试标签：101503 行全部为空，`label_absent_by_design=true`；
- 清洗前原始训练集：150000 行；
- 清洗后：149391 行；
- 移除完全重复业务副本：609 行；
- 年龄异常标记：14 行；
- 非正收入标记：1616 行；
- 负循环授信利用率标记：0 行；
- 特殊逾期编码 96/98 标记：225 行；
- 清洗后内部划分训练/验证/测试合计：149391 行；EDA 使用 train 分区 104610 行；
- 5 张 EDA 表行数：`column_profile=12`、`default_rate_by_utilization=8`、`default_rate_by_age=9`、`default_rate_by_delinquency=6`、`missing_income_analysis=3`；
- 真实 EDA 汇总：`reports/s2/eda_summary.json`；
- 真实 EDA 图：`reports/figures/s2/` 下 4 张 PNG；
- 数据说明：`docs/data/credit-default-data.md`。

## 当前路径与产物

- 本地训练集：`file:///home/bieaz/credit-default-prediction/data/raw/give-me-some-credit/cs-training.csv`
- 本地测试集：`file:///home/bieaz/credit-default-prediction/data/raw/give-me-some-credit/cs-test.csv`
- HDFS 训练集：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv`
- HDFS 测试集：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-test.csv`
- 本地清洗后 Parquet：`data/cleaned/applications/`
- HDFS 清洗后 Parquet：`/data/give-me-some-credit/cleaned/applications`，200 个 Parquet part 文件加 1 个 `_SUCCESS`
- MySQL：`credit_default` 数据库下 5 张 `eda_*` 表，已由 Spark JDBC 写入并回读核对；
- 证据目录：`reports/s2/evidence/`；
- 报告提纲：`reports/s2/experiment-report-outline.md`；
- 模型目录：尚未生成，计划在 S3。

## 环境状态

- Spark：3.5.1，Scala 2.12.18，PySpark 3.5.1；
- Hadoop/YARN：Hadoop 3.4.3，单节点；
- Java：OpenJDK 11.0.31；
- Python：项目 `.venv` 为 3.11.18；
- MySQL：8.4.10；
- JDBC：MySQL Connector/J 8.4.0，SHA-256 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`，JAR 不提交；
- 集群启动方式：用户手动执行 `bash scripts/cluster.sh start`，不要求 systemd 开机自启；
- 最终证据采集时 HDFS、YARN、ZooKeeper、Kafka、MySQL 五项健康检查全部 OK。
- 2026-12-15 已重新启动集群：Kafka 第 2 次重试后成功，最终五项健康检查全部 OK。

## 验证证据

- 完整 Python 测试：`.venv/bin/python -m pytest -q` → `64 passed, 1 skipped, 122 warnings in 81.13s`，退出码 0；
- JDBC 集成测试：`RUN_MYSQL_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_s2_mysql.py -q` → `1 passed in 25.90s`，退出码 0；
- 本地批处理：`bash scripts/run_batch_eda.sh configs/local.yaml` → 退出码 0，清洗后 149391 行，5 张 EDA 表 JDBC 回读一致；
- YARN 批处理：`bash scripts/run_batch_eda.sh configs/yarn.yaml` → 退出码 0；Application `application_1797216724950_0002` 为 `FINISHED / SUCCEEDED`；
- 集群健康：`bash scripts/cluster.sh status` → 五项 OK；
- Shell 契约：`bash tests/test_cluster_script.sh`、`bash tests/test_mysql_scripts.sh`、`bash -n scripts/*.sh` → 全部退出码 0；
- `git diff --check` → 无输出，退出码 0；
- 证据索引：`reports/s2/evidence/README.md`；
- 报告截图：`reports/s2/evidence/screenshots/01-cluster-status.png` 至 `10-environment.png`，均为从真实日志/图表渲染的证据卡片，明确标注不是现场终端截图。
- 2026-12-14 完整性复核：Task 1—8 全部勾选；完整测试 `64 passed, 1 skipped, 122 warnings in 99.43s`，Shell 检查、五项集群健康和证据完整性检查均通过。
- 2026-12-15 集群复核：`bash scripts/cluster.sh start` 完成，`bash scripts/cluster.sh status` 五项 OK，退出码 0。

## 当前风险与决策点

- S2 当前为“待验收”，不得由 AI 自行改为“已完成”；
- S2 证据采集于实现提交前；2026-12-15 已复核实现提交 `cee59f2` 的源码/测试/脚本/配置指纹 `0a1e404499f6ca090407cd5d2f7fbf44e2678c1419903da2255252a399a7a7fe` 与证据一致；原始 `00-environment.txt` 保留采集时快照，不改写；
- 当前截图是日志渲染证据卡片，不是 GUI 现场截图；若课程模板要求现场截图，应按证据索引重新运行后人工采集；
- `cs-test.csv` 标签全空，只能作为后续无标签回放数据；
- S2 不填补缺失值，不截断 `DebtRatio` 或利用率的极端值；策略留给 S3；
- `row_id` 和 `SeriousDlqin2yrs` 不得成为模型特征；
- MySQL `credit_app` 最小权限账号是后续工程增强，当前使用 `.env` 配置的本地账号；
- `.env` 只用于本地运行，不提交真实密码；原始 CSV、JDBC JAR 和 `.venv` 不提交；
- YARN Application ID、运行时间、临时目录和 HDFS part UUID 不可能逐字复现。

## 当前阻塞项

- 无技术阻塞；
- 等待用户审阅 S2 证据并明确验收；
- `s2-cleaning-eda` 已合并到 `main`，但阶段状态在用户验收前继续保持“待验收”；
- `cluster.sh` 的 MySQL `stop/start` 仍可能需要用户在交互终端提供 sudo 密码。

## 下一步动作

1. 用户打开 `reports/s2/evidence/README.md` 和第 2—10 节证据，按人工验收清单核对固定计数、JDBC、YARN、HDFS、图片和敏感信息边界；
2. 用户明确确认 S2 验收后，将阶段状态改为“已完成”、冻结 S2 日志并编写正式实验报告；
3. S2 验收后再开始 S3 计划编写和开发，不在本阶段提前实现后续功能。

## 相关文档

- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S2 计划：`docs/superpowers/plans/2026-12-14-S2-cleaning-eda.md`
- S2 开发日志：`docs/dev-log/2026-12-14-S2-cleaning-eda.md`
- S2 证据索引：`reports/s2/evidence/README.md`
- S2 实验报告提纲：`reports/s2/experiment-report-outline.md`
- 实验报告证据与写作指南：`docs/reporting/EXPERIMENT_REPORT_GUIDE.md`
- 数据说明：`docs/data/credit-default-data.md`
- 画像报告：`reports/s1/data_profile.json`
- 待做清单：`docs/BACKLOG.md`
- 问题规则：`docs/learning/questions/README.md`
- 关键工程决策记录：`docs/learning/report.md`
