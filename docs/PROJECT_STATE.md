# 项目当前状态

> 本文件只记录“现在”的状态。阶段开发历史写入对应阶段的唯一开发日志。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S1 数据与 Schema
- 阶段状态：已完成
- 最后更新：2026-12-14
- S1 用户验收日期：2026-12-13
- 当前开发模式：分阶段开发；一个阶段只维护一篇开发日志
- 技术方案：模块化批流一体方案 B
- Git 当前分支：`main`
- S1 工作树：`.worktrees/s1-data-schema`（已合并，保留工作树）
- S0 基线提交：`0ef002a`
- S1 业务实现提交：`df8c0c2` 至 `d590111`
- S1 最终提交：`a77c1a0`
- S1 已通过 fast-forward 合并到 `main`；当前无 Git remote，尚未推送

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 本阶段目标

完成 S1 数据与 Schema 阶段的可复现基础：

- 定义原始 CSV 的显式 Schema；
- 记录数据来源、字段字典、校验信息和基础质量画像；
- 建立本地/YARN 配置加载与路径抽象；
- 完成训练/验证/测试划分并检查数据泄漏；
- 明确 `cs-test.csv` 回放数据规则；
- 编写第一批 pytest 测试。

## 已完成

- [x] S0 项目基线与环境；
- [x] S0 用户验收（2026-12-13）；
- [x] S1 用户验收（2026-12-13）；
- [x] S1 实施计划和唯一开发日志；
- [x] 显式 12 字段 Schema；
- [x] 显式 Schema CSV 读取器；
- [x] 空字段与字面量 `NA` 的 NULL 处理；
- [x] YAML/.env/环境变量配置加载与 `file://`/HDFS 路径抽象；
- [x] 只读数据质量画像；
- [x] `xxhash64(row_id, seed)` 稳定 70/15/15 划分；
- [x] 真实数据集成测试；
- [x] 真实数据画像 JSON；
- [x] 数据来源、字段字典和 S4 回放契约说明；
- [x] 完整 Python、Shell 和差异格式验证；
- [x] `s1-data-schema` 已通过 fast-forward 合并到 `main`（2026-12-14）。

## 未完成

- [ ] S2 清洗与 EDA；
- [ ] S3 建模及后续阶段。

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
- `credit_default.config.load_config(env_file=None, config_path=None, environ=None)`
- 显式 `environ={}` 不读取项目 `.env`；
- 本地相对路径解析为绝对 `file://` URI，显式 `hdfs://` 原样保留。

画像与划分：

- `credit_default.quality.DataQualityReport`
- `credit_default.quality.profile_dataframe(df)`
- `credit_default.splitting.SplitFrames`
- `credit_default.splitting.assign_dataset_split(df, split)`
- `credit_default.splitting.split_dataframe(df, split)`
- 固定 `seed=42`、`xxhash64(row_id, seed)`、10000 桶、70/15/15。

报告：

- `credit_default.reporting.build_s1_report(train_df, test_df, split_config)`
- `credit_default.reporting.write_s1_report(report, output_path)`
- `jobs/s1_profile_data.py`
- `scripts/run_s1_profile.sh [config.yaml] [output.json]`

## 当前数据状态

- 原始训练集：150000 行，SHA-256 `1bd46da486a5708c58c7b01a034fae2a13b327f6f7b62ea7ba4fe3b5824b24ac`；
- 原始测试集：101503 行，SHA-256 `bab363a2a807218d32a51f5fc9668b8be7977795065edd386abc8546abaa5b78`；
- 训练标签：0=139974，1=10026；
- 测试标签：101503 行全部为空，`label_absent_by_design=true`；
- 训练重复业务行额外副本：609；测试：328；
- 训练 `MonthlyIncome` 空值：29731；测试：20103；
- 训练 `NumberOfDependents` 空值：3924；测试：2626；
- 训练特殊逾期编码 96/98 行：269；测试：214；
- 训练内部划分：train 105040、validation 22550、test 22410；
- 内部 test 是训练集 holdout，不是 `cs-test.csv`；
- 真实画像报告：`reports/s1/data_profile.json`，SHA-256 `35f8afde87ef91ee33bae29517733fdf849fee90624d138605723c6c928b81aa`；
- 数据说明：`docs/data/credit-default-data.md`。

## 当前路径

- 本地训练集：`file:///home/bieaz/credit-default-prediction/data/raw/give-me-some-credit/cs-training.csv`
- 本地测试集：`file:///home/bieaz/credit-default-prediction/data/raw/give-me-some-credit/cs-test.csv`
- HDFS 训练集：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv`
- HDFS 测试集：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-test.csv`
- 清洗后 Parquet：`data/cleaned/applications/`，S1 未生成；
- 模型目录：尚未生成；
- Kafka topic：尚未创建，计划在 S4；
- MySQL 业务表和 JDBC：尚未创建/验证，计划在 S2/S3/S5。

## 环境状态

- Spark：3.5.1，Scala 2.12.18，PySpark 3.5.1；
- Hadoop/YARN：Hadoop 3.4.3，单节点；
- Java：OpenJDK 11.0.31；
- Python：项目 `.venv` 为 3.11.18；
- 新增依赖：PyYAML 6.0.2，已写入 `requirements.txt` 和 `requirements.lock.txt`；
- 集群启动方式：用户手动执行 `bash scripts/cluster.sh start`，不要求 systemd 开机自启；
- 本次验收时 HDFS、YARN、ZooKeeper、Kafka、MySQL 五项健康检查全部 OK。

## 验证证据

- 完整 Python 测试：`.venv/bin/python -m pytest -q` → `22 passed in 51.40s`（2026-12-14 合并后复验）；
- 真实数据集成测试：`1 passed`；
- 真实画像生成：`bash scripts/run_s1_profile.sh configs/local.yaml reports/s1/data_profile.json` → 退出码 0；
- 集群健康：`bash scripts/cluster.sh status` → 五项 OK；
- S0 Shell 测试：`bash tests/test_cluster_script.sh` → `[PASS] cluster.sh 帮助与整体状态检查通过`；
- `git diff --check` → 无输出，退出码 0。

## 当前风险与决策点

- S1 已通过用户验收；未获得用户明确启动指令前不进入 S2；
- 字面量 `NA` 现在是 NULL，但其他非法值仍会由 `FAILFAST` 拒绝；
- 96/98 特殊编码只统计，映射和清洗规则留给 S2；
- 重复业务行不删除，去留策略留给 S2；
- HDFS 真实文件尚未上传，S4 回放前必须验证；
- Kafka connector、MySQL JDBC 和模型 Pipeline 兼容性分别在 S4、S2/S5、S3 验证；
- `.env` 只用于本地运行，不提交真实密码。

## 当前阻塞项

- S1 无技术阻塞；
- S1 已合并到 `main`，等待用户明确指示是否开始 S2；
- `cluster.sh` 的 MySQL `stop/start` 仍可能需要用户在交互终端提供 sudo 密码。

## 下一步动作

1. 阅读 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md`，确认“开发中留证据，开发完成后写报告”的证据目录、截图清单和报告结构；
2. 审阅 `docs/superpowers/plans/2026-12-14-S2-cleaning-eda.md`，其中 Task 8 已固定 S2 证据采集、报告截图和报告提纲；
3. 用户确认计划并明确授权开始 S2 后，创建唯一 S2 开发日志并实施；
4. S2 必须继承 S1 已记录的原始契约，不把 `cs-test.csv` 当作有标签监督数据。

## 相关文档

- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S1 计划：`docs/superpowers/plans/2026-12-13-S1-data-schema.md`
- S2 计划：`docs/superpowers/plans/2026-12-14-S2-cleaning-eda.md`（待审阅）
- 实验报告证据与写作指南：`docs/reporting/EXPERIMENT_REPORT_GUIDE.md`
- S1 阶段日志：`docs/dev-log/2026-12-13-S1-data-schema.md`
- 数据说明：`docs/data/credit-default-data.md`
- 画像报告：`reports/s1/data_profile.json`
- 待做清单：`docs/BACKLOG.md`
- 问题规则：`docs/learning/questions/README.md`
- 关键工程决策记录：`docs/learning/report.md`
