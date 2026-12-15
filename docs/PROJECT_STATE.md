# 项目当前状态

> 本文件只记录“现在”的状态。阶段开发历史写入对应阶段的唯一开发日志。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S3 建模与对比
- 阶段状态：待验收
- 最后更新：2026-12-15
- 当前开发模式：分阶段开发；一个阶段只维护一篇开发日志
- 过程记录规则：开发过程写入阶段唯一开发日志；`reports/<stage>/` 的人工维护文件只保留 `experiment-report-outline.md`，不保存编号证据日志或截图
- 技术方案：模块化批流一体方案 B
- Git 当前分支：`main`
- 当前 `HEAD`：`7725e69`（`merge: 合并 S2 清洗与 EDA 实现到主线`）
- S3 当前改动状态：基于 `7725e69` 的未提交候选改动；未执行 `git commit`
- S2 状态：2026-12-15 经用户明确验收完成；实现提交 `cee59f2` 已合并到 `main`，S2 日志已冻结
- S1 最终提交：`a77c1a0`；S0/S1 均已验收完成
- 当前无 Git remote，尚未推送

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 当前阶段目标

S3 使用 Spark MLlib Pipeline 完成特征工程、类别不平衡策略对比、LR/GBT 四候选公平比较、验证集阈值与模型选择、内部测试集单次评估、完整 `PipelineModel` 保存与重载验证，并将 5 行对比结果写入和回读 MySQL，同时在本地 `local[2]` 与 Spark on YARN 上完成真实训练。

S3 不包含：

- Kafka、Structured Streaming、Watermark、在线推理或 Dashboard；
- FastAPI、MLflow、Airflow、Docker 或监控增强；
- 使用 `cs-test.csv` 参与训练、调参或评估；
- 重新划分 S2 已持久化的 `dataset_split`；
- 超参数搜索或概率校准扩展。

## 已完成

- [x] S0 项目基线与环境，用户验收（2026-12-13）；
- [x] S1 数据与 Schema，用户验收（2026-12-13）；
- [x] S2 清洗与 EDA，用户验收（2026-12-15）；实现提交 `cee59f2` 已合并到 `main`；
- [x] S3 唯一实施计划、开发日志和实验报告提纲；
- [x] `ModelConfig` 与本地/YARN 一致的固定训练配置；
- [x] 14 个固定模型特征、共享预处理 SQL/Pipeline 与训练集拟合边界；
- [x] 训练集类别权重 `total_count / (2 * class_count)`，不进入验证/测试/推理；
- [x] AUC、KS、Accuracy、Precision、Recall、F1、混淆矩阵、阈值搜索与候选排序；
- [x] LR/GBT 四个固定候选（未加权/类别权重）公平比较；
- [x] 最佳 `PipelineModel`、完整 `metadata.json` 与重载一致性校验；
- [x] `jobs/train_model.py` 与 `scripts/run_train.sh`；
- [x] MySQL `model_comparison` 19 列表、5 行写入和 Spark JDBC 回读；
- [x] 本地与 Spark on YARN 真实训练；
- [x] 模型重载 22327 行核对，最大概率差 0.0，分类不一致 0；
- [x] 最终 pytest、Shell 契约、Shell 语法、集群健康、差异和安全/忽略检查；
- [x] 已删除旧约束遗留的 `reports/s2/evidence/` 与 `reports/s3/evidence/`（共 117 个文件，约 36 MB），并清理活跃文档引用；
- [x] `reports/s3/experiment-report-outline.md`；
- [x] S2 开发日志索引更新为“已完成”，S2 日志正文冻结；
- [x] S3 状态统一为“待验收”。

## 未完成

- [ ] S3 用户验收；
- [ ] S3 正式实验报告（按约定在用户验收并固定最终提交后撰写）；
- [ ] S3 提交与推送（等待用户验收和当前对话中的明确提交授权；当前无 remote）；
- [ ] S4—S8 后续阶段。

## 当前有效接口

S2 已有的数据与配置基础：

- `credit_default.schemas.RAW_CSV_SCHEMA`、`RAW_COLUMNS`、`FEATURE_COLUMNS`、`ID_COLUMN`、`LABEL_COLUMN`
- `credit_default.data.read_raw_csv(spark, path, *, require_label)`
- `credit_default.config.AppConfig`、`SplitConfig`、`MySQLConfig`、`load_config()`、`mysql_environ()`
- `credit_default.cleaning.build_cleaning_sql()`、`clean_applications()`、`summarize_cleaning()`
- `credit_default.splitting.assign_dataset_split()`、`split_dataframe()`
- `credit_default.eda.build_eda_tables()`、`credit_default.eda_reporting.write_eda_outputs()`
- `credit_default.mysql_io.write_dataframe()`、`read_table()`
- `scripts/run_batch_eda.sh [configs/local.yaml|configs/yarn.yaml]`

S3 新增/变更接口：

- 配置：`credit_default.config.ModelConfig`，通过 `AppConfig.model` 访问；缺失 `model` 节时保持旧 YAML 兼容，非法值抛 `ValueError`；
- 特征：`credit_default.features.MODEL_FEATURE_COLUMNS`、`IMPUTED_FEATURE_COLUMNS`、`build_feature_sql(config)`、`build_feature_stages(config)`；
- 类别权重：`credit_default.imbalance.CLASS_WEIGHT_COLUMN`、`add_class_weights(train_df, label_column)`，只接受 `dataset_split == "train"`；
- 评估：`BinaryMetrics`、`compute_auc()`、`compute_ks()`、`compute_binary_metrics()`、`select_threshold()`、`select_best_candidate()`、`collect_binary_scores()`、`evaluate_binary_model()`；
- 候选训练：`credit_default.model_builder.CANDIDATE_NAMES`、`CandidateResult`、`ModelComparisonResult`、`build_classifier()`、`train_and_compare()`；
- 产物：`credit_default.model_artifacts.PIPELINE_DIRNAME`、`METADATA_FILENAME`、`MODEL_COMPARISON_TABLE`、`MODEL_COMPARISON_COLUMNS`、`MODEL_COMPARISON_SCHEMA`、`build_model_metadata()`、`write_model_artifacts()`、`verify_reloaded_pipeline()`、`comparison_records()`；
- 训练入口：`jobs.train_model.load_cleaned_splits()`、`run_training()`、`main()`；
- 运行脚本：`scripts/run_train.sh [configs/local.yaml|configs/yarn.yaml]`；
- MySQL 物理表：`model_comparison`，固定主键 `(model_name, evaluation_split)`，固定 5 行（4 条 validation 候选 + 1 条最佳 test 记录）；
- 模型产物：`models/best_pipeline_model/pipeline_model/` 与 `models/best_pipeline_model/metadata.json`，大产物被 `.gitignore` 忽略。

关键固定边界：

- 特征固定为 14 个，顺序固定，不包含 `row_id` 与 `SeriousDlqin2yrs`；
- 共享预处理只在训练集拟合，验证/测试只执行 `transform()`；
- 阈值网格为 `[0.00, 1.00]`、步长 `0.01`；先过滤验证 Recall ≥ 0.60，再优先 F1、Precision、较大阈值；
- 最佳候选只依据验证集排序，内部测试集仅评估一次；
- 类别权重只在训练集计算并附加到训练 DataFrame，不进入验证/测试/推理。

## 当前数据与产物状态

- 原始训练集：150000 行；S2 清洗后 149391 行；
- 固定划分：`train=104610`、`validation=22454`、`test=22327`；
- 训练集正类率：`0.06674314119109072`（正类 6982、负类 97628）；
- 训练类别权重：正类 `7.491406473789745`、负类 `0.5357581841275044`；
- HDFS 清洗输入：`hdfs://localhost:9000/data/give-me-some-credit/cleaned/applications`，200 个 Parquet part 文件 + 1 个 `_SUCCESS`；
- MySQL：`credit_default` 数据库共 6 张表（5 张 S2 `eda_*` 表 + `model_comparison`）；`model_comparison` 当前 5 行，对应最后一次 YARN 训练；
- 当前 `reports/s3/model_summary.json` 与 MySQL 内容对应最后一次 YARN 训练：最佳 `gbt_weighted`、阈值 0.67、测试 AUC `0.8584926927081693`；
- 当前 `models/best_pipeline_model/` 为最后一次 YARN 运行结果：44 个文件、184326 bytes、`metadata.json` 3505 bytes；重载 22327 行最大概率差 0.0、分类不一致 0；
- 本地训练结果记录在 S3 开发日志：最佳 `gbt_weighted`、阈值 0.68、测试 AUC `0.8590629252009072`；
- S3 报告提纲：`reports/s3/experiment-report-outline.md`；运行摘要：`reports/s3/model_summary.json`；
- S2 产物仍保留：`data/cleaned/applications`、`reports/s2/eda_summary.json`、`reports/figures/s2/*.png`。

## 环境状态

- Spark：3.5.1，Scala 2.12.18，PySpark 3.5.1；
- Hadoop/YARN：Hadoop 3.4.3，单节点；
- Java：OpenJDK 11.0.31；
- Python：项目 `.venv` 为 3.11.18；
- MySQL：8.4.10；
- JDBC：MySQL Connector/J 8.4.0，SHA-256 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`，JAR 不提交；
- OS：Ubuntu 25.10 x86_64；
- pytest：8.3.5；pandas：2.2.3；
- 集群启动方式：用户手动执行 `bash scripts/cluster.sh start`，不要求 systemd 开机自启；
- 2026-12-15 已启动集群：Kafka 首次等待超时、第 2 次重试成功；最终 HDFS、YARN、ZooKeeper、Kafka、MySQL 五项健康检查 OK。

## 验证结果

- 最终完整 Python 测试：`PYTHONPATH=src PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q` → `174 passed, 2 skipped, 122 warnings in 149.28s`，退出码 0；记录：S3 开发日志；
- 最终 Shell/集群/差异/忽略检查：训练脚本契约、MySQL 契约、集群脚本契约全部 PASS；`bash -n scripts/*.sh` 无输出；HDFS/YARN/ZooKeeper/Kafka/MySQL 五项 OK；MySQL `model_comparison` 只读核对为 5 行（4 validation + 1 test，2 个 `is_best=1`）；模型摘要与 metadata 一致性检查通过；`git diff --check` 无输出；`.env` 与 JDBC JAR 被忽略；`Overall exit code: 0`；记录：S3 开发日志；
- 敏感信息与忽略边界扫描：内部读取 `.env`/环境中的密码并扫描 `docs/`、`reports/s3/`、`.superpowers/sdd/2026-12-15-S3-modeling-comparison/`、`configs/`、`src/`、`jobs/`、`scripts/`、`sql/`、`tests/` 及 `models/best_pipeline_model/metadata.json` 共 189 个文件，`secret_leak_detected=false`；`.env`、JDBC JAR、`models/`、原始 CSV 和 `.venv` 均被 Git 忽略；仅 `data/raw/.gitkeep`、`models/.gitkeep` 两个占位文件受跟踪；`Overall exit code: 0`；记录：S3 开发日志；
- 本地真实训练：`bash scripts/run_train.sh configs/local.yaml` → 退出码 0；最佳 `gbt_weighted`，阈值 0.68，测试 Accuracy `0.8822054015317776`、AUC `0.8590629252009072`、KS `0.5691782728520087`、Precision `0.30952380952380953`、Recall `0.6026490066225165`、F1 `0.40898876404494383`；记录：S3 开发日志；
- YARN 真实训练：`bash scripts/run_train.sh configs/yarn.yaml` → 退出码 0；Application `application_1797335332296_0001` 为 `FINISHED / SUCCEEDED`；最佳 `gbt_weighted`，阈值 0.67，测试 Accuracy `0.8798763828548394`、AUC `0.8584926927081693`、KS `0.5667247572427909`、Precision `0.306345009914078`、Recall `0.6139072847682119`、F1 `0.4087301587301587`；记录：S3 开发日志；
- 本地与 YARN 对比：输入计数与 LR 候选验证指标一致；GBT 存在轻微非逐位一致（本地 `gbt_weighted` 验证 AUC `0.8616038654935835`，YARN `0.8612743305724689`），两者均选择 `gbt_weighted`；记录：S3 开发日志；
- MySQL 回读：本地与 YARN 训练后均通过 Spark JDBC 回读 `model_comparison` 5 行；记录：S3 开发日志；
- 模型重载：本地与 YARN 均核对 22327 行，`max_probability_diff=0.0`，默认分类与阈值分类不一致均为 0；记录：S3 开发日志；
- HDFS 清洗输入核对：200 个 Parquet part 文件 + 1 个 `_SUCCESS`；记录：S3 开发日志；
- 阶段记录与报告提纲：S3 开发日志与 `reports/s3/experiment-report-outline.md`。

## 当前风险与决策点

- S3 当前为“待验收”，不得由 AI 自行改为“已完成”；
- S3 代码、文档和实验报告提纲尚未提交；任何 `git commit` 都必须先向用户报告拟提交文件、提交信息和验证结果，并获得当前对话中的当次授权；
- GBT 本地与 YARN 结果存在轻微数值差异，必须如实说明，不得声称逐位一致；
- 类别权重对比已确认加权候选改善部分验证指标，但会改变概率尺度并影响校准；当前没有做额外概率校准，不能把模型概率直接当作校准后的真实违约概率；
- 当前模型产物只在本地被忽略的 `models/` 目录保存，不以 HDFS 模型目录冒充可重载产物；
- `cs-test.csv` 标签为空，只能用于后续无标签回放，未参与 S3 训练、调参或评估；
- `row_id` 和 `SeriousDlqin2yrs` 不得成为模型特征；
- MySQL 当前使用 `.env` 配置的本地账号，最小权限账号属于后续工程增强；
- `.env`、原始 CSV、`.venv`、JDBC JAR、`models/` 和 `dist/` 不提交；密码只从 `.env`/进程环境读取；
- 过程记录以阶段唯一开发日志和实验报告提纲为准；不采集或保留项目截图；
- YARN Application ID、运行时间、临时目录、HDFS part UUID 和 Spark 模型目录随机后缀不可逐字复现。

## 当前阻塞项

- 无技术阻塞；
- 等待用户审阅 S3 开发日志、实验报告提纲和实际结果并明确验收；
- S3 提交等待用户在当前对话中的明确授权；
- `cluster.sh` 的 MySQL `stop/start` 仍可能需要用户在交互终端提供 sudo 密码。

## 下一步动作

1. 用户查看 S3 开发日志与 `reports/s3/experiment-report-outline.md`，核对固定计数、候选比较、MySQL 回读、重载、YARN 成功状态、GBT 差异和安全边界；
2. 用户确认 S3 验收后，将 S3 状态从“待验收”改为“已完成”，冻结 S3 开发日志，并按要求撰写正式实验报告；
3. 如用户决定提交 S3，需在当前对话中明确授权；AI 才可执行提交，且不自动推送或合并。
4. S4 及后续阶段在 S3 验收前不得开始。

## 相关文档

- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S3 计划：`docs/superpowers/plans/2026-12-15-S3-modeling-comparison.md`
- S3 开发日志：`docs/dev-log/2026-12-15-S3-modeling-comparison.md`
- S3 实验报告提纲：`reports/s3/experiment-report-outline.md`
- S2 计划：`docs/superpowers/plans/2026-12-14-S2-cleaning-eda.md`
- S2 开发日志：`docs/dev-log/2026-12-14-S2-cleaning-eda.md`
- S2 实验报告提纲：`reports/s2/experiment-report-outline.md`
- 实验报告写作指南：`docs/reporting/EXPERIMENT_REPORT_GUIDE.md`
- 数据说明：`docs/data/credit-default-data.md`
