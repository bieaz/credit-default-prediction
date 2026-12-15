# 项目当前状态

> 本文件只记录“现在”的状态。阶段开发历史写入对应阶段的唯一开发日志。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S4 模拟流与 Kafka
- 阶段状态：待验收
- 最后更新：2026-12-15
- 当前开发模式：分阶段开发；一个阶段只维护一篇开发日志
- 过程记录规则：开发过程写入阶段唯一开发日志；`reports/<stage>/` 的人工维护文件只保留 `experiment-report-outline.md`，不保存编号证据日志或截图
- 技术方案：模块化批流一体方案 B
- Git 当前分支：`main`
- 当前 `HEAD`：`320819a`（`S3 建模与对比`），与工作区实际 `HEAD` 一致
- Git remote：无；尚未推送
- S3：2026-12-15 经用户明确验收完成；S3 日志已冻结；S3 实现已包含在 `320819a`，验收/冻结记录尚未提交
- S2：已验收完成；实现提交 `cee59f2` 已合并到 `main`，S2 日志已冻结
- S1/S0：均已验收完成
- 当前未提交范围：S3 验收/冻结文档改动，以及全部 S4 实现、测试、配置、脚本和文档；未获得当前对话中的 Git 提交授权，未执行 `git commit`

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 当前阶段目标与范围

S4 已在用户明确验收 S3 后启动，目标是：

- 先在真实 YARN 上验证 Spark Kafka connector 的最小链路与 checkpoint 恢复；
- 固定 Kafka/replay 配置、原始与预测消息契约；
- 将无标签 `cs-test.csv` 转换为带确定性模拟事件时间与真实 `ingest_time` 的 `s4-v1` JSON 事件；
- 通过独立 Python 生产者逐条等待 broker ack 回放到 Kafka，并记录 topic、offset、吞吐量与 send-to-ack 延迟；
- 幂等初始化 topic，完成真实 Kafka 回放、集成测试和阶段文档。

S4 不包含：

- S5 模型加载、Structured Streaming 业务推理、MySQL 预测写入或 prediction topic 发布；
- S6 Watermark 与窗口聚合；
- S7 图表或 Dashboard；
- FastAPI、MLflow、Airflow、Docker 或其他范围外增强。

## 已完成

- [x] S0 项目基线与环境，用户验收；
- [x] S1 数据与 Schema，用户验收；
- [x] S2 清洗与 EDA，用户验收；实现提交 `cee59f2` 已合并到 `main`；
- [x] S3 建模与对比，用户于 2026-12-15 明确验收；S3 日志已冻结；
- [x] S4 Task 1：固定 connector `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`，YARN smoke 三次运行均 `FINISHED / SUCCEEDED`，checkpoint 恢复 `3 → 3 → 5`；
- [x] S4 Task 2：`KafkaConfig`、`ReplayConfig`、`AppConfig.kafka/replay` 与消息 Schema/常量，旧 YAML 兼容；
- [x] S4 Task 3：无标签测试集读取、`application_id`/`event_time`/`ingest_time` 生成与严格 JSON 编码；
- [x] S4 Task 4：受控 producer、限速器、摘要指标、9 参数 CLI、退出码 0/1/2/130、运行脚本与依赖锁定 `kafka-python==3.0.13`；
- [x] S4 Task 5：三个 topic 幂等初始化、100 条真实回放、真实 Kafka 集成测试与 README；
- [x] S4 Task 6：唯一开发日志、报告提纲、索引与项目状态更新；
- [x] 最终验证：完整 pytest `307 passed, 3 skipped`，真实 Kafka 集成测试 `1 passed`，Shell/集群/语法/差异检查全部通过；
- [x] 安全与忽略检查：`scripts/cluster.sh` 未修改；`.env`、原始 CSV、JAR、模型、checkpoint、summary 与日志均被忽略；未创建 `reports/s4/evidence/` 或截图目录；
- [x] 当前阶段状态停在“待验收”，S4 未标记为“已完成”，S5 尚未开始。

## 未完成

- [ ] 用户审阅 S4 开发日志、报告提纲、真实验证结果与边界限制，并明确验收 S4；验收前 S4 日志不冻结；
- [ ] S4 正式实验报告（按约定在用户验收 S4、固定最终提交并重新执行最终流程后撰写）；
- [ ] S3 验收/冻结记录与全部 S4 改动的 Git 提交（需用户在当前对话中明确授权；当前未执行 `git commit`，无 remote，不推送或合并）；
- [ ] S5—S8 后续阶段（S4 验收前不启动）。

## 当前有效接口

前序阶段有效基础：

- 数据/Schema：`credit_default.schemas.RAW_CSV_SCHEMA`、`RAW_COLUMNS`、`FEATURE_COLUMNS`、`ID_COLUMN`、`LABEL_COLUMN`、`credit_default.data.read_raw_csv()`；
- 配置与 MySQL：`credit_default.config.AppConfig`、`SplitConfig`、`MySQLConfig`、`ModelConfig`、`load_config()`、`mysql_environ()`；
- S2：`cleaning.build_cleaning_sql()`、`clean_applications()`、`summarize_cleaning()`、`splitting.assign_dataset_split()`、`split_dataframe()`、`eda.build_eda_tables()`、`eda_reporting.write_eda_outputs()`、`mysql_io.write_dataframe()`、`read_table()`、`scripts/run_batch_eda.sh`；
- S3：`features.MODEL_FEATURE_COLUMNS`、`build_feature_sql()`、`build_feature_stages()`、`imbalance.add_class_weights()`、`evaluation` 指标/阈值接口、`model_builder.train_and_compare()`、`model_artifacts.write_model_artifacts()`、`verify_reloaded_pipeline()`、`jobs/train_model.py`、`scripts/run_train.sh`。

S4 新增/变更接口：

- 配置：`credit_default.config.KafkaConfig`（bootstrap、raw/prediction/smoke topic、partitions、replication_factor）、`ReplayConfig`（aware `start_time`、事件间隔、迟到概率/延迟、seed、rate）、`AppConfig.kafka`/`AppConfig.replay`；缺失配置节时使用默认值，非法值抛 `ValueError`；`load_config()` 支持 Kafka 环境变量覆盖；
- 消息契约：`RAW_MESSAGE_SCHEMA`/`RAW_MESSAGE_COLUMNS`（14 字段）、`PREDICTION_MESSAGE_SCHEMA`/`PREDICTION_MESSAGE_COLUMNS`（9 字段）、`RAW_MESSAGE_SCHEMA_VERSION`/`PREDICTION_MESSAGE_SCHEMA_VERSION = "s4-v1"`、`KAFKA_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"`、`RISK_BANDS = ("LOW", "MEDIUM", "HIGH")`；
- 回放模块：`credit_default.replay.ReplayRow`、`load_test_rows()`、`application_id_for_row()`、`format_kafka_timestamp()`、`EventTimeGenerator`、`build_raw_event()`、`encode_raw_record()`；
- 生产者模块：`credit_default.kafka_producer.KafkaProducerLike`、`KafkaFutureLike`、`RateLimiter`、`iter_replay_rows()`、`run_replay_producer()`；
- 回放 CLI：`jobs/replay_producer.py` 与 `scripts/run_replay_producer.sh`，支持 `--config`、`--input-path`、`--bootstrap-servers`、`--topic`、`--rate`、`--limit`、`--loop`、`--seed`、`--summary-path`；退出码约定为成功 `0`、发送/确认失败 `1`、参数/配置/输入校验失败 `2`、用户中断 `130`；
- 运行脚本：`scripts/init_kafka_topics.sh [configs/local.yaml|configs/yarn.yaml]`（幂等创建 3 个 topic，不删除或修改已有 topic）、`scripts/run_kafka_smoke.sh [configs/yarn.yaml]`（仅允许 `spark.master=yarn`）、`jobs/kafka_connector_smoke.py`。

关键固定边界：

- 原始消息只包含 4 个元数据字段和 10 个无标签特征，不含 `row_id`、`SeriousDlqin2yrs`、`dataset_split`、`class_weight` 或 S3 派生特征；
- `application_id = cs-test-{row_id}`；循环回放保持 ID 不变且 `sequence` 跨循环递增；
- `event_time` 是按配置和 seed 生成的模拟/虚拟时间；`ingest_time` 是每条消息调用 `producer.send()` 前的真实带时区系统时间；两者均不进入模型特征；
- 生产者单条在途、逐条等待 ack；吞吐与延迟仅代表该受控回放口径。

## 当前运行与验证事实

- 环境：Python 3.11.18、PySpark 3.5.1、pytest 8.3.5、`kafka-python==3.0.13`、Spark 3.5.1、Scala 2.12.18、OpenJDK 11.0.31、Hadoop/YARN 3.4.3、Kafka 3.2.1、MySQL 8.x；
- YARN connector smoke：`application_1797342182028_0001`（3 条）、`application_1797342182028_0002`（3 条）、`application_1797342182028_0003`（5 条），最终均为 `FINISHED / SUCCEEDED`；YARN Application ID 和运行时间为可变标识；
- topic：`credit_applications`、`credit_predictions`、`credit_applications_smoke` 均为 1 partition / 1 replica；重复执行初始化脚本时均报告 `[EXISTS]`，未删除、修改或重建；
- 当前 Kafka end offset（最终复验后实际查询）：`credit_applications` 为 `p0=110`、合计 `110`；`credit_predictions` 为 `p0=0`、合计 `0`；`credit_applications_smoke` 为 `p0=5`、合计 `5`；raw offset 为可变运行状态，包含历史 100 条真实回放与历史/本次 opt-in 集成测试共 10 条合成 fixture；
- 100 条真实回放：`attempted=100`、`succeeded=100`、`failed=0`、`interrupted=false`、`duration_seconds=4.956341203999727`、`throughput_messages_per_second=20.17617348847993`；`send_to_ack_latency_ms` 为 `min=2.5603169997339137`、`mean=4.09465643004296`、`p50=3.783101999943028`、`p95=5.670065999765939`、`p99=10.871849000068323`、`max=13.226541999756591`；
- 回放期间 prediction topic end offset 未增加（S4 保持 `0` 增量）；未加载模型、未写 MySQL、未发布预测消息；
- 最终测试：`PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q` → `307 passed, 3 skipped, 340 warnings in 164.25s`，退出码 0；
- 真实 Kafka 集成测试：`RUN_KAFKA_INTEGRATION=1 ... pytest tests/integration/test_s4_kafka.py -q` → `1 passed, 218 warnings in 1.05s`，退出码 0；
- `bash tests/test_s4_scripts.sh` → `[PASS] S4 shell contracts`；`bash tests/test_cluster_script.sh` → `[PASS] cluster.sh 帮助与整体状态检查通过`；`bash -n scripts/*.sh`、`test ! -e reports/s4/evidence`、`git diff --check` 均无输出且退出码 0；
- `bash scripts/cluster.sh status` → HDFS、YARN、ZooKeeper、Kafka、MySQL 五项 `OK`，退出码 0；
- 安全/忽略检查：候选文本文件扫描未发现真实秘密泄漏，唯一命中为既有 `tests/test_train_model.py` 的合成测试占位口令（用于断言不泄漏）；`scripts/cluster.sh` 无差异；`.env`、`data/raw/*`、`data/replay/*`、`lib/jdbc/*.jar`、`lib/kafka/`、`models/*`、`logs/` 均被 Git 忽略；`reports/s4/` 仅含 `experiment-report-outline.md`。

## 当前风险、边界与阻塞项

- 无技术阻塞；当前唯一阶段门槛是用户验收 S4；
- S4 技术实现与验证完成，但阶段状态必须保持“待验收”，不得由 AI 自行标记“已完成”；
- 当前未获得当前对话中的 Git 提交授权，不能执行 `git commit`；无 remote，不推送或合并；
- `event_time` 是模拟时间，不是原始业务时间；`ingest_time` 是发送前的真实系统时间；二者均不进入模型特征；
- 受控回放吞吐是单条在途、逐条 ack 的吞吐，不是 Kafka 峰值吞吐；send-to-ack 延迟不是 Kafka→Spark→MySQL 端到端延迟；
- raw topic 的累计 end offset 会随真实回放和 opt-in 集成测试变化；prediction topic 在 S4 保持 `0` 增量；
- `cs-test.csv` 标签列为空，S4 不用于有监督评估；S5 仍需保持标签隔离与幂等写入约束；
- 集群 MySQL `stop/start` 在非交互环境可能需要人工提供 sudo 权限；当前 `status` 检查通过；
- `.env`、原始数据、Kafka/JDBC JAR、模型、checkpoint、summary 和日志不得写入文档或提交 Git。

## 下一步动作

1. 用户审阅 S4 开发日志、`reports/s4/experiment-report-outline.md`、最终测试结果、YARN smoke、topic/offset、回放摘要与安全边界，并明确是否验收 S4；
2. 用户验收后，再将 S4 状态改为“已完成”并冻结 S4 日志；正式实验报告在固定最终提交并重新执行最终流程后撰写；
3. 如用户决定提交当前改动，需在当次对话中明确授权具体提交；AI 仅在获得授权后执行 `git commit`，不自动推送或合并；
4. S4 验收前不启动 S5，也不实现模型加载、Structured Streaming 业务推理、MySQL 预测写入或 prediction topic 发布。

## 相关文档

- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S4 计划：`docs/superpowers/plans/2026-12-15-S4-kafka-replay.md`
- S4 开发日志：`docs/dev-log/2026-12-15-S4-kafka-replay.md`
- S4 实验报告提纲：`reports/s4/experiment-report-outline.md`
- S3 开发日志：`docs/dev-log/2026-12-15-S3-modeling-comparison.md`
- S3 实验报告提纲：`reports/s3/experiment-report-outline.md`
- 数据说明：`docs/data/credit-default-data.md`
- 实验报告写作指南：`docs/reporting/EXPERIMENT_REPORT_GUIDE.md`
