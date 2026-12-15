# 项目当前状态

> 本文件只记录“现在”的状态。阶段开发历史写入对应阶段的唯一开发日志。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S5 在线推理
- 阶段状态：待验收
- 最后更新：2026-12-15
- 当前开发模式：分阶段开发；一个阶段只维护一篇开发日志
- 过程记录规则：开发过程写入阶段唯一开发日志；`reports/<stage>/` 的人工维护文件只保留 `experiment-report-outline.md`，不保存编号证据日志或截图
- 技术方案：模块化批流一体方案 B
- Git 当前分支：`main`
- 当前 `HEAD`：`4c93edf`（`S4 模拟流与 Kafka`），与工作区实际 `HEAD` 一致
- Git remote：无；尚未推送
- S4：2026-12-15 经用户明确验收完成；S4 实现已包含在 `4c93edf`，S4 日志已冻结，验收/冻结记录尚未提交
- S3：2026-12-15 经用户明确验收完成；S3 日志已冻结；S3 实现已包含在 `320819a`
- S2：已验收完成；实现提交 `cee59f2` 已合并到 `main`，S2 日志已冻结
- S1/S0：均已验收完成
- 当前未提交范围：S4 验收/冻结文档、S5 计划与计划索引、S5 唯一开发日志与实验报告提纲、S5 实现及测试改动；未获得当前对话中的 Git 提交授权，未执行 `git commit`

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 当前阶段目标与范围

S5 已在用户明确验收 S4 后启动并完成实现与真实验证，当前等待用户验收。阶段目标与范围如下：

- 消费 Kafka 原始 `s4-v1` 事件，严格解码并跳过/计数无效记录；
- 加载 S3 保存的完整 `PipelineModel` 与元数据，不重训、不重新拟合、不读取训练集；
- 复用保存的清洗与特征阶段生成预测，按元数据阈值分类并输出固定风险等级；
- 将 9 字段预测契约幂等写入 MySQL `stream_predictions`，并发布到 prediction topic；
- 以同一 checkpoint 重启只消费新 offset，验证重复回放幂等、批量/流式一致性和真实 Kafka+MySQL+YARN 链路。

S5 不包含：

- S6 Watermark 与窗口聚合；
- S7 图表或 Dashboard；
- FastAPI、MLflow、Airflow、Docker 或其他范围外增强。

## 已完成

- [x] S0 项目基线与环境，用户验收；
- [x] S1 数据与 Schema，用户验收；
- [x] S2 清洗与 EDA，用户验收；实现提交 `cee59f2` 已合并到 `main`；
- [x] S3 建模与对比，用户于 2026-12-15 明确验收；S3 日志已冻结；
- [x] S4 模拟流与 Kafka，用户于 2026-12-15 明确验收；S4 日志已冻结；
- [x] S4 最终验证：完整 pytest `307 passed, 3 skipped`，真实 Kafka 集成测试 `1 passed`，三次 YARN connector smoke 均 `FINISHED / SUCCEEDED`，checkpoint 恢复 `3 → 3 → 5`；
- [x] S5 Task 1—Task 5：完成流式配置与完整 `PipelineModel` 推理、MySQL 幂等写入、Kafka 微批编排、流式入口/脚本、真实集成和阶段文档；
- [x] S5 验证：定向测试与脚本契约通过；完整 pytest `401 passed, 4 skipped`；真实 Kafka+MySQL 集成 `1 passed`（Run A `2` 有效/`1` 无效、MySQL 新增 `2`；Run B 同 checkpoint 仅处理新增 `1` 条；Run C 新 checkpoint 重放 `5` 条有效且 MySQL 新增 `0`；批量/流式一致）；YARN 单次运行 `FINISHED / SUCCEEDED`（MySQL 增量 `2`、prediction topic 增量 `2`）。

## 未完成

- [ ] 等待用户复核 S5 实现、文档与真实验证结果并明确验收；验收前不得标记“已完成”或冻结 S5 开发日志；
- [ ] S4 与 S5 正式实验报告（按约定在用户验收并固定最终提交后撰写）；
- [ ] 当前未提交改动的 Git 提交（需用户明确授权；无 remote，不推送或合并）；
- [ ] S6—S8 后续阶段（S5 验收前不启动）。

## 当前有效接口

- 数据/Schema：`credit_default.schemas.RAW_CSV_SCHEMA`、`RAW_MESSAGE_SCHEMA`、`PREDICTION_MESSAGE_SCHEMA`、`RAW_MESSAGE_COLUMNS`、`PREDICTION_MESSAGE_COLUMNS`、`KAFKA_TIMESTAMP_FORMAT`、`RISK_BANDS`；
- 配置与 MySQL：`credit_default.config.AppConfig`、`SplitConfig`、`MySQLConfig`、`ModelConfig`、`KafkaConfig`、`ReplayConfig`、`StreamingConfig`、`load_config()`、`mysql_environ()`；
- S2：`cleaning.build_cleaning_sql()`、`clean_applications()`、`summarize_cleaning()`、`mysql_io.write_dataframe()`、`read_table()`；
- S3：`features.build_feature_stages()`、`model_artifacts.write_model_artifacts()`、`verify_reloaded_pipeline()`、`model_builder`、`evaluation`；
- S4：`replay.load_test_rows()`、`build_raw_event()`、`encode_raw_record()`、`kafka_producer.run_replay_producer()`、`jobs/replay_producer.py`、`scripts/init_kafka_topics.sh`、`scripts/run_replay_producer.sh`、`scripts/run_kafka_smoke.sh`；
- S5：`prediction.LoadedPredictionModel`、`load_prediction_model()`、`predict_dataframe()`、`mysql_io.write_stream_predictions()`、`streaming_io.BatchSummary`、`decode_raw_messages()`、`process_micro_batch()`、`build_prediction_kafka_records()`、`publish_prediction_messages()`、MySQL `stream_predictions` / `stream_predictions_stage`、`jobs/streaming_app.py`、`scripts/run_stream.sh`。

## 已确认环境与验证基线

- 工作区：`/home/bieaz/credit-default-prediction`，分支 `main`，`HEAD=4c93edf`，无 remote；
- Python 3.11 / PySpark 3.5.1 / pytest 8.3.5 / kafka-python 3.0.13；Spark 3.5.1、Scala 2.12.18、OpenJDK 11.0.31、Hadoop/YARN 3.4.3、Kafka 3.2.1、MySQL 8.x；
- Kafka topic：`credit_applications`、`credit_predictions`、`credit_applications_smoke`，1 partition / 1 replica；
- S4 checkpoint smoke 恢复：`3 → 3 → 5`；真实回放 100 条成功、0 失败；S4 不向 prediction topic 发布消息；
- S5 真实验证使用独立临时 topic/checkpoint，结束后已清理；S5 Task 5 复核 HDFS、YARN、ZooKeeper、Kafka、MySQL 五项 `status` 均为 `[OK]`；
- `.env`、原始数据、JAR、`lib/kafka/`、模型、checkpoint、summary 与日志均被 Git 忽略；
- `reports/s4/` 仅包含 `experiment-report-outline.md`；`reports/s5/experiment-report-outline.md` 已创建，不创建 `evidence/` 或截图目录。

## 当前风险、边界与阻塞项

- 无技术阻塞；S5 已实现并通过真实集成验证，当前等待用户明确验收，验收前不得标记“已完成”或冻结日志；
- 当前未获得 Git 提交授权，不能执行 `git commit`；
- `event_time` 是模拟时间，不是原始业务时间；`ingest_time` 是发送前真实系统时间；二者均不进入模型特征；
- MySQL 以 `(application_id, model_version)` 幂等并保留首次成功结果；Kafka 为 at-least-once，重试可能重复发布 prediction topic，但不得在 MySQL 产生重复行，不宣称跨系统 exactly-once；
- `stream_predictions_stage` 仅允许单个 S5 流查询写入；脚本不得自动删除或重置 checkpoint；
- 模型目录、checkpoint、summary、原始数据、JAR 与 `.env` 不得写入文档或提交 Git；
- 集群 MySQL `stop/start` 在非交互环境可能需要人工提供 sudo 权限；2026-12-15 S5 Task 5 复核五项 `status` 检查通过。

## 下一步动作

1. 等待用户复核 S5 实现、开发日志、实验报告提纲及真实验证结果，并明确是否验收 S5；
2. 验收前不启动 S6—S8，不执行 `git commit`；
3. 验收后按用户授权处理提交并固定最终提交，再按报告指南完成 S4/S5 正式实验报告。

## 相关文档

- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S5 计划：`docs/superpowers/plans/2026-12-15-S5-online-inference.md`
- S5 开发日志：`docs/dev-log/2026-12-15-S5-online-inference.md`
- S5 实验报告提纲：`reports/s5/experiment-report-outline.md`
- S4 开发日志：`docs/dev-log/2026-12-15-S4-kafka-replay.md`
- S4 实验报告提纲：`reports/s4/experiment-report-outline.md`
- S3 开发日志：`docs/dev-log/2026-12-15-S3-modeling-comparison.md`
- 数据说明：`docs/data/credit-default-data.md`
- 实验报告写作指南：`docs/reporting/EXPERIMENT_REPORT_GUIDE.md`
