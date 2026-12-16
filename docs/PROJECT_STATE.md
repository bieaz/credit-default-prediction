# 项目当前状态

> 本文件只记录“现在”的状态。阶段开发历史写入对应阶段的唯一开发日志。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S6 Watermark 与窗口聚合
- 阶段状态：待验收
- 最后更新：2026-12-16
- 当前开发模式：分阶段开发；一个阶段只维护一篇开发日志
- 过程记录规则：开发过程写入阶段唯一开发日志；`reports/<stage>/` 的人工维护文件只保留 `experiment-report-outline.md`，不保存编号证据日志或截图
- 技术方案：模块化批流一体方案 B
- Git 当前分支：`main`
- 当前 `HEAD`：`51585d3`（`S5 在线推理实施计划`，包含 S5 计划、实现、测试与文档）
- Git remote：无；尚未推送
- S5：2026-12-16 经用户明确验收完成；S5 实现与验证文档已包含在 `51585d3`，S5 日志冻结更新待提交
- S4：2026-12-15 经用户明确验收完成；实现包含在 `4c93edf`，验收记录已包含在 `51585d3`，S4 日志已冻结
- S3：2026-12-15 经用户明确验收完成；S3 日志已冻结
- S2：已验收完成；实现提交 `cee59f2` 已合并到 `main`，S2 日志已冻结
- S1/S0：均已验收完成
- 当前未提交范围：S5 验收状态文档更新、S6 实施计划与计划索引、S6 唯一开发日志与实验报告提纲、S6 代码/配置/脚本/测试/README 及项目状态文档；未获得当前对话中的 Git 提交授权，未执行 `git commit`

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 当前阶段目标与范围

S6 在用户明确验收 S5 后启动，已完成实现与真实验证，当前处于“待验收”。阶段目标与范围如下：

- 保留 S5 推理入口与 `StreamingConfig`，新增独立 `WindowConfig`、`jobs/window_app.py` 与 `scripts/run_window.sh`；
- 只消费 `credit_predictions` topic，严格校验 9 字段预测契约并过滤无效记录；
- 以 `event_time` 为唯一事件时间，在 Spark Structured Streaming 中声明 Watermark、按 `(application_id, model_version, event_time)` 去重，并按窗口与 `model_version` 聚合；
- 输出固定 9 列窗口指标，以 `append` 模式在窗口结束后发射，并通过 staging + `INSERT IGNORE` 幂等写入 MySQL `stream_window_metrics`；
- 记录各 state operator 的 Watermark 丢弃计数，验证窗口结束输出、迟到丢弃、checkpoint 恢复和改参重跑，并完成一次真实 Kafka+MySQL 与 YARN 单次运行验证。

S6 不包含：

- 修改 S5 推理、原始 topic 消费、`stream_predictions` 写入或 prediction topic 发布行为；
- DLQ、监控系统或端到端 exactly-once 声明；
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
- [x] S5 验证：定向测试与脚本契约通过；完整 pytest `401 passed, 4 skipped`；真实 Kafka+MySQL 集成 `1 passed`（Run A `2` 有效/`1` 无效、MySQL 新增 `2`；Run B 同 checkpoint 仅处理新增 `1` 条；Run C 新 checkpoint 重放 `5` 条有效且 MySQL 新增 `0`；批量/流式一致）；YARN 单次运行 `FINISHED / SUCCEEDED`（MySQL 增量 `2`、prediction topic 增量 `2`）；
- [x] S5 于 2026-12-16 经用户明确验收完成，开发日志已冻结。
- [x] S6 Task 1—Task 5：完成独立 `WindowConfig`、固定窗口结果契约与 MySQL 10 表契约、prediction 严格解码与 Watermark 去重/窗口聚合、MySQL 幂等写入、独立窗口入口/脚本/README、真实集成与阶段文档；
- [x] S6 验证：定向测试与脚本契约通过；完整 pytest `483 passed, 5 skipped`；真实 Kafka+MySQL 集成 `1 passed`（未完成窗口不写、推进后仅输出已完成窗口、Watermark 内去重、迟到丢弃、checkpoint 恢复、新 checkpoint 幂等重放、改参 5 秒窗口总数 4、旧 checkpoint 指纹不变）；YARN 单次运行 `application_1797389235374_0002` 最终 `FINISHED / SUCCEEDED`（MySQL `0 → 2`，批次摘要 `2` 窗口、新增 `2` 行）；
- [x] S6 开发任务与真实验证完成，状态更新为“待验收”。

## 未完成

- [ ] S6 用户验收（当前“待验收”；用户明确验收后才可标记“已完成”并冻结日志）；
- [ ] S4、S5、S6 正式实验报告（按约定在对应阶段验收并固定最终提交后撰写）；
- [ ] 当前未提交改动的 Git 提交（需用户明确授权；无 remote，不推送或合并）；
- [ ] S7—S8 后续阶段（S6 验收前不启动）。

## 当前有效接口

- 数据/Schema：`credit_default.schemas.RAW_CSV_SCHEMA`、`RAW_MESSAGE_SCHEMA`、`PREDICTION_MESSAGE_SCHEMA`、`RAW_MESSAGE_COLUMNS`、`PREDICTION_MESSAGE_COLUMNS`、`WINDOW_METRIC_COLUMNS`、`KAFKA_TIMESTAMP_FORMAT`、`RISK_BANDS`；
- 配置与 MySQL：`credit_default.config.AppConfig`、`SplitConfig`、`MySQLConfig`、`ModelConfig`、`KafkaConfig`、`ReplayConfig`、`StreamingConfig`、`WindowConfig`、`AppConfig.window`、`load_config()`、`mysql_environ()`；
- S2：`cleaning.build_cleaning_sql()`、`clean_applications()`、`summarize_cleaning()`、`mysql_io.write_dataframe()`、`read_table()`；
- S3：`features.build_feature_stages()`、`model_artifacts.write_model_artifacts()`、`verify_reloaded_pipeline()`、`model_builder`、`evaluation`；
- S4：`replay.load_test_rows()`、`build_raw_event()`、`encode_raw_record()`、`kafka_producer.run_replay_producer()`、`jobs/replay_producer.py`、`scripts/init_kafka_topics.sh`、`scripts/run_replay_producer.sh`、`scripts/run_kafka_smoke.sh`；
- S5：`prediction.LoadedPredictionModel`、`load_prediction_model()`、`predict_dataframe()`、`mysql_io.write_stream_predictions()`、`streaming_io.BatchSummary`、`decode_raw_messages()`、`process_micro_batch()`、`build_prediction_kafka_records()`、`publish_prediction_messages()`、MySQL `stream_predictions` / `stream_predictions_stage`、`jobs/streaming_app.py`、`scripts/run_stream.sh`；
- S6：`credit_default.window_aggregation.decode_prediction_messages()`、`build_window_aggregation()`、`WindowBatchSummary`、`process_window_batch()`、`credit_default.mysql_io.write_stream_window_metrics()`、`STREAM_WINDOW_METRICS_TABLE` / `STREAM_WINDOW_METRICS_STAGE_TABLE`、MySQL `stream_window_metrics` / `stream_window_metrics_stage`、`jobs/window_app.py`、`scripts/run_window.sh`。

## 已确认环境与验证基线

- 工作区：`/home/bieaz/credit-default-prediction`，分支 `main`，`HEAD=51585d3`，无 remote；
- Python 3.11 / PySpark 3.5.1 / pytest 8.3.5 / kafka-python 3.0.13；Spark 3.5.1、Scala 2.12.18、OpenJDK 11.0.31、Hadoop/YARN 3.4.3、Kafka 3.2.1、MySQL 8.x；
- Kafka topic：`credit_applications`、`credit_predictions`、`credit_applications_smoke`，1 partition / 1 replica；
- S4 checkpoint smoke 恢复：`3 → 3 → 5`；真实回放 100 条成功、0 失败；S4 不向 prediction topic 发布消息；
- S5 完整 pytest `401 passed, 4 skipped`，真实 Kafka+MySQL 集成 `1 passed`，YARN 单次运行 `FINISHED / SUCCEEDED`；S5 真实验证使用独立临时 topic/checkpoint，结束后已清理；
- S6 定向测试与脚本契约通过；完整 pytest `483 passed, 5 skipped`；真实 Kafka+MySQL 集成 `1 passed`；YARN 单次运行 `application_1797389235374_0002` 最终 `FINISHED / SUCCEEDED`，MySQL 增量 `2`；真实验证使用隔离临时 topic/checkpoint，结束后已清理；
- `.env`、原始数据、JAR、`lib/kafka/`、模型、checkpoint、summary 与日志均被 Git 忽略；
- `reports/s4/`、`reports/s5/` 仅包含 `experiment-report-outline.md`；S6 报告提纲建立后也只保留提纲，不创建 `evidence/` 或截图目录。

## 当前风险、边界与阻塞项

- 无已知技术阻塞；S6 开发任务与真实验证已完成，当前等待用户验收；
- 当前未获得 Git 提交授权，不能执行 `git commit`；
- `event_time` 是模拟时间，不是原始业务时间；`ingest_time` 是发送前真实系统时间；S6 Watermark 和窗口划分只能使用 `event_time`；
- prediction topic 为 at-least-once；S6 在 Watermark 状态范围内去重、超期事件由 Spark 丢弃并记录，不新增 DLQ，不宣称 Kafka、Spark、MySQL 端到端 exactly-once；
- MySQL 窗口表以 `(window_start, window_end, model_version)` 幂等并保留首次成功结果；`stream_window_metrics_stage` 只允许单个 S6 窗口查询写入；脚本不得自动删除或重置 checkpoint；
- 修改 `window_duration` 或 `watermark_delay` 必须使用新 checkpoint 和隔离事件范围，不能复用旧 checkpoint；
- `--once` 的 `availableNow` 只处理启动时已有数据；若没有更晚事件推进 Watermark，末尾窗口保持待完成是预期行为；
- 模型目录、checkpoint、summary、原始数据、JAR 与 `.env` 不得写入文档或提交 Git；
- 集群 MySQL `stop/start` 在非交互环境可能需要人工提供 sudo 权限。

## 下一步动作

1. 等待用户复核 S6 实现、开发日志与真实验证结果并明确是否验收；验收前不启动 S7，也不将 S6 标记为“已完成”；
2. 用户验收后冻结 S6 开发日志，并根据用户是否明确授权决定是否提交当前改动；未经授权不执行 `git commit`；
3. 最终提交固定后，按 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md` 撰写 S4、S5、S6 正式实验报告；
4. S7 仅在 S6 明确验收后启动。

## 相关文档

- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S6 计划：`docs/superpowers/plans/2026-12-15-S6-watermark-windows.md`
- S6 开发日志：`docs/dev-log/2026-12-16-S6-watermark-windows.md`
- S6 实验报告提纲：`reports/s6/experiment-report-outline.md`
- S5 计划：`docs/superpowers/plans/2026-12-15-S5-online-inference.md`
- S5 开发日志：`docs/dev-log/2026-12-15-S5-online-inference.md`
- S5 实验报告提纲：`reports/s5/experiment-report-outline.md`
- S4 开发日志：`docs/dev-log/2026-12-15-S4-kafka-replay.md`
- S4 实验报告提纲：`reports/s4/experiment-report-outline.md`
- S3 开发日志：`docs/dev-log/2026-12-15-S3-modeling-comparison.md`
- 数据说明：`docs/data/credit-default-data.md`
- 实验报告写作指南：`docs/reporting/EXPERIMENT_REPORT_GUIDE.md`
