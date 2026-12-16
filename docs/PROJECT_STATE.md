# 项目当前状态

> 本文件只记录“现在”的状态。阶段开发历史写入对应阶段的唯一开发日志。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S7 图表与端到端联调
- 阶段状态：待验收
- 最后更新：2026-12-16
- 当前开发模式：分阶段开发；一个阶段只维护一篇开发日志
- 过程记录规则：开发过程写入阶段唯一开发日志；`reports/<stage>/` 的人工维护文件只保留 `experiment-report-outline.md`，不保存编号证据日志或截图
- 技术方案：模块化批流一体方案 B
- Git 当前分支：`main`
- 当前 `HEAD`：`0140412`（`S6 Watermark 与窗口聚合实施计划`，包含 S6 计划、实现、测试与文档）
- Git remote：`origin`；`main` 与 `origin/main` 同步
- S6：2026-12-16 经用户明确验收完成；S6 实现、测试与文档包含在 `0140412`，S6 日志已冻结
- S7：2026-12-16 完成 Task 1—Task 4 的实现、定向与完整测试、真实集成和本地演示；当前“待验收”，开发日志尚未冻结，改动未提交
- S5：2026-12-16 经用户明确验收完成；S5 实现与验证文档包含在 `51585d3`，验收状态更新包含在 `0140412`
- S4：2026-12-15 经用户明确验收完成；实现包含在 `4c93edf`，验收记录已包含在 `51585d3`，S4 日志已冻结
- S3：2026-12-15 经用户明确验收完成；S3 日志已冻结
- S2：已验收完成；实现提交 `cee59f2` 已合并到 `main`，S2 日志已冻结
- S1/S0：均已验收完成
- 当前未提交范围：S6 验收记录与 S7 计划/索引；S7 配置与依赖、Dashboard 实现、测试、运行/演示脚本、README、开发日志、实验报告提纲与项目状态文档；未获得当前对话中的 Git 提交授权，未执行 `git commit`

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 当前阶段目标与范围

S7 在用户明确验收 S6 后启动，当前处于“待验收”。阶段目标与范围如下：

- 新增冻结 `DashboardConfig`，提供 Flask 服务端 JSON API 与完全离线的本地 ECharts 页面；
- Dashboard 只读查询 MySQL `stream_predictions` 和 `stream_window_metrics`，按 `config.model.model_version` 过滤，不启动 Spark、不写数据库；
- 页面展示当前模型指标、风险分布、最近窗口趋势、最新窗口九项指标和最近预测，每 2 秒轮询并正确处理空库与数据库故障；
- 提供 `scripts/run_dashboard.sh` 与受控 `scripts/run_e2e_demo.sh`，演示脚本只管理自身子进程，不清理或重置既有 topic、checkpoint 与 MySQL 数据；
- 通过真实 Kafka → S5 → prediction topic → S6 → MySQL → Flask Dashboard 验证连续刷新、Flask 重启恢复，以及新 checkpoint 下改参重跑的新旧窗口共存。

S7 不包含：

- 修改 S5 推理逻辑、S6 Watermark/窗口语义、Kafka 消息契约或既有 MySQL 表结构；
- 读取 staging 表、写入 MySQL、启动 Spark/JVM 或依赖外网 CDN；
- FastAPI、MLflow、Airflow、Docker、监控平台、登录权限、Node 构建链或复杂前端框架；
- S8 交付材料（报告、PPT、视频与提交包）。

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
- [x] S6 于 2026-12-16 经用户明确验收完成，S6 日志已冻结；S6 实现与验证包含在提交 `0140412`。
- [x] S7 Task 1—Task 4：完成 `DashboardConfig` 与只读查询层、Flask JSON API 与完全离线 ECharts 页面、Dashboard/端到端演示脚本、真实 Kafka→S5→S6→MySQL→Dashboard 集成与浏览器轮询验证；
- [x] S7 验证：Task 1 定向 `211 passed`；Task 2 `10 passed`；Shell 契约 `[PASS] S7 shell and README contracts`；真实 S7 集成 `1 passed`（`581.93s`，`11` 条预测、`4` 个新旧窗口共存、Flask 重启一致、无外部资源请求）；修复流查询就绪竞态后的本地演示 `observed_predictions=40 observed_windows=0`；最终完整 pytest `540 passed, 6 skipped`；临时 topic、目录与 MySQL 行已清理，默认 topic offset 未变。

## 未完成

- [ ] S7 用户验收与开发日志冻结（当前保持“待验收”）；
- [ ] S4、S5、S6、S7 正式实验报告（按约定在对应阶段验收并固定最终提交后撰写）；
- [ ] 当前未提交改动的 Git 提交（需用户明确授权；获得授权前不执行 `git commit`）；
- [ ] S8 后续阶段（S7 验收前不启动）。

## 当前有效接口

- 数据/Schema：`credit_default.schemas.RAW_CSV_SCHEMA`、`RAW_MESSAGE_SCHEMA`、`PREDICTION_MESSAGE_SCHEMA`、`RAW_MESSAGE_COLUMNS`、`PREDICTION_MESSAGE_COLUMNS`、`WINDOW_METRIC_COLUMNS`、`KAFKA_TIMESTAMP_FORMAT`、`RISK_BANDS`；
- 配置与 MySQL：`credit_default.config.AppConfig`、`SplitConfig`、`MySQLConfig`、`ModelConfig`、`KafkaConfig`、`ReplayConfig`、`StreamingConfig`、`WindowConfig`、`DashboardConfig`、`AppConfig.window`、`AppConfig.dashboard`、`load_config()`、`mysql_environ()`；
- S2：`cleaning.build_cleaning_sql()`、`clean_applications()`、`summarize_cleaning()`、`mysql_io.write_dataframe()`、`read_table()`；
- S3：`features.build_feature_stages()`、`model_artifacts.write_model_artifacts()`、`verify_reloaded_pipeline()`、`model_builder`、`evaluation`；
- S4：`replay.load_test_rows()`、`build_raw_event()`、`encode_raw_record()`、`kafka_producer.run_replay_producer()`、`jobs/replay_producer.py`、`scripts/init_kafka_topics.sh`、`scripts/run_replay_producer.sh`、`scripts/run_kafka_smoke.sh`；
- S5：`prediction.LoadedPredictionModel`、`load_prediction_model()`、`predict_dataframe()`、`mysql_io.write_stream_predictions()`、`streaming_io.BatchSummary`、`decode_raw_messages()`、`process_micro_batch()`、`build_prediction_kafka_records()`、`publish_prediction_messages()`、MySQL `stream_predictions` / `stream_predictions_stage`、`jobs/streaming_app.py`、`scripts/run_stream.sh`；
- S6：`credit_default.window_aggregation.decode_prediction_messages()`、`build_window_aggregation()`、`WindowBatchSummary`、`process_window_batch()`、`credit_default.mysql_io.write_stream_window_metrics()`、`STREAM_WINDOW_METRICS_TABLE` / `STREAM_WINDOW_METRICS_STAGE_TABLE`、MySQL `stream_window_metrics` / `stream_window_metrics_stage`、`jobs/window_app.py`、`scripts/run_window.sh`。
- S7：`dashboard.queries.check_database()`、`fetch_dashboard_snapshot()`、`DashboardDatabaseError`、`dashboard.app.create_app()`、`/`、`/healthz`、`/api/dashboard`、`scripts/run_dashboard.sh`、`scripts/run_e2e_demo.sh`（含流查询就绪等待与 `--startup-timeout`）。

## 已确认环境与验证基线

- 工作区：`/home/bieaz/credit-default-prediction`，分支 `main`，`HEAD=0140412`，remote `origin`，`main` 与 `origin/main` 同步；
- Python 3.11 / PySpark 3.5.1 / pytest 8.3.5 / kafka-python 3.0.13；Spark 3.5.1、Scala 2.12.18、OpenJDK 11.0.31、Hadoop/YARN 3.4.3、Kafka 3.2.1、MySQL 8.x；
- Kafka topic：`credit_applications`、`credit_predictions`、`credit_applications_smoke`，1 partition / 1 replica；
- S4 checkpoint smoke 恢复：`3 → 3 → 5`；真实回放 100 条成功、0 失败；S4 不向 prediction topic 发布消息；
- S5 完整 pytest `401 passed, 4 skipped`，真实 Kafka+MySQL 集成 `1 passed`，YARN 单次运行 `FINISHED / SUCCEEDED`；S5 真实验证使用独立临时 topic/checkpoint，结束后已清理；
- S6 定向测试与脚本契约通过；完整 pytest `483 passed, 5 skipped`；真实 Kafka+MySQL 集成 `1 passed`；YARN 单次运行 `application_1797389235374_0002` 最终 `FINISHED / SUCCEEDED`，MySQL 增量 `2`；真实验证使用隔离临时 topic/checkpoint，结束后已清理；
- S7 定向测试与 Shell 契约通过；真实 Kafka→S5→S6→MySQL→Dashboard 集成 `1 passed`（`11` 条预测、`4` 个窗口、Flask 重启一致、Firefox 无头浏览器轮询）；最终完整 pytest `540 passed, 6 skipped, 340 warnings in 234.71s`；修复后本地演示 `observed_predictions=40 observed_windows=0`，隔离资源已清理；
- `.env`、原始数据、JAR、`lib/kafka/`、模型、checkpoint、summary 与日志均被 Git 忽略；
- `reports/s4/`、`reports/s5/`、`reports/s6/` 与已建立的 `reports/s7/` 仅包含 `experiment-report-outline.md`，不创建 `evidence/`、编号日志或截图目录。

## 当前风险、边界与阻塞项

- 无已知技术阻塞；S7 已进入“待验收”，等待用户复核；
- 当前未获得 Git 提交授权，不能执行 `git commit`；
- Dashboard 只读访问 `stream_predictions` 与 `stream_window_metrics`，所有查询均按当前 `model_version` 过滤；连接或查询失败只返回脱敏错误，不泄漏 SQL、连接串、密码或堆栈；
- Dashboard 不启动 Spark/JVM、不读取 staging 表、不写数据库；页面静态资源完全离线，不依赖 CDN；
- S7 演示脚本只停止自己启动的 Flask 与流进程，不创建、删除、清空或重置既有 Kafka topic、checkpoint 或 MySQL 数据；改参重跑必须使用新 checkpoint 与隔离事件区间；
- S7 演示脚本在 `latest` 起点下会等待 S5/S6 流查询初始化后再回放；脚本成功条件为预测数或窗口数任一增量，本轮本地演示只有预测增量，窗口链路以真实集成测试结果为准；
- 后续未使用的 S4/S5/S6 边界继续有效：`event_time` 是模拟时间，不是原始业务时间；`ingest_time` 是发送前真实系统时间；S6 Watermark 和窗口划分只能使用 `event_time`；
- prediction topic 为 at-least-once；S6 在 Watermark 状态范围内去重、超期事件由 Spark 丢弃并记录，不新增 DLQ，不宣称 Kafka、Spark、MySQL 端到端 exactly-once；
- MySQL 窗口表以 `(window_start, window_end, model_version)` 幂等并保留首次成功结果；`stream_window_metrics_stage` 只允许单个 S6 窗口查询写入；脚本不得自动删除或重置 checkpoint；
- 修改 `window_duration` 或 `watermark_delay` 必须使用新 checkpoint 和隔离事件范围，不能复用旧 checkpoint；
- `--once` 的 `availableNow` 只处理启动时已有数据；若没有更晚事件推进 Watermark，末尾窗口保持待完成是预期行为；
- 模型目录、checkpoint、summary、原始数据、JAR 与 `.env` 不得写入文档或提交 Git；
- 集群 MySQL `stop/start` 在非交互环境可能需要人工提供 sudo 权限。

## 下一步动作

1. 用户复核 S7 实现、开发日志、实验报告提纲与验证结果；验收前不将 S7 标记为“已完成”，不启动 S8；
2. 用户验收后冻结 S7 开发日志；任何 Git commit 都需要用户在当前对话中明确授权，提交前报告文件范围、建议信息和验证结果；
3. 固定最终提交后，按 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md` 撰写 S4、S5、S6、S7 正式实验报告；
4. S7 验收和提交完成后再评估并启动 S8。

## 相关文档

- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S7 计划（待验收）：`docs/superpowers/plans/2026-12-16-S7-dashboard-e2e.md`
- S7 开发日志：`docs/dev-log/2026-12-16-S7-dashboard-e2e.md`
- S7 实验报告提纲：`reports/s7/experiment-report-outline.md`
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
