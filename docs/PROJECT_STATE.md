# 项目当前状态

> 本文件只记录“现在”的状态。阶段开发历史写入对应阶段的唯一开发日志，详细验证结果以开发日志为准。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S7 图表与端到端联调
- 阶段状态：待验收
- 当前有效主线：S0—S6 已完成并验收；S7 实现与验证已完成，等待用户明确验收
- 最后更新：2026-12-19
- 开发模式：分阶段开发；一个阶段只维护一篇开发日志
- 过程记录：开发过程写入阶段唯一开发日志；`reports/<stage>/` 只维护 `experiment-report-outline.md`，不创建 evidence、编号日志或截图目录
- 技术方案：模块化批流一体方案 B
- Git 当前分支：`main`
- 当前本地提交：`04e5756`（S7 图表与端到端联调实施计划，包含 S7 实现、测试与文档）
- Git remote：`origin`；`origin/main=0140412`，当前 `main` 领先 1 个本地提交
- 当前未提交范围：本次文档规范化修改与历史资料冻结标记；未获得当前对话中的 Git 提交授权，未执行 `git commit`
- 文档冻结范围：S0—S6 开发日志、阶段计划和报告提纲已冻结；S7 仍待验收，尚未冻结
- 交接方式：不另建独立交接文档；当前交接入口为 `docs/PROJECT_STATE.md`、索引和阶段日志/计划

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 阶段完成情况

| 阶段 | 状态 | 实现提交或集成说明 | 开发日志 |
|---|---|---|---|
| S0 项目基线与环境 | 已完成 | `0ef002a` | [S0](dev-log/2026-12-12-S0-foundation.md) |
| S1 数据与 Schema | 已完成 | 已合并到 `main` | [S1](dev-log/2026-12-13-S1-data-schema.md) |
| S2 清洗与 EDA | 已完成 | `cee59f2`（合并 `7725e69`） | [S2](dev-log/2026-12-14-S2-cleaning-eda.md) |
| S3 建模与对比 | 已完成 | `320819a` | [S3](dev-log/2026-12-15-S3-modeling-comparison.md) |
| S4 模拟流与 Kafka | 已完成 | `4c93edf` | [S4](dev-log/2026-12-15-S4-kafka-replay.md) |
| S5 在线推理 | 已完成 | `51585d3` | [S5](dev-log/2026-12-15-S5-online-inference.md) |
| S6 Watermark 与窗口聚合 | 已完成 | `0140412` | [S6](dev-log/2026-12-16-S6-watermark-windows.md) |
| S7 图表与端到端联调 | 待验收 | `04e5756` | [S7](dev-log/2026-12-16-S7-dashboard-e2e.md) |

S0—S6 均已完成实现、验证和用户验收；S7 已完成实现、验证和最终完整测试，当前只等待用户复核与明确验收。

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
- 课程交付材料整理。

## 当前有效接口

- 数据/Schema：`credit_default.schemas.RAW_CSV_SCHEMA`、`RAW_MESSAGE_SCHEMA`、`PREDICTION_MESSAGE_SCHEMA`、`RAW_MESSAGE_COLUMNS`、`PREDICTION_MESSAGE_COLUMNS`、`WINDOW_METRIC_COLUMNS`、`KAFKA_TIMESTAMP_FORMAT`、`RISK_BANDS`；
- 配置与 MySQL：`credit_default.config.AppConfig`、`SplitConfig`、`MySQLConfig`、`ModelConfig`、`KafkaConfig`、`ReplayConfig`、`StreamingConfig`、`WindowConfig`、`DashboardConfig`、`AppConfig.window`、`AppConfig.dashboard`、`load_config()`、`mysql_environ()`；
- S2：`cleaning.build_cleaning_sql()`、`clean_applications()`、`summarize_cleaning()`、`mysql_io.write_dataframe()`、`read_table()`；
- S3：`features.build_feature_stages()`、`model_artifacts.write_model_artifacts()`、`verify_reloaded_pipeline()`、`model_builder`、`evaluation`；
- S4：`replay.load_test_rows()`、`build_raw_event()`、`encode_raw_record()`、`kafka_producer.run_replay_producer()`、`jobs/replay_producer.py`、`scripts/init_kafka_topics.sh`、`scripts/run_replay_producer.sh`、`scripts/run_kafka_smoke.sh`；
- S5：`prediction.LoadedPredictionModel`、`load_prediction_model()`、`predict_dataframe()`、`mysql_io.write_stream_predictions()`、`streaming_io.BatchSummary`、`decode_raw_messages()`、`process_micro_batch()`、`build_prediction_kafka_records()`、`publish_prediction_messages()`、MySQL `stream_predictions` / `stream_predictions_stage`、`jobs/streaming_app.py`、`scripts/run_stream.sh`；
- S6：`credit_default.window_aggregation.decode_prediction_messages()`、`build_window_aggregation()`、`WindowBatchSummary`、`process_window_batch()`、`credit_default.mysql_io.write_stream_window_metrics()`、`STREAM_WINDOW_METRICS_TABLE` / `STREAM_WINDOW_METRICS_STAGE_TABLE`、MySQL `stream_window_metrics` / `stream_window_metrics_stage`、`jobs/window_app.py`、`scripts/run_window.sh`；
- S7：`dashboard.queries.check_database()`、`fetch_dashboard_snapshot()`、`DashboardDatabaseError`、`dashboard.app.create_app()`、`/`、`/healthz`、`/api/dashboard`、`scripts/run_dashboard.sh`、`scripts/run_e2e_demo.sh`。

## 已确认环境与验证基线

- 工作区：`/home/bieaz/credit-default-prediction`，分支 `main`，当前本地提交 `04e5756`；`origin/main=0140412`；
- 运行环境：Python 3.11 / PySpark 3.5.1 / pytest 8.3.5 / kafka-python 3.0.13 / Flask 3.1.2 / PyMySQL[rsa] 1.1.2；Spark 3.5.1、Scala 2.12.18、OpenJDK 11.0.31、Hadoop/YARN 3.4.3、Kafka 3.2.1、MySQL 8.x；
- Kafka topic：`credit_applications`、`credit_predictions`、`credit_applications_smoke`，默认 1 partition / 1 replica；
- S2—S6 均有本地/YARN、MySQL、Kafka、checkpoint 或真实集成验证记录，详见各阶段开发日志；
- S7 定向测试：Task 1 `211 passed`，Task 2 `10 passed`，Shell 契约 `[PASS] S7 shell and README contracts`；
- S7 真实集成：`RUN_S7_INTEGRATION=1` 测试 `1 passed, 218 warnings in 581.93s`，真实链路产生 `11` 条预测与 `4` 个已完成窗口，Flask 重启后除 `generated_at` 外快照一致，真实浏览器无外部资源请求；
- S7 修复后本地演示：`observed_predictions=40 observed_windows=0`，退出码 `0`；该演示只证明预测增量，窗口链路以真实集成测试为准；
- S7 最终完整 pytest：`540 passed, 6 skipped, 340 warnings in 234.71s`；
- 本次仅修改文档，未修改代码、测试或配置，因此按 `AGENTS.md` 不重复执行 pytest。

## 未完成事项

- [ ] S7 用户验收与开发日志冻结（当前保持“待验收”）；
- [ ] S7 正式实验报告按报告提纲撰写；
- [ ] S7 之后的工作范围需用户另行确认，不预设后续阶段；
- [ ] `docs/BACKLOG.md` 中的可选工程增强。

## 当前风险、边界与阻塞项

- 无已知技术阻塞；S7 已进入“待验收”，等待用户复核；
- Dashboard 只读访问 `stream_predictions` 与 `stream_window_metrics`，所有查询均按当前 `model_version` 过滤；连接或查询失败只返回脱敏错误，不泄漏 SQL、连接串、密码或堆栈；
- Dashboard 不启动 Spark/JVM、不读取 staging 表、不写数据库；页面静态资源完全离线，不依赖 CDN；
- S7 演示脚本只停止自己启动的 Flask 与流进程，不创建、删除、清空或重置既有 Kafka topic、checkpoint 或 MySQL 数据；改参重跑必须使用新 checkpoint 与隔离事件区间；
- S7 演示脚本在 `latest` 起点下会等待 S5/S6 流查询初始化后再回放；脚本成功条件为预测数或窗口数任一增量，本轮本地演示只有预测增量，窗口链路以真实集成测试结果为准；
- 后续未使用的 S4/S5/S6 边界继续有效：`event_time` 是模拟时间，不是原始业务时间；`ingest_time` 是发送前真实系统时间；S6 Watermark 和窗口划分只能使用 `event_time`；
- prediction topic 为 at-least-once；S6 在 Watermark 状态范围内去重、超期事件由 Spark 丢弃并记录，不新增 DLQ，不宣称 Kafka、Spark、MySQL 端到端 exactly-once；
- MySQL 窗口表以 `(window_start, window_end, model_version)` 幂等并保留首次成功结果；`stream_window_metrics_stage` 只允许单个 S6 窗口查询写入；脚本不得自动删除或重置 checkpoint；
- 修改 `window_duration` 或 `watermark_delay` 必须使用新 checkpoint 和隔离事件范围，不能复用旧 checkpoint；
- `--once` 的 `availableNow` 只处理启动时已有数据；若没有更晚事件推进 Watermark，末尾窗口保持待完成是预期行为；
- 模型目录、checkpoint、summary、原始数据、JAR、`.env` 与运行日志不得写入文档或提交 Git；
- 集群 MySQL `stop/start` 在非交互环境可能需要人工提供 sudo 权限。

## 下一步动作

1. 用户复核 S7 实现、开发日志、实验报告提纲与验证结果；验收前不将 S7 标记为“已完成”；
2. 用户明确验收 S7 后冻结 S7 开发日志，并同步更新阶段状态、日志索引、计划索引和报告提纲状态；
3. 任何 Git commit 都需要用户在当前对话中明确授权；提交前报告文件范围、建议信息和验证结果；
4. 固定最终提交后，按 S7 报告提纲撰写正式实验报告；
5. S7 后续工作范围由用户另行确认，不预设后续阶段。

## 相关文档

- 文档导航：`docs/README.md`
- 开发日志索引：`docs/dev-log/INDEX.md`
- 计划索引：`docs/superpowers/plans/INDEX.md`
- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S7 计划：`docs/superpowers/plans/2026-12-16-S7-dashboard-e2e.md`
- S7 开发日志：`docs/dev-log/2026-12-16-S7-dashboard-e2e.md`
- S7 实验报告提纲：`reports/s7/experiment-report-outline.md`
- 数据说明：`docs/data/credit-default-data.md`
- 配置说明：`configs/README.md`
- 待做清单：`docs/BACKLOG.md`
