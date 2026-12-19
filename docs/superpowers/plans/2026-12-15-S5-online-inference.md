# S5 在线推理实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 使用 Spark Structured Streaming 读取 Kafka 原始 `s4-v1` 事件，加载 S3 保存的完整 `PipelineModel` 执行不重训在线推理，将逐条预测幂等写入 MySQL，并发布到 prediction topic；同时验证批量/流式评分一致性和 checkpoint 恢复。

**Architecture:** `prediction.py` 负责加载模型与元数据、适配模型训练期清洗 SQL、恢复流元数据并生成标准化预测；`streaming_io.py` 负责 Kafka 解析校验、微批编排、MySQL 幂等落库顺序和 prediction topic 发布；`mysql_io.py` 通过 staging 表与唯一键完成幂等合并；`jobs/streaming_app.py` 和 `scripts/run_stream.sh` 提供 local/YARN 运行入口。S5 只做逐条推理，不实现 Watermark、窗口聚合或图表。

**Tech Stack:** Python 3.11、PySpark 3.5.1、Spark Structured Streaming、`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`、Kafka 3.2.1、MySQL 8.x、MySQL Connector/J 8.4.0、pytest 8.3.5、Hadoop/YARN 3.4.3、bash

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

**关联接口与输入：** S3 `models/best_pipeline_model/{pipeline_model,metadata.json}`、S4 `RAW_MESSAGE_SCHEMA`/`PREDICTION_MESSAGE_SCHEMA`、`docs/dev-log/2026-12-15-S4-kafka-replay.md`。

**执行状态：** 已完成（2026-12-16 用户验收；实现提交 `51585d3`）。
**文档状态：** 已冻结（2026-12-19 统一归档；历史执行计划）。

## Global Constraints

- 本计划只推进 S5；不实现 S6 Watermark/窗口聚合、S7 图表、FastAPI、MLflow、Airflow、Docker 或其他范围外增强。
- 流任务只能 `PipelineModel.load()` 并调用 `transform()`；禁止调用 `.fit()`、重新拟合 `Imputer`/`StandardScaler`、重算训练统计量或读取训练数据。
- 推理必须沿用 S3 保存的完整 Pipeline：训练期清洗 SQL、特征派生、`ImputerModel`、`VectorAssembler`、`StandardScalerModel`、分类器均不可绕过。
- S3 清洗 SQL 需要 `row_id` 与 `SeriousDlqin2yrs`，且只投影 `RAW_COLUMNS` 与清洗标志，会丢失 Kafka 流元数据。适配层必须用批次内唯一的内部 `row_id` 调用同一 `PipelineModel`，再按该键恢复原始 `application_id`、`event_time`、`ingest_time`；占位标签不得作为特征、入库字段或预测消息字段。
- 原始消息必须严格匹配 `RAW_MESSAGE_SCHEMA` 和 `schema_version="s4-v1"`；预测消息必须严格匹配 `PREDICTION_MESSAGE_SCHEMA` 的 9 个字段与顺序，版本沿用 `PREDICTION_MESSAGE_SCHEMA_VERSION`，不得夹带 `row_id`、标签、原始特征或调试列。
- 特征字段允许 JSON null，由保存的 `ImputerModel` 处理；`schema_version`、`application_id`、`event_time`、`ingest_time` 缺失、格式错误、JSON 无法解析或版本不符的记录在微批内跳过并计数，不得导致整个流任务崩溃；S5 不新增死信队列。
- `probability_default` 从概率向量第 2 项提取，必须为有限值且位于 `[0, 1]`；`prediction` 固定为 `1` 当且仅当 `probability_default >= metadata.decision_threshold`（当前模型为 `0.67`），不得使用 Spark 分类器默认的 `0.5` 阈值。
- 风险等级固定为：`LOW`（`< 0.20`）、`MEDIUM`（`[0.20, decision_threshold)`）、`HIGH`（`>= decision_threshold`）；当前模型为 `LOW < 0.20`、`MEDIUM [0.20, 0.67)`、`HIGH >= 0.67`，使 `HIGH` 与 `prediction=1` 一致。若元数据阈值不大于 `0.20`，启动校验失败。
- `event_time` 和 `ingest_time` 保留原始 ISO-8601 字符串；`prediction_time` 在每个微批的 driver 上按真实处理时钟生成一次，格式固定为 `KAFKA_TIMESTAMP_FORMAT`，不得用 `event_time` 代替。
- `application_id` 由 S4 固定为 `cs-test-{row_id}`，循环回放会重复。MySQL 业务唯一键固定为 `(application_id, model_version)`，同一键只保留首次成功提交的行，不覆盖历史结果；这样同一模型版本的循环回放不产生重复记录，同时为未来模型版本留出独立记录。
- MySQL 是幂等权威结果；prediction topic 是 at-least-once 事件流。微批先完成 MySQL 幂等写入，再发布 prediction topic；若 Kafka 发布或 checkpoint 提交失败，批次重试可能重复发布 Kafka 消息，但不会在 MySQL 产生重复行。不得宣称跨 MySQL/Kafka 的 exactly-once。
- 每次有效推理都发布到 prediction topic（包括循环回放和重试重发），消息 key 固定为 UTF-8 `application_id`，供 S6 继续按事件时间处理；下游如需去重可使用该 key。
- MySQL 密码只来自 `.env` 或进程环境；不得写入 YAML、日志、摘要、预测消息、文档或 Git。所有日志只记录批次计数、错误类别和状态，不打印原始特征或凭据。
- checkpoint 路径必须可配置且唯一；`startingOffsets` 只在 checkpoint 不存在时生效，已有 checkpoint 必须从已提交 offset 恢复。checkpoint 位于 Git 忽略目录或 HDFS，不作为项目证据提交。
- 单条预测量和修复后只按约定验证路径执行：每任务运行定向测试；代码/配置稳定后运行一次完整 pytest；真实 Kafka+MySQL 与 YARN 验证在代码稳定后执行一次，相关改动失败时再复验。仅文档或计划变更不运行 pytest。

## Key Interfaces and Decisions

- `credit_default.config.StreamingConfig`：`checkpoint_path: str = "data/checkpoints/stream_predictions"`、`trigger_interval_seconds: int = 5`、`starting_offsets: str = "earliest"`；非法路径、非正间隔或非 `earliest|latest` 抛 `ValueError`。作为 `AppConfig.streaming` 的默认字段追加，缺失 YAML 节保持旧配置兼容。
- `credit_default.prediction.LoadedPredictionModel`：保存已加载的 `PipelineModel`、`model_version`、`decision_threshold`、`feature_columns`；由 `load_prediction_model(model_dir, expected_model_version=None)` 校验后返回。
- `credit_default.prediction.predict_dataframe(input_df, model, *, prediction_time) -> DataFrame`：输入包含唯一非空 `row_id`、S4 信封字段与 10 个原始特征；输出严格为 `PREDICTION_MESSAGE_COLUMNS` 顺序的 9 列。内部添加空标签、调用 `model.pipeline.transform()`、按 `row_id` 恢复元数据并完成概率、阈值和风险等级计算。
- `credit_default.mysql_io.write_stream_predictions(batch_df, config: MySQLConfig) -> int`：输入 9 列预测结果；返回本次实际新增行数。内部先清空并写入 `stream_predictions_stage`，再通过 MySQL JDBC 执行幂等合并；不新增 Python MySQL 客户端依赖。
- `credit_default.streaming_io.decode_raw_messages(kafka_df) -> DataFrame`：显式解析 Kafka value，保留 Kafka 坐标并生成唯一内部 `row_id`，同时输出原始 S4 字段和有效性标记。
- `credit_default.streaming_io.process_micro_batch(batch_df, batch_id, *, model, config, write_mysql, publish_predictions) -> BatchSummary`：统一微批入口，可注入落库与发布函数以测试调用顺序和失败传播；`BatchSummary` 至少包含输入数、有效数、无效数、MySQL 新增数、Kafka 发布数。
- MySQL 表：`stream_predictions` 保存预测契约 9 个字段，主键 `(application_id, model_version)`；`stream_predictions_stage` 为无主键的内部暂存表，列与预测契约一致。表内时间字段保留 ISO-8601 字符串，不在 S5 引入隐式时区转换。
- 批次内同一 `(application_id, model_version)` 出现多次时，按最小 `event_time` 保留一条进入 MySQL；跨批次已有行由 `INSERT IGNORE` 保持首次成功提交结果不变。
- `jobs/streaming_app.py` CLI 固定支持 `--config`、`--checkpoint-path`、`--starting-offsets`、`--once`；默认按 `trigger_interval_seconds` 持续运行，`--once` 使用 `availableNow=True` 供确定性验证。
- `scripts/run_stream.sh` 固定加载项目 `.venv` Python、MySQL JDBC JAR、Kafka connector 3.5.1 和 `lib/kafka/ivy`，支持 `configs/local.yaml` 与 `configs/yarn.yaml`；不自动删除或重置 checkpoint。

## Review Focus

- 模型适配：S3 首段 SQL 会丢弃流元数据；测试必须覆盖清洗/特征阶段未被绕过、占位标签不进入特征以及输出元数据完整恢复。
- 概率与边界：必须使用元数据阈值 `0.67`，覆盖 `< 0.20`、`= 0.20`、`< 0.67`、`= 0.67`、`> 0.67` 的分类与风险边界。
- 输入异常：区分“允许缺失的可空特征”与“必须存在的信封字段”，畸形 JSON 和错误版本只跳过并计数，不得终止查询。
- 幂等与双写：覆盖同批重复、跨批重复、MySQL 失败不发布 Kafka、Kafka 失败不提交批次以及重试后的 MySQL 行数稳定性。
- checkpoint 与并发：同一检查点重启不得重复消费已提交 offset；staging 表仅允许单个 S5 流查询写入，须在运行说明中明确该操作约束。

## Tasks

### Task 1: 流式配置、模型加载与预测契约

**Outcome:** 能从 S3 产物加载完整 `PipelineModel` 与元数据，并对原始消息形状的输入生成严格 9 列预测结果。

**Files:**
- Modify: `src/credit_default/config.py`, `configs/local.yaml`, `configs/yarn.yaml`
- Create: `src/credit_default/prediction.py`
- Modify: `tests/test_config.py`
- Create: `tests/test_prediction.py`

**关键行为与接口:**
- 实现 `StreamingConfig`、`AppConfig.streaming` 和配置校验；旧 YAML 缺省 `streaming` 节仍可加载。
- 实现 `LoadedPredictionModel`、`load_prediction_model()`；校验 `metadata.json` 必需字段、`feature_columns == MODEL_FEATURE_COLUMNS`、标签列隔离、阈值范围和 `model_version`，加载 `pipeline_model/` 的 `PipelineModel` 且不训练。
- 实现 `predict_dataframe()`：要求输入含唯一非空 `row_id`；添加空标签列供保存的清洗 SQL 使用；调用完整 Pipeline；按 `row_id` 恢复 S4 信封字段；使用元数据阈值分类、风险边界、`prediction_time` 和 `model_version` 生成严格顺序输出。
- 对概率向量做长度/空值/有限值/范围检查；概率无效时抛错，不静默写坏数据。

**Targeted verification:**
- `.venv/bin/python -m pytest tests/test_config.py tests/test_prediction.py -q`
- 测试覆盖模型未重新拟合、原清洗与特征阶段被调用、流元数据恢复、默认 `0.5` 分类被阈值 `0.67` 覆盖、完整风险边界和输出 Schema 顺序。

**Completion condition:** 上述定向测试通过，且在不读取训练集的前提下可对合成原始消息生成符合 `PREDICTION_MESSAGE_SCHEMA` 的结果。

### Task 2: MySQL 预测表与幂等写入

**Outcome:** `stream_predictions` 具备唯一业务键，同一批次重跑或重复回放不会产生重复预测行。

**Files:**
- Modify: `sql/schema.sql`, `scripts/init_mysql.sh`, `src/credit_default/mysql_io.py`
- Modify: `tests/test_mysql_io.py`, `tests/test_mysql_scripts.sh`

**关键行为与接口:**
- 在 `sql/schema.sql` 新增 `stream_predictions` 与 `stream_predictions_stage`；预测表主键为 `(application_id, model_version)`，时间字段为 `VARCHAR(40)`，阶段表不设唯一键。
- 更新 `scripts/init_mysql.sh` 校验新表并保持重复执行幂等，不修改 S2/S3 既有表。
- 实现 `write_stream_predictions()`：校验输入 9 列；以 Spark JDBC 覆盖清空并写入 stage；通过项目 JDBC 驱动在 driver 执行批次内去重和 `INSERT IGNORE` 合并，返回实际新增行数；不打印密码或完整 JDBC 选项。
- 批次内按 `(application_id, model_version)` 分区，保留最小 `event_time`（同值按 `ingest_time`、`prediction_time`）的一条；跨批次由主键保证首次提交结果不变。

**Targeted verification:**
- `.venv/bin/python -m pytest tests/test_mysql_io.py -q`
- `bash tests/test_mysql_scripts.sh`
- 测试覆盖 DDL 主键、字段校验、幂等 SQL 语义、非法表名/模式拒绝和脚本不泄露秘密；真实 MySQL 合并验证留给 Task 5 的 opt-in 集成测试。

**Completion condition:** 定向测试通过，`init_mysql.sh` 在已有数据库上可重复执行，且 `write_stream_predictions()` 的重复执行契约由测试固定。

### Task 3: Kafka 解码、微批编排与批流一致性

**Outcome:** 流式微批能从原始 topic 解析并过滤无效记录，对有效记录统一调用预测入口，按既定顺序落 MySQL 并发布 prediction topic。

**Files:**
- Create: `src/credit_default/streaming_io.py`
- Create: `tests/test_streaming_io.py`

**关键行为与接口:**
- `decode_raw_messages()` 使用显式 `RAW_MESSAGE_SCHEMA` 解码；生成 `topic:partition:offset` 形式的唯一 `row_id`；校验版本、必填信封字段以及 `event_time`/`ingest_time` 可按 `KAFKA_TIMESTAMP_FORMAT` 解析；保留原始时间字符串。
- 无效记录不进入模型、不落库、不发 prediction topic，只计入 `invalid_count`；特征 null 仍为有效记录。
- `process_micro_batch()` 生成一次批次级 `prediction_time`；对有效记录调用 `predict_dataframe()`；先调用 `write_stream_predictions()`，成功后把全部有效预测以 `application_id` 为 key、严格 9 字段 JSON 为 value 发布到 prediction topic；任一外部写入失败必须向上抛出，使当前批次不提交 checkpoint。
- 发布 JSON 不得包含额外字段；发布数量为有效预测数，MySQL 新增数可小于发布数。

**Targeted verification:**
- `.venv/bin/python -m pytest tests/test_streaming_io.py -q`
- 测试覆盖畸形 JSON、空 value、错误 `schema_version`、缺失必填字段、缺失特征仍可预测、空批次、exact prediction payload/key、MySQL 失败时不发布、发布失败时抛出异常。
- 用同一组合成原始消息分别执行批量 `predict_dataframe()` 与微批路径，断言预测类别/风险等级完全一致、概率最大绝对误差不超过 `1e-6`。

**Completion condition:** 定向测试通过；微批编排不复制模型或特征逻辑，批量与流式共用同一预测函数。

### Task 4: 流式应用入口与运行脚本

**Outcome:** 可通过统一 CLI 和脚本在 local 或 YARN 上启动/单次运行在线推理查询，并输出可核对的状态与批次摘要。

**Files:**
- Create: `jobs/streaming_app.py`
- Create: `scripts/run_stream.sh`
- Create: `tests/test_streaming_app.py`, `tests/test_s5_scripts.sh`
- Modify: `README.md`

**关键行为与接口:**
- `jobs/streaming_app.py` 固定 SparkSession、读取 `kafka` 格式、订阅 `config.kafka.raw_topic`、`foreachBatch(process_micro_batch)`、配置 `checkpointLocation`；默认 `processingTime`，`--once` 使用 `availableNow`。
- 启动前一次性加载模型和元数据，不创建训练对象；打印实际 `application_id`、批次摘要和退出状态，打印内容不含特征值与密码。
- 参数、配置或 checkpoint 校验失败退出码 2；运行失败退出码 1；用户中断时停止流查询与 Spark，退出码 130。
- `scripts/run_stream.sh` 支持 `--help`、`configs/local.yaml`/`configs/yarn.yaml` 及透传 job 参数；依次初始化 MySQL、校验 JDBC、打包源码，再以 `.venv` Python 提交 Spark，固定 Kafka connector 3.5.1、JDBC JAR 和 `lib/kafka/ivy`。
- README 只补充 S5 启动前置条件、运行命令、checkpoint 复用规则和 staging 单写入约束。

**Targeted verification:**
- `.venv/bin/python -m pytest tests/test_streaming_app.py -q`
- `bash tests/test_s5_scripts.sh`
- `bash -n scripts/run_stream.sh`
- 测试覆盖参数校验、`--once` 触发选择、退出码、脚本固定依赖、禁止 `set -x`/密码泄漏和 README 命令引用。

**Completion condition:** 定向测试和 Shell 契约通过，`run_stream.sh --help` 可读且不会在参数校验失败时提交 Spark 作业。

### Task 5: 真实集成、checkpoint 恢复与阶段文档

**Outcome:** 在真实 Kafka、MySQL 和 S3 模型产物上验证 S5 主链路、重复回放幂等、批流一致和 checkpoint 重启，并形成阶段记录。

**Files:**
- Create: `tests/integration/test_s5_streaming.py`
- Create (仅在 S5 正式启动后): `docs/dev-log/2026-12-15-S5-online-inference.md`, `reports/s5/experiment-report-outline.md`
- Modify: `docs/dev-log/INDEX.md`, `docs/PROJECT_STATE.md`

**关键行为与验证:**
- 新增 `RUN_S5_INTEGRATION=1` opt-in 集成测试；使用独立临时 raw/prediction topic、临时 checkpoint 和合成 `s4-v1` 事件，避免污染 S4 真实回放数据。
- 真实链路验证：模型从 `models/best_pipeline_model` 加载；MySQL 新增行数与有效输入一致；prediction topic 消息 key、字段全集、字段顺序、`model_version`、`event_time`、`prediction_time` 符合契约。
- 重复回放验证：再次发送同一批 `application_id` 后，MySQL 行数不增加，新增计数为 0；prediction topic 允许继续收到新事件，证明 MySQL 幂等和 Kafka at-least-once 语义分别成立。
- checkpoint 验证：同一 checkpoint 先处理一批、再追加新消息后重启，第二次只处理新增 offset，不重复消费旧消息；更换 checkpoint 重放同一批时 MySQL 仍不产生重复行。
- 批流一致性验证：对同一合成输入执行批量预测与真实流式预测，按业务记录比较，`prediction` 和 `risk_band` 完全一致，`probability_default` 最大绝对误差 `<= 1e-6`。
- 代码稳定后执行一次完整 pytest；执行一次 `RUN_S5_INTEGRATION=1` 真实集成；执行一次 YARN S5 单次运行并记录实际 YARN Application ID、最终状态、MySQL 与 prediction topic 增量。
- 开发日志按事实记录命令、退出码、计数、失败/修复、接口前后变化和 AI 声明；只维护 `reports/s5/experiment-report-outline.md`，不得创建 evidence 目录、编号日志或截图。

**Completion condition:** 真实 Kafka+MySQL、checkpoint 重启、重复回放、批流一致、YARN 单次运行和完整测试均有真实结果；S5 已于 2026-12-16 验收完成并冻结日志。

## Acceptance Criteria

> 以下为开发完成后的自检结果；S5 已于 2026-12-16 经用户验收完成。

- [x] S5 仅在用户验收 S4 后启动，且没有实现 S6 Watermark/窗口、S7 图表或范围外技术。
- [x] 流任务只加载并调用 S3 完整 `PipelineModel`，没有重训、重复拟合或绕过清洗/特征阶段。
- [x] 原始 `s4-v1` 消息可解析；缺失可空特征可预测，信封字段错误或畸形 JSON 被跳过并计数，任务不崩溃。
- [x] MySQL 预测记录随有效事件持续新增，记录包含 `application_id`、`event_time`、`ingest_time`、`prediction_time`、概率、类别、风险等级和 `model_version`。
- [x] prediction topic 消息严格符合 9 字段 `PREDICTION_MESSAGE_SCHEMA`，key 为 `application_id`，且不泄漏标签、原始特征或内部列。
- [x] 同一输入批量与流式预测的类别和风险等级完全一致，概率最大绝对误差不超过 `1e-6`。
- [x] 循环回放或批次重试不会增加 MySQL 重复行；MySQL 为幂等权威结果，Kafka 重复投递限制已明确记录。
- [x] 同一 checkpoint 重启只处理新 offset；checkpoint 丢失或重复回放时 MySQL 仍不产生重复记录。
- [x] 定向测试、完整 pytest、真实 Kafka+MySQL 集成和 YARN 单次运行均记录真实命令与结果；未泄露密码或大产物。
- [x] 阶段日志、实验报告提纲、索引和项目状态按项目约定维护；S5 已于 2026-12-16 验收完成。

> 验收记录：S5 已于 2026-12-16 经用户验收完成；实现提交为 `51585d3`。
