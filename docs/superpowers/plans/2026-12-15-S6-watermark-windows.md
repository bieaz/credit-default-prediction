# S6 Watermark 与窗口聚合实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 消费 S5 发布的预测事件，以 `event_time` 声明 Watermark、完成窗口聚合，并把已完成的窗口结果幂等写入 MySQL `stream_window_metrics`；同时验证窗口结束输出、迟到数据丢弃、checkpoint 恢复和改参重跑。

**Architecture:** S6 保留 S5 `jobs/streaming_app.py` 不变，新增独立窗口入口 `jobs/window_app.py` 和 `scripts/run_window.sh`，只消费 prediction topic。`window_aggregation.py` 负责预测消息解码校验、事件时间转换、Watermark 内去重、窗口聚合和严格列格式化；`mysql_io.py` 通过 staging 表与 `INSERT IGNORE` 幂等写入；`WindowConfig` 与 `StreamingConfig` 分离并使用独立 checkpoint。窗口核心保持纯 DataFrame 函数，便于测试和未来复用。

**Tech Stack:** Python 3.11、PySpark 3.5.1、Spark Structured Streaming、`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`、Kafka 3.2.1、MySQL 8.x、MySQL Connector/J 8.4.0、pytest 8.3.5、Hadoop/YARN 3.4.3、bash

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

**关联接口与输入：** S5 `credit_predictions` topic、`PREDICTION_MESSAGE_SCHEMA` / `PREDICTION_MESSAGE_SCHEMA_VERSION="s4-v1"`、`KAFKA_TIMESTAMP_FORMAT`、`RISK_BANDS`、`mysql_io` staging 模式；S4 `event_time` 模拟事件时间语义；S5 `docs/dev-log/2026-12-15-S5-online-inference.md` 中的 at-least-once 边界。

**执行状态：** 已完成（2026-12-16 用户验收；实现提交 `0140412`）。S5 已于 2026-12-16 验收完成。
**文档状态：** 已冻结（2026-12-19 统一归档；历史执行计划）。

## 范围与非目标

- 本计划只推进 S6：消费 prediction topic，按事件时间执行 Watermark、去重、窗口聚合和 MySQL 结果写入。
- 不修改 S5 的原始 topic 消费、模型推理、`stream_predictions` 写入和 prediction topic 发布行为；不加载模型、不重训、不从 raw topic 重算预测。
- 不实现 S7 Dashboard、FastAPI、MLflow、Airflow、Docker、监控系统或死信表；迟到数据仅在运行日志中记录，不新增 DLQ。
- 不改变既有 `StreamingConfig` 的默认值和 S5 checkpoint 路径；窗口使用独立 `WindowConfig` 与独立 checkpoint。

## 关键接口与决策

### 1. 入口与配置

- 新增冻结数据类 `WindowConfig`，默认值为：

```yaml
window:
  checkpoint_path: data/checkpoints/stream_windows
  trigger_interval_seconds: 5
  starting_offsets: earliest
  window_duration: "10 seconds"
  watermark_delay: "20 seconds"
```

- `WindowConfig` 校验 checkpoint 路径非空且不含 `.`/`..` 段、`trigger_interval_seconds` 为正整数、`starting_offsets` 为 `earliest|latest`、窗口时长和 Watermark 延迟为正整数加 `seconds|minutes` 的 Spark 间隔字符串。
- `AppConfig` 新增带默认工厂的 `window: WindowConfig`，旧 YAML 缺少 `window` 节时保持可用；`configs/local.yaml` 和 `configs/yarn.yaml` 增加相同 `window` 节。
- `jobs/window_app.py` CLI 固定提供 `--config`、`--checkpoint-path`、`--starting-offsets earliest|latest`、`--window-duration`、`--watermark-delay`、`--once`；`resolve_startup_settings()` 在创建 Spark 前完成全部参数与 checkpoint 校验。
- S6 使用独立窗口入口，而不是修改 S5 `streaming_app.py`：两条流任务的 checkpoint、失败处理和 `--once` 生命周期彼此独立，避免推理微批与窗口微批相互等待；窗口核心函数仍可被未来统一入口复用。

### 2. 输入解码、去重与窗口语义

- 窗口任务只订阅 `config.kafka.prediction_topic`，按 `PREDICTION_MESSAGE_SCHEMA` 显式解码并校验 9 个字段：非空 JSON、版本、`application_id`、`model_version`、三个时间字段格式、概率范围、`prediction` 枚举、`risk_band` 枚举，以及 Kafka key 与 `application_id` 一致性。非法记录标为 `is_valid=false` 后在聚合前过滤，不得使流任务崩溃。
- 唯一事件时间列为 `event_time`，解析为内部 `event_time_ts`；`ingest_time` 和 `prediction_time` 不参与 Watermark 或窗口划分。
- Spark session timezone 固定为 `Asia/Shanghai`。带偏移的 `event_time` 解析为同一 instant，`window_start`/`window_end` 使用 `KAFKA_TIMESTAMP_FORMAT` 输出固定 `+08:00` 字符串，避免 local/YARN 默认时区差异。
- 对有效事件先调用 `withWatermark("event_time_ts", watermark_delay)`，再在 Watermark 状态范围内按 `(application_id, model_version, event_time_ts)` 去重，最后按 `window("event_time_ts", window_duration)` 和 `model_version` 聚合；窗口区间固定为左闭右开 `[start, end)`。
- 输出模式固定为 `append`。窗口只有在 Watermark 达到窗口结束时间后才输出（默认 10s 窗口、20s Watermark 时，后续最大事件时间至少推进到 `window_end + 20s`）；不得使用 `update`/`complete` 模式或处理时间代替事件时间。
- prediction topic 仍是 at-least-once：Watermark 状态保留期内的重复预测事件去重，超过 Watermark 的重复或迟到事件由 Spark 丢弃；不宣称 Kafka、Spark、MySQL 之间的端到端 exactly-once。
- 迟到策略采用 Spark Watermark 自动丢弃 + 日志记录。`StreamingQueryListener` 每个进度事件记录 `batch_id`、`numInputRows` 以及各 state operator 名称、`numRowsTotal` 和 `numRowsDroppedByWatermark`；按算子原样记录，不假设多个算子的计数可直接相加。

### 3. 输出契约与 MySQL

- 窗口结果列固定为 `WINDOW_METRIC_COLUMNS`：`window_start`、`window_end`、`model_version`、`event_count`、`default_count`、`avg_probability_default`、`low_risk_count`、`medium_risk_count`、`high_risk_count`。
- `event_count`/`default_count`/三个风险等级计数统计去重后的预测事件次数，不是唯一申请人数；`default_count` 统计 `prediction=1`，`high_risk_count` 统计 `risk_band='HIGH'`，`avg_probability_default` 为事件概率均值。
- `stream_window_metrics` 使用 `(window_start, window_end, model_version)` 主键，`stream_window_metrics_stage` 使用相同 9 列且无主键；`window_start`/`window_end` 为 `VARCHAR(40)`，计数列为 `BIGINT`，概率均值为 `DOUBLE`。
- `write_stream_window_metrics()` 严格校验 9 列，空批次不触碰表；非空批次先覆盖 staging 表，再执行 `INSERT IGNORE INTO stream_window_metrics (...) SELECT ... FROM stream_window_metrics_stage`，返回 MySQL 实际新增行数。重复微批、重放或新 checkpoint 不产生重复窗口行，保留首次成功提交结果。
- staging 表只允许单个 S6 窗口流查询写入。修改 `window_duration` 或 `watermark_delay` 会改变查询计划，不得复用同一 checkpoint；验证改参时使用新 checkpoint 和隔离的 topic 或事件时间范围，脚本不得自动删除或重置 checkpoint。
- `--once` 使用 `availableNow` 只处理启动时已有数据。若没有更晚的事件推进 Watermark，末尾窗口会继续处于待完成状态，这是预期行为；验证时需发送足够晚的事件推进 Watermark。

## Global Constraints

- 只有用户明确验收 S5 后才能开始 S6；S5 验收前不修改其实现、状态或开发日志。
- Kafka connector 固定为 `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`，MySQL JDBC 固定为 `mysql-connector-j-8.4.0.jar`，Ivy 缓存使用 `lib/kafka/ivy`；不新增 Python 依赖。
- 不使用 `processingTime` 作为事件时间，不在流式代码中训练/加载模型，不从 raw topic 重新推理。
- MySQL 密码只能来自 `.env` 或进程环境；不得写入 YAML、日志、计划或提交内容；不得提交 JDBC JAR、原始数据、checkpoint、模型大产物或 `.env`。
- 结构变更遵循幂等 `CREATE TABLE IF NOT EXISTS`，`scripts/init_mysql.sh` 校验全部表；不删除已有表或数据。
- 测试遵循 TDD：每个任务先写失败测试，观察 RED，再实现至 GREEN；每个任务只跑相关定向测试，代码稳定后执行一次完整 pytest。
- 真实验证使用独立临时 topic、临时 checkpoint 和可清理的合成预测事件；不得污染已有 Kafka topic 或真实预测记录。
- 开发过程只维护 S6 唯一开发日志；`reports/s6/` 只创建 `experiment-report-outline.md`，不得创建 `evidence/`、编号日志或截图目录。
- 未获得当前对话中的明确授权，不执行 `git commit`；计划不包含每任务提交步骤。

## Review Focus

- `event_time` 的格式、时区或解析失败是否会导致窗口错位；必须用固定 timezone 和严格格式校验，而不是依赖运行主机默认时区。
- prediction topic 的重复投递与超过 Watermark 的迟到事件是否被混淆；必须明确“Watermark 内去重、超过 Watermark 丢弃并记录”的语义。
- `--once` 下末尾未完成窗口是否被误判为缺失；必须通过后续事件推进 Watermark，并在日志中体现挂起窗口。
- 修改窗口参数后复用旧 checkpoint 是否产生不可控状态；必须禁止该用法并在改参验证中使用新 checkpoint。
- `foreachBatch` 重试或新 checkpoint 重放是否造成 MySQL 重复窗口行；必须用 staging + 主键 + `INSERT IGNORE` 保证幂等。

---

## Tasks

### Task 1: 窗口配置、结果契约与 MySQL 表

**Outcome:** 新增独立 `WindowConfig`、窗口结果列契约和 `stream_window_metrics`/`stream_window_metrics_stage` 表定义，并保持旧配置向后兼容。

**Files:**
- Modify: `src/credit_default/config.py`
- Modify: `src/credit_default/schemas.py`
- Modify: `configs/local.yaml`, `configs/yarn.yaml`
- Modify: `sql/schema.sql`, `scripts/init_mysql.sh`
- Test: `tests/test_config.py`, `tests/test_schemas.py`, `tests/test_mysql_scripts.sh`

**关键行为与接口：**
- `WindowConfig` 按上文固定字段、默认值和校验规则实现；`AppConfig.window` 使用默认工厂，旧 YAML 不配置 `window` 仍可加载，`StreamingConfig` 完全不变。
- `local.yaml` 与 `yarn.yaml` 的 `window` 节一致；非法路径、非法 offset、非正数间隔、未知单位或非字符串间隔均抛 `ValueError`。
- 在 `schemas.py` 固定 `WINDOW_METRIC_COLUMNS` 的顺序，并在 `sql/schema.sql` 创建 `stream_window_metrics` 及无主键的 `stream_window_metrics_stage`；`scripts/init_mysql.sh` 校验 10 张表并使完成消息与实际表数一致。
- 更新 `tests/test_mysql_scripts.sh` 的表清单和 `10 张表` 断言，保留密码隐藏和脚本安全检查。

**Targeted verification:**
- `.venv/bin/python -m pytest tests/test_config.py tests/test_schemas.py -q`
- `bash tests/test_mysql_scripts.sh`

**Completion condition:** 定向测试通过；旧配置兼容，local/YARN 的 `window` 配置一致，MySQL 10 表契约通过。

### Task 2: Prediction 事件解码与窗口聚合核心

**Outcome:** 新增 `window_aggregation.py`，将预测 topic 消息解码为有效事件，并在事件时间上构造去重后的窗口聚合结果。

**Files:**
- Create: `src/credit_default/window_aggregation.py`
- Test: `tests/test_window_aggregation.py`

**关键行为与接口：**
- `decode_prediction_messages(kafka_df: DataFrame) -> DataFrame`：要求 Kafka `key/value/topic/partition/offset` 列，按 `PREDICTION_MESSAGE_SCHEMA` 显式解码，保留原始字段和 `is_valid`，并解析 `event_time_ts`；非法 JSON、版本不符、字段缺失/非法、key 与 `application_id` 不一致的记录标记为无效但不抛出。
- `build_window_aggregation(decoded_df: DataFrame, *, window_duration: str, watermark_delay: str) -> DataFrame`：仅处理有效记录，设置 `event_time_ts` Watermark，按 `(application_id, model_version, event_time_ts)` 去重，按窗口和 `model_version` 聚合，并输出严格顺序的 `WINDOW_METRIC_COLUMNS`。
- `WindowBatchSummary` 与 `process_window_batch(batch_df, batch_id, *, mysql_config, write_mysql)`：校验批次列、处理空批次、调用 MySQL 写入并校验返回新增数处于 `0..window_count`；汇总字段固定为 `batch_id`、`window_count`、`mysql_inserted_count`。
- 聚合计算不读取模型、不依赖 `prediction_time`/`ingest_time`；窗口边界格式化使用 `KAFKA_TIMESTAMP_FORMAT` 和固定 `Asia/Shanghai` 会话时区。

**Targeted verification:**
- `.venv/bin/python -m pytest tests/test_window_aggregation.py -q`

**Completion condition:** 定向测试覆盖合法/非法预测消息、Watermark 去重键、多个 `model_version`、聚合指标口径、空批次和严格输出列，并全部通过。

### Task 3: MySQL 窗口结果幂等写入

**Outcome:** 为窗口聚合结果提供 staging + 主键合并写入接口，确保批次重试、重放和新 checkpoint 不产生重复窗口行。

**Files:**
- Modify: `src/credit_default/mysql_io.py`
- Test: `tests/test_mysql_io.py`

**关键行为与接口：**
- 新增 `STREAM_WINDOW_METRICS_TABLE = "stream_window_metrics"`、`STREAM_WINDOW_METRICS_STAGE_TABLE = "stream_window_metrics_stage"` 和 `write_stream_window_metrics(batch_df, config) -> int`。
- 严格校验批次列等于 `WINDOW_METRIC_COLUMNS`；空批次返回 `0` 且不覆写 staging；非空批次覆盖 staging 后执行 `INSERT IGNORE` 合并 SQL，返回实际新增行数。
- 复用现有 JDBC 配置和密码脱敏方式；不得在日志或异常中输出密码，不增加 Python MySQL 依赖。

**Targeted verification:**
- `.venv/bin/python -m pytest tests/test_mysql_io.py -q`

**Completion condition:** 定向测试通过；窗口表主键、stage 无主键、列校验、空批次和重复窗口写入的幂等行为均有测试覆盖。

### Task 4: 窗口流入口与运行脚本

**Outcome:** 提供可独立运行的 S6 窗口应用、local/YARN 启动脚本和运行说明。

**Files:**
- Create: `jobs/window_app.py`, `scripts/run_window.sh`
- Modify: `README.md`
- Test: `tests/test_window_app.py`, `tests/test_s6_scripts.sh`

**关键行为与接口：**
- `jobs/window_app.py` 使用与 S5 一致的 CLI、错误码和资源清理约定：参数/配置错误退出 `2`，运行失败退出 `1`，用户中断退出 `130`，正常结束退出 `0`；启动前校验 checkpoint 不是普通文件，且不输出密码。
- 创建 SparkSession 后固定 `spark.sql.session.timeZone=Asia/Shanghai`，订阅 `config.kafka.prediction_topic`，构建窗口查询，设置 `outputMode("append")`、`checkpointLocation`，按配置使用 `processingTime` 或 `availableNow`（`--once`）。
- `foreachBatch` 调用 `process_window_batch` 并打印窗口批次摘要；注册 `StreamingQueryListener` 输出 `batch_id`、`numInputRows` 和各 state operator 的 `numRowsTotal`、`numRowsDroppedByWatermark`。窗口任务不加载模型、不写 `stream_predictions`、不重新发布 prediction topic。
- `scripts/run_window.sh` 支持 `--help`、`configs/local.yaml`/`configs/yarn.yaml` 和 job 参数透传；先校验 config/args，再初始化 MySQL、校验 JDBC、打包源码，最后以 `.venv` Python 提交 Spark，固定 Kafka connector、JDBC JAR 和 Ivy 目录。脚本不得删除或重置 topic/checkpoint，不得使用 `set -x` 或暴露密码。
- README 补充 S6 启动前置条件、local/YARN/`--once` 命令、默认 10s/20s 参数、短窗口改参示例、Watermark 推进方式、迟到记录、checkpoint 复用/改参规则和 staging 单写入约束。

**Targeted verification:**
- `.venv/bin/python -m pytest tests/test_window_app.py -q`
- `bash tests/test_s6_scripts.sh`
- `bash -n scripts/run_window.sh`

**Completion condition:** 定向测试和 Shell 契约通过；`run_window.sh --help` 可读，参数错误不会触发 MySQL 初始化或 `spark-submit`。

### Task 5: 真实集成、状态恢复与改参重跑

**Outcome:** 在真实 Kafka、MySQL 和隔离 checkpoint 上验证窗口结束输出、迟到丢弃、去重、重启恢复和改参重跑，并形成 S6 事实记录。

**Files:**
- Create: `tests/integration/test_s6_windows.py`
- Create only after S6 officially starts: `docs/dev-log/YYYY-MM-DD-S6-watermark-windows.md`（按实际启动日命名）、`reports/s6/experiment-report-outline.md`
- Modify: `docs/dev-log/INDEX.md`, `docs/PROJECT_STATE.md`

**关键行为与验证：**
- 新增 `RUN_S6_INTEGRATION=1` opt-in 测试；使用独立临时 prediction topic、临时 checkpoint、唯一合成 `model_version`（如 `s6-it-<run_id>`）和隔离事件时间范围生成合成 9 字段预测消息，结束后清理临时 topic 并只删除该 `model_version` 的测试 MySQL 行，避免污染 S5/S4 数据。
- 验证任务前先发送只覆盖部分窗口的预测事件并运行一次：窗口未结束或 Watermark 未推进时 MySQL 不新增；追加足够晚的事件推进 Watermark 后，仅已完成窗口写入，计数、默认预测数、概率均值和三个风险等级计数与预期一致。
- 验证同一 Watermark 内的重复 `(application_id, model_version, event_time)` 只计数一次；发送超过 Watermark 的迟到事件后，聚合结果不包含该事件，运行日志中的 `numRowsDroppedByWatermark` 有实际记录。
- 验证状态恢复：同一 checkpoint 先处理未完成窗口后停止，再追加新事件重启，之前的窗口状态和偏移正确恢复，旧 offset 不重复处理，窗口只在后续 Watermark 推进后输出。
- 验证幂等：使用新 checkpoint 重放同一批预测事件，MySQL 不新增重复窗口行；验证改参：使用新 checkpoint、不同 `window_duration`/`watermark_delay`（如短窗口）和隔离事件时间范围重跑，新窗口边界/结果可观察，旧 checkpoint 不被修改。
- 代码和配置稳定后执行一次完整 pytest；执行一次真实 Kafka+MySQL 集成；执行一次 YARN 窗口单次运行并记录实际 Application ID、最终状态及 MySQL 增量。开发日志按事实记录命令、退出码、计数、失败/修复、接口变更和 AI 使用声明；只维护报告提纲，不创建 evidence 或截图目录。

**Completion condition:** 真实 Kafka+MySQL、Watermark 输出时机、迟到丢弃、checkpoint 恢复、改参重跑和 YARN 单次运行均有实际结果；S6 已于 2026-12-16 验收完成并冻结日志。

## Acceptance Criteria

- [x] S6 仅在用户验收 S5 后启动，未修改 S5 既有行为或实现 S7/范围外技术。
- [x] prediction topic 的 9 字段契约被严格校验，非法记录被过滤而不导致流任务崩溃。
- [x] 窗口查询使用 `event_time`、`withWatermark()` 和 `window()`，未使用处理时间；输出模式为 `append`。
- [x] 只有窗口结束且 Watermark 推进后的窗口写入 `stream_window_metrics`，未完成窗口不会提前输出。
- [x] 窗口结果包含窗口起止时间、`model_version`、事件数、默认预测数、概率均值和三个风险等级计数。
- [x] Watermark 状态范围内的重复预测事件按 `(application_id, model_version, event_time)` 去重；超过 Watermark 的迟到事件被丢弃并记录。
- [x] 同一 checkpoint 重启可恢复窗口状态并只处理新增 offset；新 checkpoint 重放不会产生 MySQL 重复窗口行。
- [x] 修改窗口时长或 Watermark 参数后，使用新 checkpoint 的隔离重跑可观察到新的窗口结果。
- [x] `configs/local.yaml` 与 `configs/yarn.yaml` 使用一致的独立 `window` 配置，MySQL 脚本校验全部 10 张表。
- [x] 定向测试、完整 pytest、真实 Kafka+MySQL 集成和 YARN 单次运行均记录真实命令及结果；未泄露密码、checkpoint 或大产物。

> 验收记录：S6 已于 2026-12-16 经用户验收完成；实现提交为 `0140412`。
