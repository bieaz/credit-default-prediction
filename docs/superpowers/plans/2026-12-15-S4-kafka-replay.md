# S4 模拟流与 Kafka 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** 先验证 Spark Kafka connector 在 YARN 上的最小端到端链路，再将 `cs-test.csv` 转换为带可复现模拟事件时间的标准 JSON 事件，通过独立 Python 生产者发送到 Kafka，并记录 topic、offset、吞吐量和发送确认延迟。

**Architecture:** S4 分为两个解耦部分：Spark 侧只提供一个最小 Kafka connector YARN smoke job，用于证明依赖解析、YARN 分发、Kafka 读取和 checkpoint 恢复；回放侧使用独立 Python CLI + `kafka-python` 读取本地 `cs-test.csv`，在每条消息发送前生成真实 `ingest_time`，按虚拟时钟生成 `event_time`，以 `acks=all` 逐条确认并输出摘要 JSON。S4 不加载模型、不写 MySQL、不发布预测消息，也不实现 Structured Streaming 业务推理。

**Tech Stack:** Python 3.11、PySpark 3.5.1、Spark Structured Streaming、`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`、Kafka 3.2.1、`kafka-python==3.0.13`、pytest 8.3.5、Hadoop/YARN 3.4.3、bash

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

**关联契约:** `docs/data/credit-default-data.md` §8、`docs/learning/report.md` D-003、D-004

**执行前置条件：** S3 当前为“待验收”。只有用户明确验收 S3 后，才开始执行本计划；编写本计划不改变当前阶段、S3 状态或 S3 开发日志，也不创建 S4 开发日志。

## Global Constraints

- 本计划只推进 S4；不实现 S5 模型加载/Structured Streaming 业务推理/MySQL 写入/预测 topic 发布，也不实现 S6 Watermark/窗口聚合和 S7 图表。
- Task 1 的 Kafka connector YARN smoke 必须先于任何业务回放代码完成；未通过前不得开始 Task 2—5。
- Spark Kafka connector 固定为 `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`；Ivy 缓存放在项目忽略目录 `lib/kafka/ivy`，任何 connector JAR 不得提交 Git。
- YARN smoke 必须通过 `spark-submit --master yarn` 执行，不得用 `local[*]` 或本地模式冒充 YARN 验证；日志必须记录实际 YARN Application ID 与最终状态。
- S4 只回放 `cs-test.csv`。原始 Kafka 消息不得包含 `row_id`、`SeriousDlqin2yrs`、`dataset_split`、`class_weight` 或 S3 派生特征；不得读取训练集替代测试集。
- `application_id` 固定为 `cs-test-{row_id}`。循环回放时，同一记录再次发送仍使用相同 `application_id`，表示重复投递同一条业务记录；S5 必须据此做幂等写入，S4 不得静默增加 cycle 后缀。
- `event_time` 是回放虚拟时钟生成的模拟事件时间，不是原始业务时间，也不进入模型特征。`ingest_time` 必须在每条消息实际调用 `producer.send()` 前由真实时钟生成，不得用 `event_time` 或固定常量冒充。
- 时间格式统一为带时区的 ISO-8601 毫秒格式 `yyyy-MM-dd'T'HH:mm:ss.SSSXXX`；`ReplayConfig.start_time` 必须拒绝 naive datetime。
- 回放序列 `sequence` 从 0 开始，跨循环连续递增，不得在文件回绕时重置。事件时间公式固定为 `start_time + sequence * event_interval_ms - injected_late_delay`。
- `--limit` 是本次计划发送的事件总数；只有收到 broker ack 才计入 `succeeded`。任一条发送或确认失败必须记录失败并退出非零，不得把失败消息计入吞吐或延迟。
- `--rate` 表示每秒发送上限；`0` 表示不限速，负数或非有限值非法。生产者采用单条在途、逐条等待 ack 的受控回放方式，记录的是该方式下的实际吞吐和 send-to-ack 延迟，不得声称为 Kafka 峰值吞吐或 Kafka→Spark→MySQL 端到端延迟。
- 发送或确认失败时 CLI 退出码为 1，用户中断退出码为 130，参数、配置或输入校验失败退出码为 2；CLI 必须在 `finally` 中刷新并关闭 producer。空输入 CSV（仅表头或无数据行）必须失败并退出码 2，禁止 `--loop` 无限空转。
- `--input-path` 只接受本地路径或 `file://` URI，拒绝 `hdfs://` 等远程 URI；非法 `--bootstrap-servers`、`--rate`、`--seed`、`--topic` 等于 prediction topic，或非循环 `--limit` 越界时，CLI 退出码均为 2。
- 预测 topic 只在 S4 创建，不写入预测消息；预测消息契约在 S4 固定，风险等级边界留给 S5 结合模型元数据确定。
- raw topic 的回放 offset 增量按所有分区 end offset 之和的差计算；真实 Kafka 集成测试只使用合成 fixture 验证 loop，不复制真实测试集特征值。
- 配置缺失 `kafka` 或 `replay` 节时必须保持旧 YAML 兼容；非法 bootstrap、topic、时间、间隔、概率、延迟、seed、rate、partition 或 replication factor 必须抛 `ValueError`。
- `random_seed` 和其余整数字段必须是非布尔整数；`ReplayConfig.start_time` 必须是带时区的 `datetime`，YAML/环境中的 ISO-8601 字符串在构造 `ReplayConfig` 前解析。
- 所有 Python 命令使用仓库 `.venv/bin/python`；Spark 命令显式设置 `PYSPARK_PYTHON` 和 `PYSPARK_DRIVER_PYTHON` 为项目 `.venv` 的 Python。
- 遵循“开发中记录事实，开发完成后写报告”：实际命令、退出码、数量、失败/修复、topic/offset 指标和接口变化写入 S4 唯一开发日志；`reports/s4/` 只允许 `experiment-report-outline.md`，禁止 `reports/s4/evidence/`、编号日志或截图目录。
- 不在文档或报告中粘贴 `cs-test.csv` 原始行、密码、`.env` 内容、JDBC/Kafka JAR 或大规模运行产物；消息样例使用明确标注的合成占位值。
- 不在 `scripts/cluster.sh` 中增加 topic 创建逻辑；cluster 脚本继续保持 S0 的纯粹基础设施生命周期职责。
- AI 不得自行执行 `git commit`。每项提交前必须先报告拟提交文件、提交信息和验证结果，并获得用户在当次对话中的明确授权。

## Review Focus

- Connector 版本或 YARN 分发不兼容：即使版本号接近，也可能出现 Maven 传递依赖、Scala 二进制、Ivy 路径或 executor 找不到 connector；由 Task 1 的 YARN smoke、`--packages` 固定坐标、ignored Ivy 缓存和 checkpoint 恢复验证覆盖。
- 标签或标识字段泄漏：即使输入 CSV 或其合成 fixture 含有标签、行号和 S3 派生列，Kafka JSON 也只能有固定的原始消息字段；由 Task 2 的 `test_raw_message_contract_excludes_label_and_internal_fields`、Task 3 的 `test_load_test_rows_ignores_label_values_and_maps_na_to_none` 和 `test_build_raw_event_has_exact_contract_and_no_leakage` 固定。
- 时间语义混淆与非法主题/连接串：naive 时间、非 `datetime` 的 `start_time`、缺少时区、非法 bootstrap、非布尔整数 seed、重复或非法 topic 必须在连接 Kafka 前失败；由 Task 2 的配置校验测试和 Task 3 的 `test_format_timestamp_rejects_naive_datetime` 固定。
- 数量、速率、循环、空输入边界与重复 ID：空 CSV/空 rows 必须失败；无循环时 `limit > 文件行数`、`limit <= 0`、无限循环中断、回绕后 `application_id` 重复但 `event_time` 继续前进、限速器落后时不补发突发必须行为明确；由 Task 3 的 `test_load_test_rows_rejects_empty_csv`、Task 4 的 `test_iter_replay_rows_wraps_loop_with_global_sequence`、`test_iter_replay_rows_rejects_invalid_limit`、`test_iter_replay_rows_rejects_empty_rows`、`test_rate_limiter_schedules_without_catch_up_bursts`、`test_rate_limiter_skips_missed_slots_without_bursting`、`test_interrupt_writes_partial_summary_and_reraises` 和 `test_cli_validation_errors_return_2` 固定。
- 发送失败和越界发布：broker 发送/确认失败时必须记录失败并以 1 退出，且生产者不得向预测 topic 发布；由 Task 4 的 `test_send_failure_writes_partial_summary_and_raises`、`test_cli_send_failure_returns_1`、`test_cli_rejects_prediction_topic`、`test_cli_returns_130_on_keyboard_interrupt` 和 Task 5 的 prediction topic 各分区 end offset 之和不变验证固定。

## File Structure

- `src/credit_default/config.py`：新增 `KafkaConfig`、`ReplayConfig` 与 `AppConfig.kafka`/`AppConfig.replay`，实现默认值、旧 YAML 兼容和参数校验。
- `src/credit_default/schemas.py`：固定原始/预测 Kafka 消息字段、版本常量、时间格式和 Spark `StructType`。
- `src/credit_default/replay.py`：读取测试 CSV、生成 `application_id`/时间、构造原始事件和编码 Kafka key/value。
- `src/credit_default/kafka_producer.py`：循环/limit 迭代、限速器、`acks=all` 发送循环、延迟统计和摘要 JSON。
- `jobs/kafka_connector_smoke.py`：最小 Kafka 读取、checkpoint 恢复和文件输出 smoke job。
- `jobs/replay_producer.py`：回放生产者 CLI，串联配置、测试数据、KafkaProducer 与摘要。
- `scripts/run_kafka_smoke.sh`：在 YARN 上提交 connector smoke，固定 connector 坐标与 Ivy 目录。
- `scripts/run_replay_producer.sh`：调用 `.venv/bin/python` 运行回放生产者 CLI。
- `scripts/init_kafka_topics.sh`：幂等创建 raw/prediction/smoke 三个 topic，不修改或删除已有 topic。
- `configs/local.yaml`、`configs/yarn.yaml`、`.env.example`：加入并示例化 Kafka/replay 配置；不写真实密码。
- `.gitignore`：新增 `lib/kafka/`，确保 connector 依赖缓存不进入 Git。
- `requirements.txt`、`requirements.lock.txt`：新增并锁定 `kafka-python==3.0.13`。
- `README.md`：补充 S4 启动、topic 初始化、回放与 YARN smoke 命令及指标口径。
- `tests/test_config.py`、`tests/test_schemas.py`、`tests/test_replay.py`、`tests/test_kafka_producer.py`、`tests/test_replay_producer.py`、`tests/test_s4_scripts.sh`、`tests/integration/test_s4_kafka.py`：单元、Shell 和显式开关的真实 Kafka 集成测试。
- `docs/dev-log/YYYY-MM-DD-S4-kafka-replay.md`：S4 实际开始后创建的唯一阶段日志，日期取阶段开始日期。
- `reports/s4/experiment-report-outline.md`：S4 唯一人工维护报告文件；不创建 `evidence/` 或截图目录。
- `docs/dev-log/INDEX.md`、`docs/PROJECT_STATE.md`：S4 每个工作会话结束时更新；验收前只写“待验收”。

---

### Task 1: Kafka connector 依赖与 YARN 最小 smoke test

**Files:**
- Create: `jobs/kafka_connector_smoke.py`
- Create: `scripts/run_kafka_smoke.sh`
- Modify: `.gitignore`
- Test: `tests/test_s4_scripts.sh`

**Interfaces:**
- Consumes: 现有 `scripts/cluster.sh`、`configs/yarn.yaml` 的 `replay_data` 路径、`.env` 中 `KAFKA_BOOTSTRAP_SERVERS`/`KAFKA_HOME`（缺省 `127.0.0.1:9092`、`/opt/kafka`）。
- Produces: CLI `jobs/kafka_connector_smoke.py --bootstrap-servers <host:port> --topic <smoke-topic> --checkpoint-path <path> --output-path <path> [--starting-offsets earliest|latest]`。
- Produces: `scripts/run_kafka_smoke.sh [configs/yarn.yaml]`；脚本必须硬编码提交 `--master yarn`，校验配置的 `spark_master == "yarn"`，并使用 `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`。
- Produces: `SMOKE_ROOT="<config.replay_data_path>/kafka_smoke"`，输出路径 `<SMOKE_ROOT>/output`，checkpoint `<SMOKE_ROOT>/checkpoint`，smoke topic 默认 `credit_applications_smoke`。

- [x] **Step 0: 确认 S4 启动条件并建立唯一开发日志**

仅在用户明确验收 S3 后执行。运行：

```bash
bash scripts/cluster.sh status
spark-submit --version
.venv/bin/python --version
```

确认 HDFS、YARN、ZooKeeper、Kafka、MySQL 全部可用，记录 Spark/Scala/Java/Python 版本。创建 `docs/dev-log/YYYY-MM-DD-S4-kafka-replay.md`（日期取实际 S4 开始日期），写入阶段目标、范围、S3 验收结论、基线命令和退出码；不得创建同阶段第二篇日志。

- [x] **Step 1: 先写 Shell 契约失败测试**

在 `tests/test_s4_scripts.sh` 中先加入 smoke 脚本检查：文件存在、可执行、`bash -n` 通过、`--help` 包含 `YARN` 和 `configs/yarn.yaml`；脚本必须包含 `--master yarn`、`spark-sql-kafka-0-10_2.12:3.5.1`、`spark.jars.ivy`、`jobs/kafka_connector_smoke.py`；不得包含 `local[` 或明文 `MYSQL_PASSWORD`。

Run: `bash tests/test_s4_scripts.sh`

Expected: 失败，退出码非 0，原因是 smoke 脚本尚未实现。

- [x] **Step 2: 实现最小 smoke job**

在 `jobs/kafka_connector_smoke.py` 中使用显式参数读取 Kafka，选择以下列写入 Parquet：

```text
value        : string
topic        : string
partition    : int
offset       : long
kafka_timestamp      : timestamp
kafka_timestamp_type : string
```

读取选项固定为 `format("kafka")`、`kafka.bootstrap.servers`、`subscribe`、`startingOffsets`；写入使用 `format("parquet")`、`checkpointLocation`、`path`、`trigger(availableNow=True)` 和 `awaitTermination()`。任务结束前读取输出路径并打印 `application_id=<sc.applicationId>` 与 `smoke_rows=<count>`，确保 YARN Application ID 可从作业输出直接核对；不得连接模型、MySQL 或预测 topic。

- [x] **Step 3: 实现 YARN smoke 脚本与忽略规则**

在 `scripts/run_kafka_smoke.sh` 中：

- 读取 `.env`（若存在，不打印内容），设置 `PYSPARK_PYTHON`、`PYSPARK_DRIVER_PYTHON` 和 `CREDIT_DEFAULT_PROJECT_ROOT`；
- 使用 `$ROOT_DIR/.venv/bin/python` 作为 `PYSPARK_PYTHON` / `PYSPARK_DRIVER_PYTHON`，并通过 `spark.pyspark.python`、`spark.pyspark.driver.python` 与 `spark.executorEnv.PYSPARK_PYTHON` 将该 Python 传给 YARN executor；
- 校验配置文件存在且 `spark_master == "yarn"`；调用 `load_config()` 取得 `replay_data_path`；
- 读取 `SMOKE_TOPIC="${KAFKA_SMOKE_TOPIC:-credit_applications_smoke}"`，幂等创建该 topic（`--if-not-exists`），不得删除已有 topic；
- 用 `spark-submit --master yarn --deploy-mode client --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 --conf spark.jars.ivy="$ROOT_DIR/lib/kafka/ivy"` 提交 smoke job，并传递上述 Python 配置；
- 不设置 `set -x`，不打印任何密码。

在 `.gitignore` 新增：

```text
lib/kafka/
```

执行 `chmod +x scripts/run_kafka_smoke.sh`。

- [x] **Step 4: 运行 Shell 契约测试确认 GREEN**

Run: `bash tests/test_s4_scripts.sh && bash -n scripts/*.sh`

Expected: 退出码 0。

- [x] **Step 5: 在真实 YARN 上执行首轮 connector smoke**

开始前读取 `credit_applications_smoke` 的 end offset，确认该独立 smoke topic 为空；若已有历史消息，记录基线并在当前对话中说明，或用 `KAFKA_SMOKE_TOPIC` 指定新的独立 smoke topic，不得删除或清空已有 topic。

使用 `kafka-get-offsets.sh` 读取各分区 end offset，再向 smoke topic 发送 3 条不含业务数据的 JSON 冒烟消息：

```bash
set -a; source .env; set +a
SMOKE_TOPIC="${KAFKA_SMOKE_TOPIC:-credit_applications_smoke}"
export KAFKA_SMOKE_TOPIC="$SMOKE_TOPIC"
"$KAFKA_HOME/bin/kafka-get-offsets.sh" \
  --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
  --topic "$SMOKE_TOPIC" --time -1
printf '%s\n' '{"smoke_id":"001"}' '{"smoke_id":"002"}' '{"smoke_id":"003"}' \
  | "$KAFKA_HOME/bin/kafka-console-producer.sh" \
      --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
      --topic "$SMOKE_TOPIC"
bash scripts/run_kafka_smoke.sh configs/yarn.yaml
```

Expected: 读取基线时所有分区 end offset 为 0（若不为 0 则按上文处理）；退出码 0；作业输出包含 `application_id=<实际 YARN Application ID>`；输出目录含 Kafka `value/topic/partition/offset/kafka_timestamp/kafka_timestamp_type`；`smoke_rows=3`；checkpoint 路径存在。记录 Application ID、最终状态和关键日志。

- [x] **Step 6: 验证 checkpoint 恢复与只消费新增 offset**

再次执行同一脚本且不发送新消息：

Run: `bash scripts/run_kafka_smoke.sh configs/yarn.yaml`

Expected: 输出仍为 `smoke_rows=3`，不重复处理旧 offset。

再发送 2 条消息并第三次执行：

```bash
set -a; source .env; set +a
SMOKE_TOPIC="${KAFKA_SMOKE_TOPIC:-credit_applications_smoke}"
export KAFKA_SMOKE_TOPIC="$SMOKE_TOPIC"
printf '%s\n' '{"smoke_id":"004"}' '{"smoke_id":"005"}' \
  | "$KAFKA_HOME/bin/kafka-console-producer.sh" \
      --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
      --topic "$SMOKE_TOPIC"
bash scripts/run_kafka_smoke.sh configs/yarn.yaml
```

Expected: `smoke_rows=5`，说明同一 checkpoint 只追加处理新增 2 条，没有重放前 3 条。对三次运行分别执行 `yarn application -status <application_id>`，确认最终状态为 `FINISHED / SUCCEEDED`。

若 connector 解析、YARN 分发或 checkpoint 失败，停止后续任务，将失败命令、错误摘要和修复写入 S4 日志后再继续。

---

### Task 2: Kafka/Replay 配置与消息契约

**Files:**
- Modify: `src/credit_default/config.py`
- Modify: `src/credit_default/schemas.py`
- Modify: `configs/local.yaml`
- Modify: `configs/yarn.yaml`
- Modify: `.env.example`
- Test: `tests/test_config.py`
- Test: `tests/test_schemas.py`

**Interfaces:**
- Produces: `KafkaConfig` 冻结数据类，字段固定为 `bootstrap_servers: str`、`raw_topic: str`、`prediction_topic: str`、`smoke_topic: str`、`partitions: int`、`replication_factor: int`，每个字段都有与下方 YAML 一致的默认值。
- Produces: `ReplayConfig` 冻结数据类，字段固定为 `start_time: datetime`、`event_interval_ms: int`、`late_event_probability: float`、`late_event_delay_seconds: int`、`random_seed: int`、`rate_per_second: float`，每个字段都有与下方 YAML 一致的默认值；`start_time` 的默认值通过 `default_factory` 返回带时区的 `datetime`。
- Produces: `AppConfig.kafka: KafkaConfig`、`AppConfig.replay: ReplayConfig`，分别使用 `field(default_factory=KafkaConfig)` 和 `field(default_factory=ReplayConfig)` 放在原有字段之后。现有不传 `kafka`/`replay` 的直接构造调用（包括 `tests/test_model_artifacts.py:70`、`tests/test_train_model.py:79`）必须保持可用。缺失 YAML 节时使用默认值；`KAFKA_BOOTSTRAP_SERVERS`、`KAFKA_RAW_TOPIC`、`KAFKA_PREDICTION_TOPIC`、`KAFKA_SMOKE_TOPIC` 可覆盖 YAML。
- Produces: `RAW_MESSAGE_SCHEMA_VERSION = "s4-v1"`、`PREDICTION_MESSAGE_SCHEMA_VERSION = "s4-v1"`、`KAFKA_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"`、`RISK_BANDS = ("LOW", "MEDIUM", "HIGH")`。
- Produces: `RAW_MESSAGE_COLUMNS`/`RAW_MESSAGE_SCHEMA`：字段顺序固定为 `schema_version`、`application_id`、`event_time`、`ingest_time`，随后是 10 个 `FEATURE_COLUMNS`。4 个元数据字段均为 `StringType` 且 `nullable=False`；10 个特征字段的类型与可空性继承 `RAW_CSV_SCHEMA`。
- Produces: `PREDICTION_MESSAGE_COLUMNS`/`PREDICTION_MESSAGE_SCHEMA`：字段顺序固定为 `schema_version`、`application_id`、`event_time`、`ingest_time`、`prediction_time`、`probability_default`、`prediction`、`risk_band`、`model_version`。其中 `schema_version`、`application_id`、`event_time`、`ingest_time`、`prediction_time`、`risk_band`、`model_version` 为 `StringType`，`probability_default` 为 `DoubleType`，`prediction` 为 `IntegerType`；所有字段均 `nullable=False`。

配置默认值固定为：

```yaml
kafka:
  bootstrap_servers: 127.0.0.1:9092
  raw_topic: credit_applications
  prediction_topic: credit_predictions
  smoke_topic: credit_applications_smoke
  partitions: 1
  replication_factor: 1

replay:
  start_time: "2026-12-13T10:00:00+08:00"
  event_interval_ms: 1000
  late_event_probability: 0.05
  late_event_delay_seconds: 120
  random_seed: 20261213
  rate_per_second: 0.0
```

- [x] **Step 1: 写配置失败测试**

在 `tests/test_config.py` 增加以下断言：

```python
def test_kafka_and_replay_config_defaults_are_backward_compatible(tmp_path):
    config = load_config(
        config_path=_write_config(tmp_path / "legacy.yaml"),
        environ={},
    )
    assert config.kafka.bootstrap_servers == "127.0.0.1:9092"
    assert config.kafka.raw_topic == "credit_applications"
    assert config.replay.event_interval_ms == 1000
    assert config.replay.random_seed == 20261213


def test_kafka_env_overrides_yaml_topics():
    config = load_config(
        config_path="configs/local.yaml",
        environ={
            "KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:19092",
            "KAFKA_RAW_TOPIC": "override_raw",
            "KAFKA_PREDICTION_TOPIC": "override_predictions",
            "KAFKA_SMOKE_TOPIC": "override_smoke",
        },
    )
    assert config.kafka.bootstrap_servers == "127.0.0.1:19092"
    assert config.kafka.raw_topic == "override_raw"
    assert config.kafka.prediction_topic == "override_predictions"
    assert config.kafka.smoke_topic == "override_smoke"
```

同时覆盖非法 bootstrap（空值、缺端口、端口越界、含 scheme）、空/非法/重复 topic、非正 `partitions`/`replication_factor`、naive `start_time` 或非 `datetime` 的 `ReplayConfig.start_time`、非正 `event_interval_ms`、概率越界或 NaN/Inf、负延迟、非有限/负 `rate_per_second`，以及 `random_seed` 为 `True`、字符串或浮点数；全部断言抛出 `ValueError`。另用上述旧配置和 `tests/test_model_artifacts.py`、`tests/test_train_model.py` 的现有直接构造调用验证 `AppConfig` 兼容性。

Run: `.venv/bin/python -m pytest tests/test_config.py -q`

Expected: 新增测试失败，原因是配置类和字段尚不存在。

- [x] **Step 2: 实现配置类与校验**

在 `src/credit_default/config.py` 中：

- 为 `KafkaConfig`、`ReplayConfig` 实现 `__post_init__` 校验，使 YAML 加载和 CLI `dataclasses.replace()` 使用同一套规则；
- 为 `KafkaConfig`、`ReplayConfig` 的全部字段提供与 YAML 一致的默认值；`ReplayConfig.start_time` 使用 `default_factory` 返回 `datetime.fromisoformat("2026-12-13T10:00:00+08:00")`；
- bootstrap 仅接受逗号分隔的 `host:port`，端口范围 `1..65535`，拒绝空项、空格填充值、URL scheme 和缺失端口；
- topic 非空，只允许 `[A-Za-z0-9._-]`，不得为 `.`/`..`，且 raw/prediction/smoke 三个 topic 必须互不相同；
- `ReplayConfig.start_time` 必须是带时区的 `datetime`；YAML/环境中的 ISO-8601 字符串由加载器先用 `datetime.fromisoformat()` 解析，naive 或非 `datetime` 值抛 `ValueError`；
- 所有整数字段必须是非布尔整数；`event_interval_ms > 0`、`partitions > 0`、`replication_factor > 0`、`late_event_delay_seconds >= 0`、`0 <= late_event_probability <= 1`、`rate_per_second >= 0`，所有浮点字段拒绝 bool 且必须有限；
- `load_config()` 用 `raw.get("kafka") or {}`、`raw.get("replay") or {}` 读取可选节，保留缺省兼容；
- `AppConfig` 在原有字段之后追加 `kafka: KafkaConfig = field(default_factory=KafkaConfig)`、`replay: ReplayConfig = field(default_factory=ReplayConfig)`；现有只读旧字段或直接构造但不传新字段的调用继续可用。

在 `configs/local.yaml` 和 `configs/yarn.yaml` 中加入相同默认配置节；在 `.env.example` 增加 `KAFKA_SMOKE_TOPIC=credit_applications_smoke`，不写入真实密码。

- [x] **Step 3: 写消息契约失败测试**

在 `tests/test_schemas.py` 增加：

```python
from pyspark.sql.types import DoubleType, IntegerType, StringType


def test_raw_message_contract_excludes_label_and_internal_fields():
    assert RAW_MESSAGE_COLUMNS == (
        "schema_version", "application_id", "event_time", "ingest_time", *FEATURE_COLUMNS
    )
    for forbidden in (ID_COLUMN, LABEL_COLUMN, "dataset_split", "class_weight",
                      "total_past_due", "income_per_person", "has_income", "has_dependents"):
        assert forbidden not in RAW_MESSAGE_COLUMNS


def test_raw_message_feature_types_match_raw_csv_schema(spark):
    raw_types = {field.name: field.dataType for field in RAW_CSV_SCHEMA.fields}
    message_types = {field.name: field.dataType for field in RAW_MESSAGE_SCHEMA.fields}
    for column in FEATURE_COLUMNS:
        assert message_types[column] == raw_types[column]


def test_raw_message_metadata_types_and_nullability():
    fields = {field.name: field for field in RAW_MESSAGE_SCHEMA.fields}
    for name in ("schema_version", "application_id", "event_time", "ingest_time"):
        assert isinstance(fields[name].dataType, StringType)
        assert fields[name].nullable is False


def test_prediction_message_schema_types_and_nullability():
    fields = {field.name: field for field in PREDICTION_MESSAGE_SCHEMA.fields}
    assert list(fields) == list(PREDICTION_MESSAGE_COLUMNS)
    assert all(field.nullable is False for field in fields.values())
    assert isinstance(fields["probability_default"].dataType, DoubleType)
    assert isinstance(fields["prediction"].dataType, IntegerType)
    for name in (
        "schema_version",
        "application_id",
        "event_time",
        "ingest_time",
        "prediction_time",
        "risk_band",
        "model_version",
    ):
        assert isinstance(fields[name].dataType, StringType)


def test_kafka_timestamp_format_parses_offset_and_utc(spark):
    frame = spark.createDataFrame(
        [("2026-12-13T10:00:00.000+08:00",), ("2026-12-13T02:00:00.000Z",)],
        ["ts"],
    ).select(F.to_timestamp("ts", KAFKA_TIMESTAMP_FORMAT).alias("parsed"))
    parsed = [row.parsed for row in frame.collect()]
    assert len(parsed) == 2
    assert all(value is not None for value in parsed)
    assert parsed[0] == parsed[1]
```

Run: `.venv/bin/python -m pytest tests/test_schemas.py -q`

Expected: 新增测试失败，原因是消息常量与 Schema 尚不存在。

- [x] **Step 4: 实现消息契约并确认 GREEN**

在 `src/credit_default/schemas.py` 中定义版本、时间格式、风险等级常量与两个 `StructType`；原始消息的 4 个元数据字段为 `StringType`、`nullable=False`，10 个特征字段继承 `RAW_CSV_SCHEMA` 的可空性与类型；预测消息严格按上述 9 个字段、类型和 `nullable=False` 定义。原始消息禁止加入 `row_id`、标签、派生特征或 S3 训练权重字段。

Run: `.venv/bin/python -m pytest tests/test_config.py tests/test_schemas.py -q`

Expected: 全部通过，退出码 0。

再运行：

Run: `.venv/bin/python -m pytest tests/test_model_artifacts.py tests/test_train_model.py -q`

Expected: 全部通过，退出码 0，确认现有不传 `kafka`/`replay` 的 `AppConfig` 直接构造调用无需改动。

---

### Task 3: 模拟事件生成器与测试集读取

**Files:**
- Create: `src/credit_default/replay.py`
- Test: `tests/test_replay.py`

**Interfaces:**
- Produces: `@dataclass(frozen=True) class ReplayRow`，字段为 `row_id: int`、`features: Mapping[str, int | float | None]`。
- Produces: `load_test_rows(path: str | Path) -> list[ReplayRow]`；表头固定为 `["", LABEL_COLUMN, *FEATURE_COLUMNS]`，数据行固定 12 列：第 1 列为 `row_id`，第 2 列为标签列（真实 `cs-test.csv` 通常为空），读取器只从 `row[0]` 与 `row[2:]` 取值，不读取或输出第 2 列的数据值；后 10 列与 `FEATURE_COLUMNS` 完全一致。`NA` 和空串转为 `None`，其余值按 `RAW_CSV_SCHEMA` 转为 `int` 或 `float`；完全空文件、仅表头或无数据行均抛 `ValueError`。
- Produces: `application_id_for_row(row_id: int) -> str`，固定返回 `f"cs-test-{row_id}"`。
- Produces: `format_kafka_timestamp(value: datetime) -> str`，拒绝 naive datetime，输出毫秒精度且带时区偏移的 ISO-8601 字符串。
- Produces: `EventTimeGenerator(config: ReplayConfig)`，方法 `next(sequence: int) -> datetime`；内部使用 `random.Random(config.random_seed)`，每个 sequence 按固定 RNG 顺序消费一次随机数，并按固定公式计算事件时间。
- Produces: `build_raw_event(row: ReplayRow, *, event_time: datetime, ingest_time: datetime) -> dict[str, object]`；键顺序严格等于 `RAW_MESSAGE_COLUMNS`，值只来自元数据与 `FEATURE_COLUMNS`。
- Produces: `encode_raw_record(event: Mapping[str, object]) -> tuple[bytes, bytes]`；返回 `(key, value)`，key 为 `application_id.encode("utf-8")`，value 为紧凑 UTF-8 JSON，`allow_nan=False`。

- [x] **Step 1: 写回放生成失败测试**

在 `tests/test_replay.py` 中使用小型合成 CSV fixture（不得复制真实测试集行），至少覆盖：

```python
def test_load_test_rows_ignores_label_values_and_maps_na_to_none(tmp_path):
    rows = load_test_rows(_write_fixture(tmp_path, label="1", income="NA"))
    assert rows[0].row_id == 1
    assert rows[0].features["MonthlyIncome"] is None
    assert LABEL_COLUMN not in rows[0].features
    event = build_raw_event(rows[0], event_time=_aware(), ingest_time=_aware())
    assert list(event) == list(RAW_MESSAGE_COLUMNS)
    assert LABEL_COLUMN not in event


def test_load_test_rows_rejects_empty_csv(tmp_path):
    for name, contents in (
        ("empty.csv", ""),
        ("header_only.csv", f"{','.join(['', LABEL_COLUMN, *FEATURE_COLUMNS])}\n"),
    ):
        path = tmp_path / name
        path.write_text(contents, encoding="utf-8")
        with pytest.raises(ValueError):
            load_test_rows(path)


def test_event_time_formula_and_late_injection():
    config = ReplayConfig(
        start_time=datetime.fromisoformat("2026-12-13T10:00:00+08:00"),
        event_interval_ms=1000,
        late_event_probability=1.0,
        late_event_delay_seconds=120,
        random_seed=42,
        rate_per_second=0.0,
    )
    event_time = EventTimeGenerator(config).next(5)
    assert event_time == datetime.fromisoformat("2026-12-13T09:58:05+08:00")


def test_build_raw_event_has_exact_contract_and_no_leakage():
    event = build_raw_event(_row(), event_time=_aware(), ingest_time=_aware())
    assert list(event) == list(RAW_MESSAGE_COLUMNS)
    assert event["application_id"] == "cs-test-1"
    assert ID_COLUMN not in event
    assert LABEL_COLUMN not in event
    assert "total_past_due" not in event


def test_format_timestamp_rejects_naive_datetime():
    with pytest.raises(ValueError):
        format_kafka_timestamp(datetime(2026, 12, 13, 10, 0, 0))
```

合成 fixture 的表头固定为 `["", LABEL_COLUMN, *FEATURE_COLUMNS]`；真实 `cs-test.csv` 的标签列通常为空，测试故意把合成 `label` 设为 `"1"`，以证明读取器不解析、不保存也不输出该列。另外测试：相同 seed 的两次事件时间序列一致；`late_event_probability=0.0` 不扣减延迟；完全空文件、仅表头或无数据行均抛 `ValueError`（由 `test_load_test_rows_rejects_empty_csv` 覆盖）；表头不匹配/列数错误/非法数值抛出含行号的 `ValueError`；`encode_raw_record` 的 key 等于 `application_id` 字节且 JSON 可反序列化、无 NaN/Inf。

Run: `.venv/bin/python -m pytest tests/test_replay.py -q`

Expected: 失败，原因是 `credit_default.replay` 尚未实现。

- [x] **Step 2: 实现测试集读取与事件生成**

在 `src/credit_default/replay.py` 中：

- 用 `csv.reader` 和 `encoding="utf-8-sig"` 逐行解析，不依赖 Spark 或 Kafka；表头必须精确等于 `["", LABEL_COLUMN, *FEATURE_COLUMNS]`；完全空文件、仅表头或无数据行均抛 `ValueError`，不得返回空列表，以免 `--loop` 空转；
- 数据行必须固定为 12 列；只读取 `row[0]` 作为 `row_id`、`row[2:]` 作为 10 个特征，第 2 列只参与行宽校验，不解析、不保存、不输出；`NA`/空串转 `None`，其余值按 `RAW_CSV_SCHEMA` 转为 `int` 或 `float`；
- 缺列、多列、非法整数/浮点、NaN/Inf 均抛出包含行号和列名的 `ValueError`；错误消息不得包含标签值；
- `EventTimeGenerator.next(sequence)` 调用一次 `rng.random()` 决定是否迟到，若随机值 `< late_event_probability` 则减去 `late_event_delay_seconds`，公式为：
  `start_time + timedelta(milliseconds=sequence * event_interval_ms) - timedelta(seconds=injected_late_delay)`；
- `sequence < 0` 抛 `ValueError`；
- `build_raw_event` 只按 `RAW_MESSAGE_COLUMNS` 取值，先写 `schema_version=RAW_MESSAGE_SCHEMA_VERSION`，再写 `application_id`、格式化后的 `event_time`/`ingest_time` 和 10 个特征；
- 不生成 `sequence` 字段，不调用模型，不携带任何标签或派生特征。

- [x] **Step 3: 运行回放单元测试确认 GREEN**

Run: `.venv/bin/python -m pytest tests/test_replay.py -q`

Expected: 全部通过，退出码 0。

---

### Task 4: Kafka producer、CLI、指标与运行脚本

**Files:**
- Create: `src/credit_default/kafka_producer.py`
- Create: `jobs/replay_producer.py`
- Create: `scripts/run_replay_producer.sh`
- Modify: `requirements.txt`
- Modify: `requirements.lock.txt`
- Modify: `tests/test_s4_scripts.sh`
- Test: `tests/test_kafka_producer.py`
- Test: `tests/test_replay_producer.py`

**Interfaces:**
- Produces: `iter_replay_rows(rows: Sequence[ReplayRow], *, limit: int | None, loop: bool) -> Iterator[tuple[int, ReplayRow]]`；`sequence` 从 0 开始全局递增；空 `rows`、`limit <= 0`（含布尔值）或非循环 `limit > len(rows)` 抛 `ValueError`。
- Produces: `class RateLimiter`：`__init__(self, rate_per_second: float, *, clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], None] = time.sleep)`，方法 `wait() -> None`；`rate=0` 为空操作。正速率下首次 `wait()` 立即返回并把下一槽位设为 `now + 1/rate_per_second`；之后若 `now < next_slot`，等待 `next_slot - now` 并将 `next_slot` 增加一个周期；若 `now >= next_slot`，立即返回并把 `next_slot` 重设为 `now + 1/rate_per_second`，不得连续零等待补发漏掉的槽位。
- Produces: `KafkaProducerLike`/`KafkaFutureLike` 最小协议：producer 只需支持 `send(topic, key=bytes, value=bytes)` 并返回带 `get(timeout=float)` 的 future；真实 `KafkaProducer` 与测试 fake 均必须满足该接口。
- Produces: `run_replay_producer(*, producer: KafkaProducerLike, rows: Sequence[ReplayRow], config: ReplayConfig, topic: str, bootstrap_servers: str, input_path: str, summary_path: str | Path, limit: int | None = None, loop: bool = False, ack_timeout_seconds: float = 30.0, clock: Callable[[], datetime] | None = None, monotonic: Callable[[], float] = time.monotonic, sleep: Callable[[float], None] = time.sleep) -> dict[str, object]`；`clock=None` 时使用带时区的当前 datetime，`clock` 仅用于 `ingest_time` 与摘要起止时间，`monotonic`/`sleep` 用于速率和耗时统计并可在测试注入。
- Produces: 摘要 JSON 顶层键固定为 `topic`、`bootstrap_servers`、`input_path`、`started_at`、`finished_at`、`duration_seconds`、`attempted`、`succeeded`、`failed`、`interrupted`、`value_bytes_acknowledged`、`throughput_messages_per_second`、`send_to_ack_latency_ms`、`rate_per_second`、`limit`、`loop`、`random_seed`、`first_application_id`、`last_application_id`。
- Produces: `send_to_ack_latency_ms` 固定包含 `min`、`mean`、`p50`、`p95`、`p99`、`max`，单位为毫秒，仅统计已确认消息；无成功消息时各值为 `null`。分位数使用 nearest-rank：排序后索引为 `max(0, ceil(q * n) - 1)`。
- Produces: `jobs/replay_producer.py` CLI 参数固定为 `--config`、`--input-path`、`--bootstrap-servers`、`--topic`、`--rate`、`--limit`、`--loop`、`--seed`、`--summary-path`。

数量、循环与速率语义固定为：

- 不传 `--limit` 且不传 `--loop`：完整发送输入文件一次；
- 传 `--limit N` 且不传 `--loop`：`N` 必须是正整数且 `N <= 输入行数`，否则退出码 2；
- 传 `--loop` 且不传 `--limit`：持续循环直到用户中断；
- 传 `--loop --limit N`：总共发送 `N` 条，文件回绕时 `sequence` 继续递增、`application_id` 保持不变；
- `--rate 0` 不限速，`--rate > 0` 每秒最多开始发送该数量；未传 `--rate` 时使用 `config.replay.rate_per_second`。

- [x] **Step 1: 写 producer 失败测试**

在 `tests/test_kafka_producer.py` 中使用 fake producer 和可注入时钟覆盖：

```python
def test_iter_replay_rows_wraps_loop_with_global_sequence():
    rows = [_row(1), _row(2)]
    assert [(seq, row.row_id) for seq, row in iter_replay_rows(rows, limit=5, loop=True)] == [
        (0, 1), (1, 2), (2, 1), (3, 2), (4, 1)
    ]


def test_iter_replay_rows_rejects_invalid_limit():
    rows = [_row(1)]
    for invalid_limit in (0, -1, 2):
        with pytest.raises(ValueError):
            list(iter_replay_rows(rows, limit=invalid_limit, loop=False))


def test_iter_replay_rows_rejects_empty_rows():
    with pytest.raises(ValueError):
        list(iter_replay_rows([], limit=None, loop=False))


def test_rate_limiter_schedules_without_catch_up_bursts():
    now = [0.0]
    sleeps = []
    limiter = RateLimiter(
        10.0,
        clock=lambda: now[0],
        sleep=lambda seconds: (sleeps.append(seconds), now.__setitem__(0, now[0] + seconds)),
    )
    limiter.wait()
    limiter.wait()
    limiter.wait()
    assert sleeps == pytest.approx([0.1, 0.1])


def test_rate_limiter_skips_missed_slots_without_bursting():
    now = [0.0]
    sleeps = []
    limiter = RateLimiter(
        10.0,
        clock=lambda: now[0],
        sleep=lambda seconds: (sleeps.append(seconds), now.__setitem__(0, now[0] + seconds)),
    )
    limiter.wait()
    now[0] = 0.35
    limiter.wait()
    limiter.wait()
    limiter.wait()
    assert sleeps == pytest.approx([0.1, 0.1])


@pytest.mark.parametrize("failure_stage", ["send", "ack"])
def test_send_failure_writes_partial_summary_and_raises(tmp_path, failure_stage):
    with pytest.raises(RuntimeError):
        run_replay_producer(
            producer=_FailingProducer(failure_stage),
            rows=[_row(1)],
            config=_replay_config(),
            topic="credit_applications",
            bootstrap_servers="127.0.0.1:9092",
            input_path="synthetic.csv",
            summary_path=tmp_path / "summary.json",
        )
    summary = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert summary["attempted"] == 1
    assert summary["succeeded"] == 0
    assert summary["failed"] == 1
    assert summary["interrupted"] is False


def test_interrupt_writes_partial_summary_and_reraises(tmp_path):
    with pytest.raises(KeyboardInterrupt):
        run_replay_producer(
            producer=_InterruptingProducer(),
            rows=[_row(1)],
            config=_replay_config(),
            topic="credit_applications",
            bootstrap_servers="127.0.0.1:9092",
            input_path="synthetic.csv",
            summary_path=tmp_path / "summary.json",
        )
    summary = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert summary["attempted"] == 1
    assert summary["succeeded"] == 0
    assert summary["failed"] == 0
    assert summary["interrupted"] is True
```

另外测试：循环时同 `row_id` 的 `application_id` 重复而 `event_time` 按全局 sequence 前进；`ingest_time` 来自注入的 `clock` 而不是 `event_time`；失败消息不进入成功数和延迟统计；`RateLimiter(rate_per_second=0)` 不 sleep；nearest-rank 分位数对已知列表结果正确。

Run: `.venv/bin/python -m pytest tests/test_kafka_producer.py -q`

Expected: 失败，原因是模块尚未实现。

- [x] **Step 2: 实现 producer 循环与摘要写入**

在 `src/credit_default/kafka_producer.py` 中实现：

- 在循环内先调用 `RateLimiter.wait()`，再用 `EventTimeGenerator.next(sequence)` 生成 `event_time`；随后立即调用 `clock()` 取得带时区的 `ingest_time`，在调用 `producer.send(topic, key=key, value=value)` 前构造并编码消息；
- 每次只发 1 条并立即调用 `future.get(timeout=ack_timeout_seconds)`；send-to-ack 测量区间从调用 `producer.send()` 前到 `future.get()` 返回，使用注入的 `monotonic`；
- 每次调用 `producer.send()` 前增加 `attempted`；仅 ack 成功后增加 `succeeded`、累计已确认消息的 value 字节数（不含 key）和 latency；send 或 ack 抛出普通异常时增加 `failed`、写出部分摘要后抛出 `RuntimeError`（保留原异常）；捕获 `KeyboardInterrupt` 时设置 `interrupted=True` 且不增加 `failed`，写出部分摘要后原样重新抛出；
- `RateLimiter` 使用 `clock=monotonic` 与 `sleep=sleep` 构造，并严格执行上面的首次立即返回、固定周期等待、落后时重置下一槽位且不连续突发的语义；
- 进度日志只写 stderr，周期输出已确认条数和当前吞吐，不输出原始特征；
- 摘要写入 `summary_path`，自动创建父目录；JSON 使用 UTF-8、`ensure_ascii=False`、`indent=2`。`data/replay/` 已被 `.gitignore` 忽略，摘要不得作为 Git 证据。

- [x] **Step 3: 实现回放 CLI 与运行脚本**

在 `jobs/replay_producer.py` 中实现：

- 提供 `build_parser() -> ArgumentParser` 与 `main(argv: Sequence[str] | None = None) -> int`；`if __name__ == "__main__"` 只执行 `raise SystemExit(main())`；
- 默认读取 `configs/local.yaml`；`--input-path` 支持本地路径和 `file://` URI，若配置的 `raw_test_path` 为 `hdfs://` 等非本地 URI 且未传 `--input-path`，返回退出码 2 并提示传入本地测试 CSV；默认输入路径取配置的 `raw_test_path`，默认输出摘要路径为 `<project_root>/data/replay/producer_summary.json`；
- `--bootstrap-servers` 覆盖 `config.kafka.bootstrap_servers` 并通过 `dataclasses.replace()` 重新触发 `KafkaConfig` 校验；非法值返回退出码 2；
- `--topic` 默认 `config.kafka.raw_topic`，覆盖后复用 topic 校验；若等于 `config.kafka.prediction_topic` 或违反 topic 规则，返回退出码 2，禁止 S4 向预测 topic 发布；
- `--rate`、`--seed` 使用 `dataclasses.replace()` 覆盖后再次触发配置校验；非法值返回退出码 2；
- 退出码固定：参数、配置或输入校验失败返回 2；Kafka 连接、发送或确认失败返回 1；`KeyboardInterrupt` 返回 130；全部确认成功返回 0；
- KafkaProducer 固定 `acks="all"`、`linger_ms=0`、`retries=3`、`request_timeout_ms=30000`、`client_id="credit-default-replay-producer"`；发送 key 和 value 均为 UTF-8 bytes；
- `finally` 中调用 `producer.flush()` 和 `producer.close()`，并打印摘要路径与 `succeeded/failed/throughput` 摘要；不打印配置或环境中的密码。

在 `scripts/run_replay_producer.sh` 中设置 `CREDIT_DEFAULT_PROJECT_ROOT` 和 `PYTHONPATH`，用 `.venv/bin/python` 执行 `jobs/replay_producer.py "$@"`；提供 `--help`，不设置 `set -x`，不暴露 MySQL/Kafka 密码。执行 `chmod +x scripts/run_replay_producer.sh`。

- [x] **Step 4: 安装依赖并锁定版本**

在 `requirements.txt` 增加：

```text
kafka-python==3.0.13
```

运行：

```bash
.venv/bin/python -m pip install kafka-python==3.0.13
.venv/bin/python -m pip freeze | LC_ALL=C sort > requirements.lock.txt
grep -Fx 'kafka-python==3.0.13' requirements.lock.txt
```

Expected: 安装成功，锁定文件包含 `kafka-python==3.0.13`，退出码 0。

- [x] **Step 5: 补充 CLI 测试并确认 GREEN**

在 `tests/test_replay_producer.py` 中通过 monkeypatch `KafkaProducer` 或注入 runner 覆盖：

- `test_cli_help_lists_all_options`：`--help` 进程退出码 0，列出全部 9 个参数；
- `test_cli_rejects_prediction_topic` 与 `test_cli_validation_errors_return_2`：预测 topic、远程 `--input-path`、空 CSV、非循环 `limit > 输入行数`、`--rate` 负数/NaN、`--seed` 非整数、非法 bootstrap 均返回 2；
- `test_cli_send_failure_returns_1`：fake KafkaProducer 发送或确认失败返回 1，并写出部分摘要；
- `test_cli_returns_130_on_keyboard_interrupt`：fake producer 抛出 `KeyboardInterrupt` 返回 130，并写出 `interrupted=true` 摘要；
- `test_cli_success_writes_summary_without_secrets`：成功路径返回 0，摘要字段完整，producer 被 `flush()`/`close()`，stdout/stderr 不包含 `MYSQL_PASSWORD` 内容。

更新 `tests/test_s4_scripts.sh` 检查 `run_replay_producer.sh` 存在、可执行、`bash -n` 通过、使用 `.venv/bin/python` 与 `jobs/replay_producer.py`、无密码输出。不得在 Shell 测试中真的启动无限循环或向生产 topic 写入。

Run: `.venv/bin/python -m pytest tests/test_kafka_producer.py tests/test_replay_producer.py -q`

Run: `bash tests/test_s4_scripts.sh`

Expected: 全部通过，退出码 0。

---

### Task 5: Topic 初始化、真实回放与边界验证

**Files:**
- Create: `scripts/init_kafka_topics.sh`
- Create: `tests/integration/test_s4_kafka.py`
- Modify: `README.md`
- Modify: `tests/test_s4_scripts.sh`

**Interfaces:**
- Produces: `scripts/init_kafka_topics.sh [configs/local.yaml|configs/yarn.yaml]`，默认 `configs/local.yaml`；调用项目配置加载 `bootstrap_servers`、三个 topic、`partitions`、`replication_factor`，并依次幂等创建 `credit_applications`、`credit_predictions`、`credit_applications_smoke`。
- Produces: `tests/integration/test_s4_kafka.py`，默认跳过；仅当 `RUN_KAFKA_INTEGRATION=1` 时连接配置中的真实 Kafka。
- Produces: `README.md` 中的 S4 操作命令、事件时间说明、消息契约摘要和指标口径。

- [x] **Step 1: 写 topic 脚本契约失败测试**

在 `tests/test_s4_scripts.sh` 中断言：`init_kafka_topics.sh` 存在、可执行、`bash -n` 通过、`--help` 可用；使用 `kafka-topics.sh`、`--if-not-exists`、`--bootstrap-server`、三个 topic 名；不得包含 `--delete`、`--alter`、`rm -rf` 或 `set -x`。同时检查 `README.md` 包含 `init_kafka_topics.sh`、`run_replay_producer.sh`、`run_kafka_smoke.sh`。

Run: `bash tests/test_s4_scripts.sh`

Expected: 失败，原因是脚本和 README 尚未完成。

- [x] **Step 2: 实现幂等 topic 初始化**

`scripts/init_kafka_topics.sh` 必须：

- 通过 `.venv/bin/python` 调用 `load_config()` 获取 `bootstrap_servers`、`raw_topic`、`prediction_topic`、`smoke_topic`、`partitions`、`replication_factor`，不解析或打印密码；
- 对三个 topic 分别先检查 `$KAFKA_HOME/bin/kafka-topics.sh --list`，不存在时执行 `--create --if-not-exists --partitions <n> --replication-factor <n> --bootstrap-server <bootstrap>`；
- 已存在的 topic 只打印存在状态，不修改 partition/replication，不删除或重建；
- 任何创建失败立即非零退出，并输出可排查但不含秘密的错误信息；
- 不修改 `scripts/cluster.sh`。

- [x] **Step 3: 编写真实 Kafka 集成测试并默认跳过**

在 `tests/integration/test_s4_kafka.py` 中实现：

- 模块级 `@pytest.mark.skipif(os.getenv("RUN_KAFKA_INTEGRATION") != "1", reason="set RUN_KAFKA_INTEGRATION=1 to run against real Kafka")`；
- 使用配置中的 raw topic；每次发送前后用 `KafkaConsumer.assign/end_offsets` 汇总所有分区 end offset 之和作为基线；
- 在 `tmp_path` 创建 2 行合成 CSV fixture（明确标注为合成数据，不复制真实 `cs-test.csv` 行），通过真实回放 CLI 以 `--loop --limit 5 --rate 0 --summary-path <tmp_path/summary.json>` 发送 5 条，等待并消费新增 offset；
- 断言 raw topic 所有分区 end offset 之和增量为 5，新增消息数等于成功数，key 全部等于 `application_id` 的 UTF-8 字节，value 可解析为 JSON；
- 断言 loop 的 `application_id` 按 2 行循环复用、`event_time` 按全局 sequence 继续前进且同 seed 可复现；
- 断言每条消息字段集合恰好等于 `RAW_MESSAGE_COLUMNS`，无 `row_id`、标签、`dataset_split`、`class_weight` 或 S3 派生字段；
- 断言 `schema_version == "s4-v1"`，两个时间字段可被 `KAFKA_TIMESTAMP_FORMAT` 解析且带时区；
- 不启动 Spark 业务流，不写入 prediction topic，不写 MySQL。

Run: `.venv/bin/python -m pytest tests/integration/test_s4_kafka.py -q`

Expected: 默认输出 skipped，退出码 0。

- [x] **Step 4: 启动真实 Kafka 并幂等初始化 topic**

Run: `bash scripts/cluster.sh status`

第一次初始化 topic：

Run: `bash scripts/init_kafka_topics.sh configs/local.yaml`

第二次重复执行同一命令（验证幂等性，不重建或修改已有 topic）：

Run: `bash scripts/init_kafka_topics.sh configs/local.yaml`

Expected: 两次均退出码 0；`$KAFKA_HOME/bin/kafka-topics.sh --describe` 显示 `credit_applications`、`credit_predictions`、`credit_applications_smoke`，默认 1 partition / 1 replica；第二次仅报告 topic 已存在，不重建或修改已有 topic。

- [x] **Step 5: 执行真实回放并核对 offset、速率和契约**

先分别读取 raw 与 prediction topic 的所有分区 end offset 并求和作为基线。随后运行：

```bash
bash scripts/run_replay_producer.sh \
  --config configs/local.yaml \
  --limit 100 \
  --rate 20 \
  --seed 20261215 \
  --summary-path data/replay/s4_run_summary.json
```

Expected:

- 退出码 0；摘要中 `attempted=100`、`succeeded=100`、`failed=0`；
- raw topic 所有分区 end offset 之和的增量恰好为 100，prediction topic 所有分区 end offset 之和无变化；
- 摘要存在 `duration_seconds`、`throughput_messages_per_second` 和 `send_to_ack_latency_ms` 的 `min/mean/p50/p95/p99/max`；
- 实际运行时长与 `--rate 20` 的受控节奏一致，吞吐和延迟数值来自真实运行，不得预估替代。

从本次新增 offset 中读取 1 条消息，验证 key、JSON 字段和类型。开发日志和报告提纲只记录字段集合、校验结论和带“合成占位值”声明的样例，不粘贴 `cs-test.csv` 原始特征行。

Run:

```bash
RUN_KAFKA_INTEGRATION=1 \
PYSPARK_PYTHON=.venv/bin/python \
PYSPARK_DRIVER_PYTHON=.venv/bin/python \
.venv/bin/python -m pytest tests/integration/test_s4_kafka.py -q
```

Expected: 真实 Kafka 集成测试通过（loop 部分使用合成 fixture），退出码 0。再次确认 prediction topic 所有分区 end offset 之和没有因 S4 回放增加。

- [x] **Step 6: 更新 README 并运行全套验证**

在 `README.md` 增加 S4 最小运行顺序：集群状态、topic 初始化、受控回放、YARN connector smoke、消费消息检查，并明确说明：

- `event_time` 是模拟时间，`ingest_time` 是发送前真实时间；
- 吞吐为逐条 ack 确认口径，延迟为 send-to-ack，不是端到端业务延迟；
- S4 只创建 prediction topic，不发布预测消息；
- 不在 S4 加载模型或写 MySQL。

运行：

```bash
PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q
bash tests/test_s4_scripts.sh
bash tests/test_cluster_script.sh
bash -n scripts/*.sh
git diff --check
```

Expected: pytest 全部通过（默认集成测试按环境跳过）；Shell 契约、集群状态和语法检查退出码 0；`git diff --check` 无输出。

---

### Task 6: S4 开发日志、报告提纲与阶段验收

**Files:**
- Modify: `docs/dev-log/YYYY-MM-DD-S4-kafka-replay.md`（继续维护 Task 1 Step 0 创建的唯一 S4 日志）
- Create: `reports/s4/experiment-report-outline.md`
- Modify: `docs/dev-log/INDEX.md`
- Modify: `docs/PROJECT_STATE.md`
- Modify: `README.md`（仅在最终命令或口径与实现不一致时）

**Interfaces:**
- Consumes: 前述任务的实际命令输出、YARN Application ID、topic/offset、吞吐与 send-to-ack 延迟、失败与修复记录。
- Produces: 持续维护的 S4 唯一开发日志、S4 报告提纲、更新后的开发日志索引与项目状态；不得创建 `reports/s4/evidence/`、编号日志或截图目录。

- [x] **Step 1: 完成唯一 S4 开发日志**

继续维护 Task 1 Step 0 创建的唯一 S4 开发日志，在同一篇日志中补齐：

- S3 用户验收事实与本阶段启动日期；
- 阶段读取的上下文与范围边界；
- 接口变更表：`AppConfig.kafka/replay`、`KafkaConfig`、`ReplayConfig`、消息 Schema/常量、producer CLI 参数在实现前后的差异、影响模块、兼容性处理与验证方式；
- 每个任务的实际命令、退出码、测试通过/跳过数量、失败与修复；
- Task 1 的真实 YARN Application ID、YARN 最终状态、connector 坐标、checkpoint 恢复的 3→3→5 行结果；
- topic 列表、partition/replication、回放前后 offset、成功/失败条数、实际吞吐和 send-to-ack 延迟分布；
- `application_id`、`event_time`、`ingest_time` 的生成逻辑与限制；
- 在线消息字段校验结论与合成占位样例，不粘贴真实测试集行；
- AI 协助内容、人工验证方式和未解决限制。

- [x] **Step 2: 只创建 S4 报告提纲**

按 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md` 创建 `reports/s4/experiment-report-outline.md`，包含：实验目标与范围、环境版本、Kafka connector YARN 验证（引用 D-003）、模拟事件时间设计（引用 D-004）、消息契约与标签隔离、回放参数、topic/offset 事实、吞吐与延迟结果、失败与修复、边界限制、AI 使用声明和待验收后正式报告计划。不得创建任何 evidence 文件或截图目录。

若实现改变了 `docs/learning/report.md` 中 D-003/D-004 的既有口径，必须在同一次修改中明确更新对应决策记录、理由和验证证据；无变化则不改写历史决策。

- [x] **Step 3: 更新索引与项目状态，停在待验收**

更新 `docs/dev-log/INDEX.md`，新增 S4 行并链接唯一日志，状态写“待验收”。更新 `docs/PROJECT_STATE.md`：

- 当前阶段：S4 模拟流与 Kafka；
- 阶段状态：待验收；
- 当前有效 Kafka/replay 接口与消息契约；
- 已完成、未完成和下一步依赖；
- 明确 S5 尚未开始，S4 不发布预测 topic、不加载模型、不写 MySQL。

不得把 S4 标记为“已完成”，不得提前启动 S5。

- [x] **Step 4: 最终验证与安全/忽略检查**

Run:

```bash
PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q
RUN_KAFKA_INTEGRATION=1 PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/integration/test_s4_kafka.py -q
bash tests/test_s4_scripts.sh
bash tests/test_cluster_script.sh
bash -n scripts/*.sh
test ! -e reports/s4/evidence
git diff --check
```

Expected: 所有实际运行的测试与脚本通过；真实 Kafka 集成测试通过；`reports/s4/evidence` 不存在；`git diff --check` 无输出。检查 `git status` 与忽略规则，确认 `.env`、原始 CSV、Kafka/JDBC JAR、模型、checkpoint、summary 和运行日志未进入拟提交文件；对拟提交文本扫描硬编码密码或密钥。

- [x] **Step 5: 报告提交内容并等待授权**

向用户报告：拟提交文件清单、建议提交信息、完整验证结果、实际 YARN Application ID、可复现计数与可变化标识。等待用户在当次对话中明确授权后再执行 `git commit`；未获授权不得提交，也不得自行标记阶段完成。

## 验收标准

- [x] 只有用户明确验收 S3 后才开始 S4；本计划未改变 S3 状态，S4 完成前不启动 S5—S8。
- [x] Task 1 先于业务回放代码完成，并在真实 YARN 上通过 `spark-submit --master yarn` 验证固定 connector 坐标；记录实际 YARN Application ID，checkpoint 重启后 3→3→5 只消费新增 offset。
- [x] `KafkaConfig`、`ReplayConfig`、`AppConfig.kafka/replay` 已实现；旧 YAML 兼容，非法 bootstrap/topic/time/rate/probability/delay/seed/partition/replication 抛 `ValueError`。
- [x] 原始/预测消息契约在 `schemas.py` 中固定，版本、字段顺序、类型和 `KAFKA_TIMESTAMP_FORMAT` 有测试；原始消息严格不含 `row_id`、标签、划分/权重或 S3 派生特征。
- [x] `application_id = cs-test-{row_id}`；循环回放时 ID 重复但全局 `sequence` 递增，`event_time` 按公式继续前进；同 seed 事件时间可复现。
- [x] `event_time` 与 `ingest_time` 语义分离；`ingest_time` 在实际 `producer.send()` 前由真实时钟生成，且两者均不进入模型特征。
- [x] 生产者支持 `--config`、`--input-path`、`--bootstrap-servers`、`--topic`、`--rate`、`--limit`、`--loop`、`--seed`、`--summary-path`；数量、速率、循环和失败退出语义有测试。
- [x] 真实回放后 raw topic 所有分区 end offset 之和的增量与成功条数一致；prediction topic 所有分区 end offset 之和在 S4 没有增加；topic 初始化幂等且不删除或重建已有 topic。
- [x] 记录实际成功/失败条数、吞吐量、send-to-ack 延迟 min/mean/p50/p95/p99/max 和合成占位消息样例；不把受控回放吞吐声称为 Kafka 峰值吞吐或端到端延迟。
- [x] 所有 Python、Shell、真实 Kafka 集成测试和集群检查实际通过；运行成果可复现，不伪造输出。
- [x] 未创建 `reports/s4/evidence/`、编号日志或截图目录；未提交 `.env`、原始数据、JAR、模型、checkpoint、summary 或日志。
- [x] S4 唯一开发日志、报告提纲、`docs/dev-log/INDEX.md` 与 `docs/PROJECT_STATE.md` 已更新；阶段状态停在“待验收”，未经当次明确授权未执行 `git commit`。

> 执行记录：S4 技术实现与最终验证完成，阶段保持“待验收”；拟提交内容、建议提交信息和验证结果在当前会话汇报后等待用户明确授权，未执行 `git commit`，S5 尚未开始。
