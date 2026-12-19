# 2026-12-15 S4 模拟流与 Kafka

- 阶段：S4
- 状态：已完成（2026-12-15 用户验收；2026-12-19 同步状态）
- 文档状态：已冻结（2026-12-19 统一归档；仅允许带日期的更正）
- 阶段开始日期：2026-12-15
- 最后更新：2026-12-19（状态同步与路径更正）
- 关联计划：`docs/superpowers/plans/2026-12-15-S4-kafka-replay.md`
- 唯一日志规则：本阶段只维护本文件；不得创建同阶段重复日志

## 1. 阶段目标与范围

本阶段先验证 Spark Kafka connector 在 YARN 上的最小端到端链路和 checkpoint 恢复，再实现从 `cs-test.csv` 生成确定性模拟事件并通过独立 Python Kafka producer 回放的标准流程，记录 topic、offset、吞吐量和 send-to-ack 延迟。

本阶段包含：

- Spark Kafka connector 固定依赖、YARN smoke job、checkpoint 3→3→5 恢复验证；
- `KafkaConfig`、`ReplayConfig`、`AppConfig.kafka/replay` 及原始/预测消息契约；
- `cs-test.csv` 无标签读取、模拟事件时间生成和防标签泄漏；
- 单条在途、逐条 ack 的 Kafka producer、CLI、限速器、摘要指标与运行脚本；
- topic 幂等初始化、真实 Kafka 回放、合成 fixture 集成测试；
- S4 唯一开发日志、`reports/s4/experiment-report-outline.md`、索引与项目状态更新。

本阶段不包含：

- S5 模型加载、Structured Streaming 业务推理、MySQL 写入或 prediction topic 发布；
- S6 Watermark、窗口聚合；
- S7 图表；
- FastAPI、MLflow、Airflow、Docker 或其他范围外增强。

## 2. 启动核对

- 用户于 2026-12-15 明确确认 S3 已验收；S3 日志已记录验收并冻结；
- 已阅读 `docs/PROJECT_STATE.md`、`docs/dev-log/INDEX.md`、`docs/dev-log/README.md`、S3 唯一开发日志、当前 S4 计划和总体设计/数据契约；
- S3 无未决阻塞问题；S3 实现改动仍未提交，未获当前对话的 Git 提交授权；
- 基线 Git：`HEAD=320819a`；工作区当时已有 S4 计划文件与计划索引改动；
- 基线环境：`spark-submit --version` → Spark 3.5.1、Scala 2.12.18、OpenJDK 11.0.31；`.venv/bin/python --version` → Python 3.11.18；
- 基线集群：初始 `bash scripts/cluster.sh status` 显示 HDFS/YARN/ZooKeeper/Kafka 未运行、MySQL 正常，退出码 1；执行 `bash scripts/cluster.sh start` 后 Kafka 第 1 次等待超时、第 2 次成功，最终 HDFS、YARN、ZooKeeper、Kafka、MySQL 五项 OK。

## 3. 开发方式与边界规则

- 按计划 Task 1—6 顺序执行；Task 1 的 YARN connector smoke 必须先于业务回放实现；
- 使用 TDD：先写失败测试并记录 RED，再最小实现并记录 GREEN；
- 不在未获当次明确授权时执行 `git commit`；
- 不创建 `reports/s4/evidence/`、编号日志或截图目录；开发事实统一写入本日志；
- S4 只回放 `cs-test.csv`，不加载模型、不写 MySQL、不向 prediction topic 发布消息。

## 4. AI 声明

- AI 协助：阅读项目规范与计划、按测试驱动实现代码与测试、执行真实 YARN/Kafka 验证、定位失败并修复、维护开发记录；
- 人工验证：用户需审阅 S4 开发日志、实验报告提纲、测试结果、YARN smoke、topic/offset、摘要指标与消息契约后再决定是否验收；
- 阶段完成状态由用户验收决定，AI 不自行标记“已完成”。

## 5. 工作记录

### 2026-12-15：Task 1 Step 0 启动核对与基线

- 确认用户已明确验收 S3；更新 S3 日志为已完成并冻结，建立唯一 S4 开发日志；
- 基线命令与结果：
  - `bash scripts/cluster.sh status` → 初始退出码 1（HDFS/YARN/ZooKeeper/Kafka WARN，MySQL OK）；
  - `bash scripts/cluster.sh start` → 退出码 0，最终五项 OK；
  - `spark-submit --version` → Spark 3.5.1、Scala 2.12.18、OpenJDK 11.0.31；
  - `.venv/bin/python --version` → Python 3.11.18；
- 下一步：Task 1 先写 `tests/test_s4_scripts.sh` 失败契约，再实现最小 smoke job 与 YARN 提交脚本。

### 2026-12-15：Task 1 Step 1 Shell 契约 RED

- 新建 `tests/test_s4_scripts.sh`，先固定 `scripts/run_kafka_smoke.sh` 与 `jobs/kafka_connector_smoke.py` 的存在、可执行、帮助、`bash -n`、`--master yarn`、固定 connector 坐标、`spark.jars.ivy` 与禁止本地 master/密码泄漏契约；
- 执行 `bash tests/test_s4_scripts.sh` → 退出码 1，输出 `[FAIL] missing required file: scripts/run_kafka_smoke.sh`，符合预期。

### 2026-12-15：Task 1 最小 connector smoke 与真实 YARN 验证

- 实现 `jobs/kafka_connector_smoke.py`：读取 Kafka，投影 `value/topic/partition/offset/kafka_timestamp/kafka_timestamp_type`，使用 `trigger(availableNow=True)` 写入 Parquet，并在结束时打印 `application_id` 与 `smoke_rows`；
- 实现 `scripts/run_kafka_smoke.sh`：只在 `spark.master == yarn` 时提交，固定 `--master yarn --deploy-mode client --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`，Ivy 缓存写 `lib/kafka/ivy`，并向 YARN 传入项目 `.venv` Python；
- `.gitignore` 增加 `lib/kafka/`；
- 契约测试首次运行失败原因：新增 Shell 测试对以 `--` 开头的 token 使用 `grep -Fq "$token"`，被 grep 识别为选项；为测试命令补充 `--` 终止选项解析后重跑 `bash tests/test_s4_scripts.sh` → `[PASS] S4 shell contracts`，退出码 0；`bash -n scripts/*.sh` → 退出码 0；
- connector 依赖解析：共 11 个 artifact 下载到 `lib/kafka/ivy/cache` 并复制到 `lib/kafka/ivy/jars`（合计约 56,767 kB），包含 `spark-sql-kafka-0-10_2.12-3.5.1.jar` 与 `kafka-clients-3.4.1.jar`；
- smoke topic `credit_applications_smoke` 初始 end offset 为 `credit_applications_smoke:0:0`；发送 3 条 `{"smoke_id":"001".."003"}` 后执行 `bash scripts/run_kafka_smoke.sh configs/yarn.yaml`：
  - 第 1 次：`application_id=application_1797342182028_0001`，`smoke_rows=3`，退出码 0；`yarn application -status` → `State: FINISHED`、`Final-State: SUCCEEDED`；
  - 第 2 次（不发送新消息）：`application_id=application_1797342182028_0002`，`smoke_rows=3`，退出码 0；YARN 状态 `FINISHED / SUCCEEDED`，确认 checkpoint 不重复消费旧 offset；
  - 再发送 `smoke_id=004/005` 后第 3 次：`application_id=application_1797342182028_0003`，`smoke_rows=5`，退出码 0；YARN 状态 `FINISHED / SUCCEEDED`；
- 核对结果：HDFS checkpoint 路径存在 `commits/`、`offsets/`、`sources/`、`metadata`；输出 Parquet 读取 Schema 为 `value,topic,partition,offset,kafka_timestamp,kafka_timestamp_type`，总行数 5；Kafka smoke topic end offset 为 `credit_applications_smoke:0:5`；
- Task 1 完成；可以进入 Task 2—5 业务回放实现。

#### 接口变更（Task 1）

| 项目 | Before | After |
|---|---|---|
| Kafka connector 验证 | 无 Spark Kafka connector 依赖与运行验证 | 固定使用 `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`，Ivy 缓存位于 `lib/kafka/ivy`，本地运行产物被忽略 |
| Smoke job | 无 | `jobs/kafka_connector_smoke.py --bootstrap-servers ... --topic ... --checkpoint-path ... --output-path ... [--starting-offsets earliest|latest]` |
| YARN smoke 脚本 | 无 | `scripts/run_kafka_smoke.sh [configs/yarn.yaml]`，仅允许 `spark.master == yarn`，固定以 YARN client 模式提交 |
| Smoke 输出 | 无 | Parquet 列固定为 `value,topic,partition,offset,kafka_timestamp,kafka_timestamp_type` |

- Affected modules：`jobs/kafka_connector_smoke.py`、`scripts/run_kafka_smoke.sh`、`.gitignore`、`tests/test_s4_scripts.sh`。
- Compatibility handling：不改动 `scripts/cluster.sh`，不创建或删除已有 topic；脚本通过 `--if-not-exists` 幂等创建 smoke topic；未写入 prediction topic、模型或 MySQL。
- Verification：Shell 契约与 shell 语法通过；三次真实 YARN smoke 状态均为 `FINISHED / SUCCEEDED`，checkpoint 恢复结果 `3 → 3 → 5`，输出 Schema 与 Kafka offset 已实际核对。

### 2026-12-15：Task 2 Step 1 配置契约 RED

- 在 `tests/test_config.py` 增加 `KafkaConfig`、`ReplayConfig`、`AppConfig.kafka/replay` 的默认值、旧 YAML 兼容、环境变量覆盖、local/yarn 一致性和非法参数校验测试；
- 执行 `.venv/bin/python -m pytest tests/test_config.py -q` → 退出码 `2`，收集阶段报错 `ImportError: cannot import name 'KafkaConfig' from 'credit_default.config'`，符合预期 RED；
- 下一步：实现配置类与 `load_config()` 校验，并补齐 local/yarn YAML 与 `.env.example`。

### 2026-12-15：Task 2 Step 2 Kafka/Replay 配置 GREEN

- 实现 `KafkaConfig`、`ReplayConfig` 与 `AppConfig.kafka/replay` 默认字段；
- 实现 bootstrap `host:port`、topic 合法性/互异、分区/副本、aware datetime、整数/有限浮点、概率与速率校验；`load_config()` 支持缺失节默认值及 4 个 Kafka 环境变量覆盖；
- 更新 `configs/local.yaml`、`configs/yarn.yaml` 为一致的 `kafka`/`replay` 默认节，`.env.example` 增加 `KAFKA_SMOKE_TOPIC=credit_applications_smoke`；
- 执行 `.venv/bin/python -m pytest tests/test_config.py -q` → `97 passed in 0.30s`，退出码 0。

### 2026-12-15：Task 2 Step 3 消息契约 RED

- 在 `tests/test_schemas.py` 增加原始/预测消息常量、字段顺序、nullability、类型、标签/内部字段排除和 Kafka 时间格式解析测试；
- 执行 `.venv/bin/python -m pytest tests/test_schemas.py -q` → 退出码 `2`，收集阶段报错 `ImportError: cannot import name 'KAFKA_TIMESTAMP_FORMAT' from 'credit_default.schemas'`，符合预期 RED。

### 2026-12-15：Task 2 Step 4 消息契约 GREEN

- 在 `src/credit_default/schemas.py` 固定 `s4-v1` 原始/预测消息契约、字段顺序、类型、nullability、`KAFKA_TIMESTAMP_FORMAT` 与 `RISK_BANDS`；原始消息只包含 4 个元数据字段与 10 个特征，不包含标签、`row_id`、划分/权重或 S3 派生特征；
- 执行 `.venv/bin/python -m pytest tests/test_schemas.py tests/test_config.py -q` → `105 passed in 8.68s`，退出码 0；
- 执行 `.venv/bin/python -m pytest tests/test_model_artifacts.py tests/test_train_model.py -q` → `20 passed in 62.98s`，退出码 0，确认 `AppConfig` 新增默认字段保持旧构造调用兼容。

### 2026-12-15：Task 3 Step 1 回放生成器 RED

- 新建 `tests/test_replay.py`，使用合成 CSV fixture 覆盖：忽略标签列与 `NA`/空串映射、空/仅表头 CSV、表头与列宽校验、非法整数/浮点/NaN/Inf、错误信息含行号与列名且不泄露标签、事件时间公式与 RNG 逐 sequence 消耗、同 seed 可复现、消息字段顺序与标签隔离、毫秒时间格式、key/紧凑 JSON 与拒绝非有限数字；
- 执行 `.venv/bin/python -m pytest tests/test_replay.py -q` → 退出码 `2`，收集阶段报错 `ModuleNotFoundError: No module named 'credit_default.replay'`，符合预期 RED。

### 2026-12-15：Task 3 回放读取与消息生成 GREEN

- 实现 `src/credit_default/replay.py`：`ReplayRow`、`load_test_rows()`、`application_id_for_row()`、`format_kafka_timestamp()`、`EventTimeGenerator`、`build_raw_event()`、`encode_raw_record()`；
- 读取器使用 `utf-8-sig`，严格校验表头与 12 列行宽，不解析/保存/输出标签列；支持 `NA`/空值为 `None`，拒绝非法数字与非有限浮点，错误包含行号与列名且不泄露标签；
- 事件时间按固定公式生成，每个 sequence 消耗一次 RNG；原始事件键顺序严格等于 `RAW_MESSAGE_COLUMNS`，JSON 紧凑编码且 `allow_nan=False`；
- 执行 `.venv/bin/python -m pytest tests/test_replay.py -q` → `24 passed in 0.10s`，退出码 0。

### 2026-12-15：Task 4 Step 1 Producer 失败测试 RED

- 新建 `tests/test_kafka_producer.py`，使用 fake producer、可注入时钟与 monotonic 覆盖：loop/limit 全局 sequence、空 rows 与非法 limit、RateLimiter 固定节奏与落后不补发、send/ack 失败及中断摘要、loop 重复 `application_id` 与递增 `event_time`、`ingest_time` 时钟来源、失败消息不计成功/延迟、nearest-rank 分位数、摘要固定键顺序及不泄露原始特征；
- 执行 `.venv/bin/python -m pytest tests/test_kafka_producer.py -q` → 退出码 `2`，收集阶段报错 `ModuleNotFoundError: No module named 'credit_default.kafka_producer'`，符合预期 RED。

### 2026-12-15：Task 4 Step 2 Producer 循环与摘要 GREEN

- 实现 `src/credit_default/kafka_producer.py`：`RateLimiter`、`iter_replay_rows()`、`run_replay_producer()`，逐条 `send()` + `future.get(timeout=30.0)`，仅 ack 成功计入成功数、value 字节和 send-to-ack 延迟，写固定结构与固定键顺序的摘要 JSON；
- 首次运行 `.venv/bin/python -m pytest tests/test_kafka_producer.py -q` 有 5 个失败，原因是测试 fake producer 在未配置延迟时将单调时钟状态从 `None` 相减；修正测试 fixture 为未配置延迟时返回 `None` 后重跑；
- 重跑 `.venv/bin/python -m pytest tests/test_kafka_producer.py -q` → `28 passed in 0.10s`，退出码 0；
- 下一步：先写 `jobs/replay_producer.py` CLI 与 `scripts/run_replay_producer.sh` 的失败测试，再实现并锁定 `kafka-python==3.0.13`。

### 2026-12-15：Task 4 Step 3—5 回放 CLI、依赖锁定与 GREEN

- CLI RED：新建 `tests/test_replay_producer.py` 并扩展 `tests/test_s4_scripts.sh` 后，执行 `.venv/bin/python -m pytest tests/test_replay_producer.py -q` → 退出码 `2`，收集阶段报错 `ImportError: cannot import name 'replay_producer' from 'jobs'`；Shell 契约同时报 `missing required file: scripts/run_replay_producer.sh`，均符合预期 RED；
- 实现 `jobs/replay_producer.py`：提供 `build_parser()` 与 `main()`，支持 `--config`、`--input-path`、`--bootstrap-servers`、`--topic`、`--rate`、`--limit`、`--loop`、`--seed`、`--summary-path` 共 9 个选项；默认读取 `configs/local.yaml` 与配置中的 `raw_test_path`，默认摘要写入 `<project_root>/data/replay/producer_summary.json`；拒绝远程输入 URI、空输入、非循环超限 `--limit`、非法 bootstrap/topic/rate/seed，且禁止 `--topic` 等于 prediction topic；
- CLI 退出语义：参数/配置/输入校验失败返回 `2`，Kafka 连接、发送或确认失败返回 `1`，`KeyboardInterrupt` 返回 `130`，全部确认成功返回 `0`；`finally` 中调用 producer `flush()` 与 `close()`，且不打印配置或环境中的密码；
- KafkaProducer 固定参数：`acks="all"`、`linger_ms=0`、`retries=3`、`request_timeout_ms=30000`、`client_id="credit-default-replay-producer"`；消息 key/value 均为 UTF-8 bytes；
- 实现 `scripts/run_replay_producer.sh`：设置 `CREDIT_DEFAULT_PROJECT_ROOT` 与 `PYTHONPATH`，使用 `.venv/bin/python` 执行 `jobs/replay_producer.py "$@"`；通过 `--help` 与 `bash -n` 检查；
- 依赖锁定：`requirements.txt` 增加 `kafka-python==3.0.13`；本轮重新执行 `.venv/bin/python -m pip install kafka-python==3.0.13 && .venv/bin/python -m pip freeze | LC_ALL=C sort > requirements.lock.txt && grep -Fx 'kafka-python==3.0.13' requirements.txt requirements.lock.txt` → 退出码 `0`，输出 `Requirement already satisfied: kafka-python==3.0.13`，两个依赖文件均匹配；
- GREEN：`.venv/bin/python -m pytest tests/test_kafka_producer.py tests/test_replay_producer.py -q` → `38 passed, 218 warnings in 0.95s`，退出码 `0`；warnings 来自 `kafka-python` 第三方依赖；
- 在 Task 5 新增 topic 契约前的 `bash tests/test_s4_scripts.sh` → `[PASS] S4 shell contracts`，退出码 `0`；

### 2026-12-15：Task 5 Step 1—2 topic 初始化契约与实现

- Shell 契约 RED：在 `tests/test_s4_scripts.sh` 增加对 `scripts/init_kafka_topics.sh` 与 README 的契约检查，执行 `bash tests/test_s4_scripts.sh` → 退出码 `1`，输出 `[FAIL] missing required file: scripts/init_kafka_topics.sh`；
- 实现 `scripts/init_kafka_topics.sh`：通过 `.venv/bin/python` 调用 `load_config()` 读取 Kafka bootstrap、三个 topic 名、partitions 与 replication_factor；对每个 topic 先执行 `$KAFKA_HOME/bin/kafka-topics.sh --list`，不存在时使用 `--create --if-not-exists --partitions ... --replication-factor ... --bootstrap-server ...` 创建；已存在时只输出 `[EXISTS]`，不删除、不修改、不重建，也不引用密码变量；
- 补齐脚本后再次执行 `bash tests/test_s4_scripts.sh` → 退出码 `1`，输出 `[FAIL] README.md missing required S4 command reference: init_kafka_topics.sh`，说明 init 脚本自身契约检查已通过，但 README 尚未同步；
- 之后按 Task 5 Step 6 更新 `README.md`，最终 Shell 契约结果见后文最终验证；

### 2026-12-15：Task 5 Step 3—5 真实 Kafka 初始化、回放与集成验证

- 集群状态：`bash scripts/cluster.sh status` → 退出码 `0`，HDFS、YARN、ZooKeeper、Kafka、MySQL（只读 `SELECT 1`）五项均为 `OK`；
- topic 首次初始化：`bash scripts/init_kafka_topics.sh configs/local.yaml` → 退出码 `0`，输出：
  - `Created topic credit_applications.`
  - `Created topic credit_predictions.`
  - `[EXISTS] topic=credit_applications_smoke`
- topic 再次初始化：同一命令 → 退出码 `0`，三个 topic 均为 `[EXISTS]`，确认幂等且未重建/修改；
- `kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe` 实际结果：三个 topic 均为 `PartitionCount: 1`、`ReplicationFactor: 1`；TopicId 分别为 `credit_applications=Mt3Vyp1QRRWUl97d6-cnIQ`、`credit_predictions=waYF70bpQEW0Jy7_1lCfkA`、`credit_applications_smoke=ptB2rZ9XSWebdtCtUz5m8Q`（TopicId 属于可变运行标识，不承诺复现）；Kafka CLI 输出 SLF4J multiple bindings 警告，但退出码为 `0`；
- 输入安全核对：未打印 CSV 数据行，仅核对 `data/raw/give-me-some-credit/cs-test.csv` → `exists=True`、`header_matches=True`、`column_count=12`，表头符合 `["", SeriousDlqin2yrs, *FEATURE_COLUMNS]`；
- 回放前真实 offset：`credit_applications` partitions `[0]`、end_offsets `[0]`、sum `0`；`credit_predictions` partitions `[0]`、end_offsets `[0]`、sum `0`；
- 真实受控回放命令：

```bash
bash scripts/run_replay_producer.sh \
  --config configs/local.yaml \
  --limit 100 \
  --rate 20 \
  --seed 20261215 \
  --summary-path data/replay/s4_run_summary.json
```

- 回放实际结果：退出码 `0`；stdout 输出 `progress: succeeded=100 throughput_messages_per_second=20.18`、`summary_path=data/replay/s4_run_summary.json`、`succeeded=100`、`failed=0`、`throughput_messages_per_second=20.18`；
- 摘要实际值：`attempted=100`、`succeeded=100`、`failed=0`、`interrupted=false`、`duration_seconds=4.956341203999727`、`throughput_messages_per_second=20.17617348847993`、`rate_per_second=20.0`、`limit=100`、`loop=false`、`random_seed=20261215`、`value_bytes_acknowledged=45427`、`first_application_id=cs-test-1`、`last_application_id=cs-test-100`；
- 摘要实际 send-to-ack 延迟（毫秒）：`min=2.5603169997339137`、`mean=4.09465643004296`、`p50=3.783101999943028`、`p95=5.670065999765939`、`p99=10.871849000068323`、`max=13.226541999756591`；
- 回放后真实 offset：`credit_applications` end_offsets `[100]`、sum `100`（增量恰好 100）；`credit_predictions` end_offsets `[0]`、sum `0`（无增量）；
- 从新增 offset 中读取 offset 0 进行契约校验（不记录/不打印真实特征行）：key 与 value 均为 bytes；key 等于 `application_id` 的 UTF-8 bytes；JSON 字段集合恰好为 14 个 `RAW_MESSAGE_COLUMNS`；不包含 `row_id`、`SeriousDlqin2yrs`、`dataset_split`、`class_weight` 或 S3 派生特征；`schema_version="s4-v1"`；`event_time` 与 `ingest_time` 均符合 `yyyy-MM-dd'T'HH:mm:ss.SSSXXX` 且带时区；所有字段类型与 `RAW_MESSAGE_SCHEMA` 一致；
- 真实 Kafka 集成测试首次失败与修复：`tests/integration/test_s4_kafka.py` 的 `KafkaConsumer` 初始设置 `api_version_auto_timeout_ms`，运行时报 `KafkaConfigurationError: Unrecognized configs: {'api_version_auto_timeout_ms'}`；核对 `KafkaConsumer.DEFAULT_CONFIG` 后移除该参数并改用 `request_timeout_ms=15000`，默认跳过与真实集成测试均通过；
- 真实集成测试执行：

```bash
RUN_KAFKA_INTEGRATION=1 \
PYSPARK_PYTHON=.venv/bin/python \
PYSPARK_DRIVER_PYTHON=.venv/bin/python \
.venv/bin/python -m pytest tests/integration/test_s4_kafka.py -q
```

- 真实集成测试结果：`1 passed, 218 warnings in 0.97s`，退出码 `0`；测试使用 2 行明确标注的合成 fixture 以 `--loop --limit 5 --rate 0 --seed 20261215` 发送 5 条，验证 raw 增量 5、prediction 不增加、key/字段全集/类型/版本/时间格式/loop 序列与同 seed 复现；该测试不启动 Spark 业务流、不写 MySQL、不向 prediction topic 发布消息；
- 集成测试后再次查询真实 offset：`credit_applications` sum `105`（100 条真实回放 + 5 条合成 fixture）、`credit_predictions` sum `0`、`credit_applications_smoke` sum `5`；raw 累计 end offset 会随后续 opt-in 集成测试增加，prediction 在 S4 保持 `0`；

### 2026-12-15：application_id、event_time 与 ingest_time 生成逻辑及限制

- `application_id = cs-test-{row_id}`：由 `application_id_for_row()` 固定生成；循环回放同一行再次发送时 ID 保持不变，表示重复投递同一业务记录，S4 不添加 cycle 后缀；S5 必须据此实现幂等写入；
- `event_time`：`EventTimeGenerator.next(sequence)` 按 `start_time + sequence * event_interval_ms - injected_late_delay` 生成；`sequence` 从 0 开始、跨文件循环连续递增；每个 sequence 消耗一次以 `random_seed` 初始化的 RNG，因此同配置同 seed 可复现，迟到事件注入由 `late_event_probability` 与 `late_event_delay_seconds` 控制；
- `ingest_time`：在 `run_replay_producer()` 内、每条消息调用 `producer.send()` 前通过真实带时区系统时钟 `datetime.now().astimezone()` 获取；不来自 `event_time`，也不是固定常量；
- 两者均只作为流处理元数据，不进入模型特征；`event_time` 是课程演示用的虚拟时间线，不是原始业务发生时间，不能据此声称真实申请时序；
- 生产者强制单条在途并逐条等待 `future.get(timeout=30.0)`；吞吐量只统计已确认成功条数，失败消息不计入成功数、value 字节或延迟；`RateLimiter` 的 `rate=0` 表示不限速，非零 rate 控制发送上限，落后时不突发补发；
- 摘要中 `send_to_ack_latency_ms` 使用 nearest-rank 计算 `min/mean/p50/p95/p99/max`，是 send-to-ack 延迟，不是 Kafka→Spark→MySQL 端到端业务延迟，也不是 Kafka 峰值吞吐。

### 2026-12-15：合成占位原始消息样例（非真实测试集行）

以下 JSON 仅用于说明 `s4-v1` 字段顺序与消息形状；所有特征值均为课程测试用合成占位值，不对应任何真实 `cs-test.csv` 行：

```json
{
  "schema_version": "s4-v1",
  "application_id": "cs-test-900001",
  "event_time": "2026-12-13T10:00:00.000+08:00",
  "ingest_time": "2026-12-15T22:00:00.123+08:00",
  "RevolvingUtilizationOfUnsecuredLines": 0.11,
  "age": 31,
  "NumberOfTime30-59DaysPastDueNotWorse": 0,
  "DebtRatio": 111.1,
  "MonthlyIncome": 4100.0,
  "NumberOfOpenCreditLinesAndLoans": 3,
  "NumberOfTimes90DaysLate": 0,
  "NumberRealEstateLoansOrLines": 1,
  "NumberOfTime60-89DaysPastDueNotWorse": 0,
  "NumberOfDependents": 1
}
```

### 2026-12-15：Task 6 最终验证、安全/忽略检查与待验收

- 完整 Python 测试命令：

```bash
PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q
```

  实际结果：`307 passed, 3 skipped, 340 warnings in 164.25s (0:02:44)`，退出码 `0`；默认跳过真实 Kafka 集成测试，warnings 来自第三方依赖与既有测试；
- 真实 Kafka 集成复验命令：

```bash
RUN_KAFKA_INTEGRATION=1 \
PYSPARK_PYTHON=.venv/bin/python \
PYSPARK_DRIVER_PYTHON=.venv/bin/python \
.venv/bin/python -m pytest tests/integration/test_s4_kafka.py -q
```

  实际结果：`1 passed, 218 warnings in 1.05s`，退出码 `0`；
- 集成复验后的真实 offset 查询（使用 `KafkaConsumer.end_offsets()`，只查询 offset，不读取或打印消息值）：
  - `credit_applications`：1 partition，`p0=110`，合计 `110`；
  - `credit_predictions`：1 partition，`p0=0`，合计 `0`；
  - `credit_applications_smoke`：1 partition，`p0=5`，合计 `5`；
  - 说明：raw 的累计 `110` 包含历史 100 条真实回放以及历史/本次 opt-in 集成测试共 10 条合成 fixture；累计 end offset 属于可变运行状态，不承诺后续保持同一数值；
- Shell/检查结果：
  - `bash tests/test_s4_scripts.sh` → `[PASS] S4 shell contracts`，退出码 `0`；
  - `bash tests/test_cluster_script.sh` → `[PASS] cluster.sh 帮助与整体状态检查通过`，退出码 `0`；
  - `bash -n scripts/*.sh` → 无输出，退出码 `0`；
  - `test ! -e reports/s4/evidence` → 无输出，退出码 `0`；
  - `git diff --check` → 无输出，退出码 `0`；
  - `bash scripts/cluster.sh status` → HDFS、YARN、ZooKeeper、Kafka、MySQL（只读 `SELECT 1`）五项均为 `OK`，退出码 `0`；
- 安全、忽略与范围检查：
  - `git diff --quiet -- scripts/cluster.sh` → 退出码 `0`，确认未修改集群脚本；
  - `git check-ignore -v` 确认 `.env`、`data/raw/*`、`data/replay/*`、`lib/jdbc/*.jar`、`lib/kafka/`、`models/*`、`logs/` 均被忽略；
  - 对 `git ls-files --cached --others --exclude-standard` 列出的 120 个候选文本文件扫描私钥、云访问密钥、GitHub/OpenAI token 与 `password/secret/token/api_key` 赋值模式；唯一命中为既有 `tests/test_train_model.py` 中的合成测试占位口令（仅用于断言不泄漏，非真实凭据），未发现真实秘密泄漏；
  - 拟提交范围不包含 `.env`、原始 CSV、Kafka/JDBC JAR、模型、checkpoint、summary 或运行日志；`reports/s4/` 仅包含 `experiment-report-outline.md`，未创建 `reports/s4/evidence/` 或截图目录；
- 文档与状态：`docs/dev-log/INDEX.md`、`docs/PROJECT_STATE.md`、`reports/s4/experiment-report-outline.md` 和本日志已更新；S4 计划勾选已完成步骤；阶段状态仍为“待验收”；
- Git：未执行 `git commit`；拟提交文件清单、建议提交信息与验证结果将在当前会话向用户报告并等待明确授权；S5 尚未开始。

### 接口变更（Task 2—5）

| 接口名称 | Before | After | 影响模块 | 兼容性处理 | 验证方式 |
|---|---|---|---|---|---|
| `credit_default.config.KafkaConfig` | 无 Kafka 配置类型 | frozen dataclass，固定 bootstrap、raw/prediction/smoke topic、partitions、replication_factor，并在构造时校验 | `config.py`、`replay.py`、producer CLI、topic 初始化脚本 | 作为 `AppConfig` 默认字段追加；缺失配置节使用默认值 | `tests/test_config.py`（97 passed） |
| `credit_default.config.ReplayConfig` | 无回放配置类型 | frozen dataclass，固定 aware `start_time`、事件间隔、迟到概率/延迟、seed、rate，并校验类型与范围 | `config.py`、`replay.py`、`kafka_producer.py` | 独立配置节；缺失时使用默认值且不改变旧配置调用 | `tests/test_config.py`、`tests/test_replay.py` |
| `AppConfig.kafka/replay` 与 `load_config()` | `AppConfig` 仅有 S2/S3 配置；旧 YAML 无 Kafka/replay 节 | 新增 `kafka`、`replay` 字段；`load_config()` 支持缺失节默认值及 4 个 Kafka 环境变量覆盖 | `src/credit_default/config.py`、`jobs/*`、`scripts/*` | 旧调用方可继续构造 `AppConfig`；环境变量仅覆盖 Kafka 连接/topic，不覆盖密码或 partitions | `tests/test_config.py`；`tests/test_model_artifacts.py tests/test_train_model.py`（20 passed） |
| 消息契约与常量：`RAW_MESSAGE_SCHEMA/COLUMNS`、`PREDICTION_MESSAGE_SCHEMA/COLUMNS`、`RAW_MESSAGE_SCHEMA_VERSION`、`PREDICTION_MESSAGE_SCHEMA_VERSION`、`KAFKA_TIMESTAMP_FORMAT`、`RISK_BANDS` | 仅有原始 CSV Schema 与特征列，没有 Kafka 消息协议 | 固定 `s4-v1` 原始 14 字段与预测 9 字段的字段顺序、类型、nullability；时间格式固定为带时区 ISO-8601 毫秒格式；风险带为 `LOW/MEDIUM/HIGH` | `schemas.py`、`replay.py`、producer、集成测试 | 仅新增常量与 Schema，不修改旧 `RAW_CSV_SCHEMA`/`FEATURE_COLUMNS`；预测消息只定义不发布 | `tests/test_schemas.py`（与配置合计 105 passed）、真实 Kafka 字段校验 |
| `credit_default.replay` 公共接口 | 无回放读取/生成模块 | `ReplayRow`、`load_test_rows()`、`application_id_for_row()`、`format_kafka_timestamp()`、`EventTimeGenerator`、`build_raw_event()`、`encode_raw_record()` | `src/credit_default/replay.py`、`kafka_producer.py`、`jobs/replay_producer.py` | 纯新增模块；读取器完全忽略标签列，仅支持本地 CSV；错误信息不包含标签 | `tests/test_replay.py`（24 passed）、真实集成测试 |
| `credit_default.kafka_producer` 公共接口 | 无受控回放核心 | `KafkaProducerLike`/`KafkaFutureLike` 协议、`RateLimiter`、`iter_replay_rows()`、`run_replay_producer()`；返回固定结构摘要 | `src/credit_default/kafka_producer.py`、producer CLI、测试 | 通过可注入 producer/clock/monotonic/sleep 保持测试性；失败写部分摘要后抛错，中断保留 `interrupted=true` | `tests/test_kafka_producer.py`（与 CLI 合计 38 passed） |
| `jobs/replay_producer.py` CLI 与 `scripts/run_replay_producer.sh` | 无 S4 回放 CLI | 9 个选项；本地路径/`file://` 输入；拒绝 prediction topic；退出码 0/1/2/130；固定 producer 参数与 finally 清理 | `jobs/replay_producer.py`、`scripts/run_replay_producer.sh`、`tests/test_replay_producer.py`、集成测试 | 默认读取 `configs/local.yaml`；可通过 `--config`/`--input-path` 覆盖；Shell 接口透传 `"$@"`，不修改密码配置 | `tests/test_replay_producer.py`、`bash tests/test_s4_scripts.sh` |
| `scripts/init_kafka_topics.sh` | 无 topic 初始化入口 | `[configs/local.yaml|configs/yarn.yaml]`，读取配置并幂等创建 3 个 topic；已存在只报 `[EXISTS]` | `scripts/init_kafka_topics.sh`、`tests/test_s4_scripts.sh`、README | 不修改 `scripts/cluster.sh`，不删除/修改已有 topic，不引用密码变量 | Shell 契约、两次真实执行、`kafka-topics --describe` |
| `jobs/kafka_connector_smoke.py`、`scripts/run_kafka_smoke.sh` | 无 connector smoke | 任务 1 固定 YARN smoke job/脚本，connector 坐标与 checkpoint 输出见 Task 1 表 | `.gitignore`、`jobs/`、`scripts/`、tests | 仅允许 `spark.master=yarn`；Ivy 缓存位于被忽略的 `lib/kafka/ivy/` | 三次真实 YARN smoke，`3 → 3 → 5`，`FINISHED / SUCCEEDED` |

### 未解决限制与阶段边界

- S4 不加载模型、不写 MySQL、不向 `credit_predictions` 发布预测消息；S5 尚未开始；
- `event_time` 是模拟时间，不是原始业务时间；`ingest_time` 不进入模型特征；
- 单条在途、逐条 ack 的吞吐与延迟仅代表本实验受控回放口径，不能宣称为 Kafka 峰值吞吐或端到端业务延迟；
- Kafka raw topic 的 end offset 是运行状态，opt-in 集成测试每运行一次会追加 5 条合成 fixture；prediction topic 在 S4 保持 `0` 增量；
- 既有 D-003、D-004 口径未被实现改变，因此不改写历史决策原文；
- 正式实验报告尚未撰写，须在用户验收 S4、固定最终提交并重新验证后完成；
- 当前未获得当前对话的 Git 提交授权，未执行 `git commit`。

### 2026-12-15：用户验收与日志冻结

- 用户在当前对话中明确确认“确认 s4 验收，接下来开发 s5”；
- 依据用户验收与本日志已记录的最终验证结果（完整 pytest `307 passed, 3 skipped`；真实 Kafka 集成测试 `1 passed`；三次 YARN connector smoke 均为 `FINISHED / SUCCEEDED`，checkpoint 恢复 `3 → 3 → 5`），S4 阶段状态由“待验收”更新为“已完成”；
- 本日志自本记录起冻结；后续仅允许追加明确标注的更正，不再修改既有开发事实；
- S4 正式实验报告待固定最终提交并按约定重跑最终流程后撰写；S5 在线推理自本日起启动。

> 2026-12-19 明确更正：本日志已于 2026-12-15 经用户验收完成，头部状态同步为“已完成”；历史正文不改写。
