# S4 模拟流与 Kafka 实验报告提纲

> 状态：待验收  
> 编写日期：2026-12-15  
> 说明：本文件是开发阶段形成的正式实验报告提纲；正式报告应在用户验收 S4、固定最终提交并重新执行最终流程后完成。当前事实以 S4 唯一开发日志、真实命令输出和 Kafka 运行状态为依据；不保存编号证据日志或过程截图。

## 1. 实验目标与范围

- 目标：先验证 Spark Kafka connector 在 YARN 上的可用性，再把无标签 `cs-test.csv` 转换为带稳定消息契约和模拟事件时间的 JSON 事件，通过受控 Python 生产者写入 Kafka，并记录 topic、offset、吞吐量和发送确认延迟。
- 范围内：Kafka connector YARN smoke 与 checkpoint 恢复；`s4-v1` 原始/预测消息契约；`cs-test.csv` 无标签读取；确定性事件时间生成；单条在途、逐条 ack 的回放 CLI；topic 幂等初始化；真实 Kafka 回放与合成 fixture 集成测试。
- 范围外：S5 模型加载、Structured Streaming 业务推理、MySQL 预测写入和 prediction topic 发布；S6 Watermark 与窗口聚合；S7 Dashboard；FastAPI、MLflow、Airflow、Docker 等增强。
- 数据边界：只回放 `cs-test.csv` 的 10 个无标签特征；不读取训练集替代测试集；不把标签、`row_id`、`dataset_split`、`class_weight` 或 S3 派生特征写入 Kafka 消息。

## 2. 实验环境

- 工作区：`/home/bieaz/credit-default-prediction`，分支 `main`；本阶段开发基线 `HEAD=320819a`，当前工作树尚未提交且无 Git remote。
- Python：项目 `.venv` 中 Python `3.11.18`，PySpark `3.5.1`，pytest `8.3.5`，`kafka-python==3.0.13`。
- Spark/Java：Spark `3.5.1`、Scala `2.12.18`、OpenJDK `11.0.31`。
- Hadoop/YARN：`3.4.3`；Kafka：`3.2.1`；MySQL：`8.x`。
- Kafka connector：`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`，Ivy 缓存位于被忽略的 `lib/kafka/ivy/`。
- 配置：`configs/local.yaml` 与 `configs/yarn.yaml` 使用一致的 Kafka/replay 参数；真实回放配置为 `bootstrap_servers=127.0.0.1:9092`、1 partition / 1 replica。

## 3. Kafka connector YARN 验证（引用 D-003）

- 决策依据：`docs/learning/report.md` 的 D-003 规定先在 S4 首项单独验证 connector，再开发业务回放，避免基础设施问题与业务逻辑问题混合。
- 最小 smoke job：`jobs/kafka_connector_smoke.py` 使用 Structured Streaming 读取 smoke topic，投影 `value/topic/partition/offset/kafka_timestamp/kafka_timestamp_type`，以 `trigger(availableNow=True)` 写入 Parquet 并打印 `application_id` 与 `smoke_rows`。
- 提交入口：`scripts/run_kafka_smoke.sh configs/yarn.yaml` 只允许 `spark.master=yarn`，固定使用 `--master yarn --deploy-mode client` 与上述 connector 坐标。
- 实际 YARN 结果：
  - 首次读取 3 条：`application_1797342182028_0001`，`smoke_rows=3`，最终状态 `FINISHED / SUCCEEDED`；
  - 不新增消息再次运行：`application_1797342182028_0002`，`smoke_rows=3`，最终状态 `FINISHED / SUCCEEDED`；
  - 新增 2 条后再次运行：`application_1797342182028_0003`，`smoke_rows=5`，最终状态 `FINISHED / SUCCEEDED`。
- 结论：固定 connector 可在当前 Spark/Scala/YARN 环境加载并从 Kafka 读取；checkpoint 恢复表现为 `3 → 3 → 5`，重启后只消费新增 offset，不重复消费旧消息。
- 可变项：YARN Application ID、启动时间、运行时长和临时目录每次可能变化；不应作为逐字复现指标。

## 4. 模拟事件时间设计（引用 D-004）

- 决策依据：`docs/learning/report.md` 的 D-004 规定原始数据没有业务时间字段时，由回放程序显式生成虚拟事件时间，并与真实系统时间分离。
- 固定公式：`event_time = start_time + sequence * event_interval_ms - injected_late_delay`；`sequence` 从 0 开始，跨文件循环连续递增。
- 默认 replay 配置：`start_time=2026-12-13T10:00:00+08:00`、`event_interval_ms=1000`、`late_event_probability=0.05`、`late_event_delay_seconds=120`、`random_seed=20261213`、`rate_per_second=0.0`。
- 每个 sequence 使用固定 seed 的独立随机判断决定是否注入迟到延迟；同一配置与 seed 下事件时间可复现。
- `application_id = cs-test-{row_id}`；循环回放重复同一记录时 ID 保持不变，符合后续 S5 幂等写入要求。
- `ingest_time` 在每条消息实际调用 `producer.send()` 前由真实带时区系统时钟生成，不得使用 `event_time` 或固定常量替代。
- 时间格式统一为带时区的 ISO-8601 毫秒格式 `yyyy-MM-dd'T'HH:mm:ss.SSSXXX`。
- 限制：`event_time` 是课程演示用的虚拟时间，不是原始申请发生时间，也不进入模型特征；不能据此推断真实业务时序或真实违约因果。

## 5. 消息契约与标签隔离

- 原始消息版本：`RAW_MESSAGE_SCHEMA_VERSION = "s4-v1"`；预测消息版本：`PREDICTION_MESSAGE_SCHEMA_VERSION = "s4-v1"`（S4 只固定契约，不发布预测消息）。
- 原始消息固定 14 个字段，顺序由 `RAW_MESSAGE_COLUMNS` 约束：
  - 元数据：`schema_version`、`application_id`、`event_time`、`ingest_time`；
  - 无标签特征：`RevolvingUtilizationOfUnsecuredLines`、`age`、`NumberOfTime30-59DaysPastDueNotWorse`、`DebtRatio`、`MonthlyIncome`、`NumberOfOpenCreditLinesAndLoans`、`NumberOfTimes90DaysLate`、`NumberRealEstateLoansOrLines`、`NumberOfTime60-89DaysPastDueNotWorse`、`NumberOfDependents`。
- 预测消息契约为 9 个字段：`schema_version`、`application_id`、`event_time`、`ingest_time`、`prediction_time`、`probability_default`、`prediction`、`risk_band`、`model_version`；风险等级常量固定为 `LOW/MEDIUM/HIGH`，具体边界留给 S5 结合模型元数据确定。
- 标签与泄漏隔离：读取器使用固定 12 列表头并完全忽略标签列，不解析、不保存、不输出标签；原始消息严格不含 `row_id`、`SeriousDlqin2yrs`、`dataset_split`、`class_weight` 或任何 S3 派生特征。
- 编码：Kafka key 为 `application_id` 的 UTF-8 bytes；value 为字段顺序固定、紧凑、严格 JSON（`allow_nan=False`）的 UTF-8 bytes。
- 合成占位样例（**以下数值为课程测试用合成占位值，不对应任何真实 `cs-test.csv` 行**）：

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

## 6. 回放参数与真实 Kafka 验证

- 回放生产者：`jobs/replay_producer.py` + `scripts/run_replay_producer.sh`，使用 `kafka-python` 同步逐条等待 ack，固定 `acks=all`、`linger_ms=0`、`retries=3`、`request_timeout_ms=30000`。
- 本次真实回放命令参数：`--config configs/local.yaml --limit 100 --rate 20 --seed 20261215 --summary-path data/replay/s4_run_summary.json`。
- 实际结果：退出码 0；`attempted=100`、`succeeded=100`、`failed=0`、`interrupted=false`；`duration_seconds=4.956341203999727`；`value_bytes_acknowledged=45427`；首尾 ID 为 `cs-test-1` 与 `cs-test-100`。
- 真实主题初始化：`credit_applications` 与 `credit_predictions` 首次由 `scripts/init_kafka_topics.sh` 创建，`credit_applications_smoke` 已存在；再次执行三个 topic 均输出 `[EXISTS]`，未删除、未修改、未重建。
- topic 配置：三个 topic 均为 `PartitionCount=1`、`ReplicationFactor=1`；TopicId 属于可变化运行标识，不承诺逐字复现。
- 回放前 baseline：raw topic 所有分区 end offset 之和为 `0`，prediction topic 为 `0`。
- 100 条真实回放后：raw topic end offset 之和增加 `100`（`0 → 100`），prediction topic 仍为 `0`。
- 真实 Kafka 集成测试：使用 2 行合成 fixture 以 `--loop --limit 5 --rate 0 --seed 20261215` 发送 5 条，验证 raw topic 增量等于成功数 5，而 prediction topic 不增加；测试还核对 key、JSON 字段全集、字段类型、版本、时间格式、带时区及 loop 的 ID/时间序列。
- 集成测试会向 raw topic 追加 5 条合成消息；因此 raw end offset 是运行状态值，不是固定复现指标，prediction topic 在 S4 期间始终不增加。
- 最终复验后的当前运行状态（2026-12-15，查询 `KafkaConsumer.end_offsets()`，未读取消息值）：`credit_applications` 1 partition、`p0=110`、合计 `110`；`credit_predictions` 1 partition、`p0=0`、合计 `0`；`credit_applications_smoke` 1 partition、`p0=5`、合计 `5`。raw 的 `110` 包含历史 100 条真实回放与历史/本次 opt-in 集成测试共 10 条合成 fixture，属于可变运行状态。

## 7. 吞吐量与 send-to-ack 延迟

- 实际摘要指标：`duration_seconds=4.956341203999727`，`throughput_messages_per_second=20.17617348847993`，与 `--rate 20` 的受控节奏一致。
- `send_to_ack_latency_ms` 实际分布：
  - `min=2.5603169997339137`
  - `mean=4.09465643004296`
  - `p50=3.783101999943028`
  - `p95=5.670065999765939`
  - `p99=10.871849000068323`
  - `max=13.226541999756591`
- 口径限制：生产者采用单条在途、逐条确认，吞吐量反映该受控方式而不是 Kafka 峰值吞吐；延迟只覆盖 `producer.send()` 调用前到 `future.get()` 返回的 send-to-ack，不是 Kafka→Spark→MySQL 端到端业务延迟。

## 8. 失败与修复

- Task 1 Shell 契约测试中的 `grep -Fq "$token"` 将 `--packages` 误识别为 grep 选项；修复为使用 `--` 终止选项解析后测试通过。
- Task 4 测试夹具在未配置延迟时返回 `None`，导致单调时钟状态相减失败；修复夹具后 producer 单元测试通过。
- `kafka-python` 真实集成测试首次使用 `api_version_auto_timeout_ms` 参数，触发 `KafkaConfigurationError: Unrecognized configs`；核对 `KafkaConsumer.DEFAULT_CONFIG` 后改用受支持的 `request_timeout_ms=15000`，默认跳过与真实集成测试均通过。
- 上述失败均在唯一 S4 开发日志中保留命令、退出码、原因和修复后的回归结果；正式报告将只引用验收后可用于展示的最终事实。

## 9. 验证与复现结果

- 已覆盖的自动化层次：配置与 Schema 单元测试、回放生成器测试、producer/fake producer 测试、CLI 参数与退出码测试、Shell 契约测试、默认跳过的真实 Kafka 集成测试。
- 集群检查：`bash scripts/cluster.sh status` 五项 `OK`。
- 安全与忽略边界：`.env`、原始 CSV、Kafka/JDBC JAR、`lib/kafka/`、`models/`、`data/replay/`、checkpoint、模型和运行日志均不提交；文档与报告中不写密码、token 或原始特征行。
- 可复现项：输入/成功/失败计数、topic 配置、Schema 字段集合、固定 seed 的事件时间序列、退出码与测试结果。
- 可变项：YARN Application ID、时间戳、运行时长、TopicId、raw topic 的累计 end offset、临时目录和终端日志顺序。
- 最终复验结果（2026-12-15）：
  - 完整 pytest：`PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q` → `307 passed, 3 skipped, 340 warnings in 164.25s`，退出码 `0`；
  - 真实 Kafka 集成测试：`1 passed, 218 warnings in 1.05s`，退出码 `0`；
  - `bash tests/test_s4_scripts.sh` → `[PASS] S4 shell contracts`；`bash tests/test_cluster_script.sh` → `[PASS] cluster.sh 帮助与整体状态检查通过`；
  - `bash -n scripts/*.sh`、`test ! -e reports/s4/evidence`、`git diff --check` 均无输出且退出码 `0`；
  - `bash scripts/cluster.sh status`：HDFS、YARN、ZooKeeper、Kafka、MySQL 五项 `OK`；
  - 安全/忽略扫描：对 120 个候选文本文件扫描未发现真实秘密泄漏，唯一命中为既有 `tests/test_train_model.py` 的合成测试占位口令；`.env`、原始 CSV、JAR、`lib/kafka/`、模型、`data/replay/`、checkpoint 和日志均被忽略；`scripts/cluster.sh` 未修改，`reports/s4/evidence/` 不存在。

## 10. 边界、限制与后续依赖

- S4 不加载模型、不写 MySQL、不向 `credit_predictions` 发布消息；S5 才消费 raw topic 并实现业务推理与输出。
- S4 不实现 Watermark、窗口聚合、Dashboard 或范围外增强。
- `event_time` 为模拟时间，不能作为真实业务事实；`ingest_time` 也不进入模型特征。
- 单条在途回放便于课堂演示、确认计数和复现实验，但不能代表生产级高吞吐流水线。
- 原始测试集标签列为空，不能用于有监督评估；S4 的消息隔离必须保持到 S5。
- 当前阶段停在“待验收”；未经用户在当前对话中的明确授权不得执行 `git commit`，也不得自行把 S4 标记为“已完成”。

## 11. AI 使用声明（初稿）

- AI 工具用于：阅读项目规范与计划、按 TDD 编写/修改代码和测试、执行本地与真实 YARN/Kafka 验证、定位失败并修复、维护开发日志与报告提纲。
- AI 没有替代人工验收：所有阶段完成状态由用户确认；用户应审阅开发日志、命令输出、YARN Application 状态、topic/offset、摘要指标、消息契约与安全边界后再决定验收。
- 人工验证建议：按本提纲第 9 节重新运行测试与脚本，核对 `docs/dev-log/2026-12-15-S4-kafka-replay.md` 中的实际数字，并确认未创建 `reports/s4/evidence/`、截图目录或提交敏感/大产物。

## 12. 验收后正式报告计划

1. 用户明确验收 S4 并确认最终提交；
2. 固定最终 commit，按最终配置重跑可复现步骤，记录完整环境与验证结果；
3. 以本提纲为结构，将“待补充”项替换为最终实际结果；
4. 仅引用已实际验证的事实，明确区分可复现计数和 YARN/时间等可变标识；
5. 完成正式报告后再进行最终归档，不向 Git 添加原始数据、`.env`、JAR、模型、checkpoint、summary 或日志。
