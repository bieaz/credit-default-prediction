# 关键工程决策记录

> 用途：记录课程设计过程中“为什么这样选”的工程决策，为实验报告、答辩和后续开发提供可追溯依据。
>
> 维护规则：
>
> - 每次出现会影响接口、实验口径、阶段顺序或验收方式的决策时，追加一条记录；
> - 一条决策只使用一个稳定编号，不覆盖历史结论；若结论改变，新增“修订记录”；
> - 决策必须说明背景、备选方案、最终选择、理由、影响、验证证据和报告可用表述；
> - 本文件不是学习题库，只记录项目开发中已经实际发生的决策。

## 项目信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前课程主线：模块化批流一体方案 B
- 当前项目仓库：`/home/bieaz/credit-default-prediction`
- 事件时间：2026-12-13
- 当前阶段：S0 项目基线与环境，等待用户最终验收

---

## D-001：使用 Python 3.11 项目虚拟环境和锁定依赖

### 决策

项目统一使用仓库根目录 `.venv/bin/python`（Python 3.11.18），依赖通过国内镜像安装，并保留 `requirements.lock.txt` 作为可复现环境快照。

### 背景

系统 Python 为 3.13.7，早期验证使用全局包。后续 Spark、pandas、PyArrow 等依赖可能对 Python 版本有约束；全局包也会随其他项目安装而变化，难以证明实验环境可复现。

### 备选方案

1. 继续使用系统 Python 3.13 和全局包；
2. 只创建虚拟环境但不锁定传递依赖；
3. 使用 uv 管理 Python 3.11、项目 `.venv` 和锁定依赖。

### 选择理由

方案 3 能同时解决解释器版本、包隔离和传递依赖复现问题。PySpark 安装在 `.venv` 中，但 Spark 集群本身仍由 `/opt/spark` 提供，两者职责不混淆。

### 影响

- `.env` 中 `PYSPARK_PYTHON` 和 `PYSPARK_DRIVER_PYTHON` 指向项目 `.venv`；
- `.venv` 不提交 Git，可提交 `requirements*.txt` 和 `scripts/bootstrap_python_env.sh`；
- 完整 ML Pipeline 跑通后，需要在 S3 重新生成最终依赖快照。

### 验证证据

- Python：3.11.18；
- PySpark：3.5.1；
- pandas：2.2.3；
- NumPy：1.26.4；
- PyArrow：15.0.2；
- PySpark local 与 YARN smoke test 均输出行数 10。

### 报告可用表述

为避免系统 Python 升级和全局包污染导致实验不可复现，项目采用 Python 3.11 独立虚拟环境，并通过锁定文件固定核心运行时依赖。PySpark Local 与 YARN 烟测均验证通过。

---

## D-002：S0 不创建 Kafka topic、MySQL 业务库和业务表

### 决策

S0 只验证 Kafka broker、MySQL 服务和基础认证可达，不提前创建业务 topic、业务库和业务表。相关资源在对应业务阶段创建。

### 背景

S0 的职责是环境和项目基线，而不是确定业务消息契约和数据表结构。如果此时顺便创建资源，后续 Schema、字段和写入策略变化时会产生无效资源或错误配置。

### 备选方案

1. 在一键启动脚本中顺便创建 topic、数据库和全部表；
2. S0 只启动和检查服务，业务资源按阶段创建；
3. 完全不验证 Kafka 和 MySQL，等到业务阶段再检查。

### 选择理由

方案 2 在“环境可验证”和“阶段边界清晰”之间取得平衡。方案 1 会把尚未确认的接口提前固化；方案 3 又会把基础环境问题推迟到业务开发中，增加排错范围。

### 影响

- `scripts/cluster.sh` 只负责启动和健康检查；
- Kafka topic 在 S4 创建；
- MySQL 业务库和表在 S2/S3/S5 按实际契约创建。

### 验证证据

- `scripts/cluster.sh status` 五项检查通过；
- Kafka broker 可连接且 topic 列表为空；
- MySQL 通过只读查询完成认证，未创建业务库表。

---

## D-003：Kafka connector 在 S4 首项锁定并完成端到端验证

### 决策

Kafka connector 的验证安排在 S4 的第一项，先于业务回放程序和 Structured Streaming 业务代码。计划验证依赖为：

```text
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
```

### 背景

当前 Spark 为 3.5.1、Scala 2.12.18，Kafka broker 为 3.2.1。版本号接近不代表 connector 一定能在当前 YARN、依赖下载和运行环境中成功加载。connector 可能涉及 Maven 依赖解析、Scala 二进制版本、Kafka client 兼容、YARN 分发和 checkpoint 等多个问题。

### 备选方案

1. 在 S0 立即创建测试 topic 并验证 connector；
2. 先写完整 Kafka 生产与 Structured Streaming 业务代码，最后再调试 connector；
3. 在 S4 开始、业务代码之前，用最小链路单独验证 connector。

### 选择理由

选择方案 3，原因如下：

- S0 已明确不创建业务资源，立即验证会越过阶段边界并提前固化消息契约；
- 等业务代码全部写完再验证，一旦失败将难以区分是 connector、topic、JSON Schema、checkpoint、模型加载还是 MySQL 写入导致；
- 最小 smoke test 可以只保留“connector 加载与 Kafka 读写”一个变量，失败时定位明确；
- connector 通过后再开发业务流，可避免后续大规模返工。

### S4 最小验证标准

1. 创建独立测试 topic；
2. 写入少量标准 JSON 消息；
3. 使用 `spark-submit --master yarn` 加载指定 connector；
4. Structured Streaming 读取 Kafka 的 `value` 和元数据；
5. 输出到控制台或临时接收端；
6. 记录完整依赖坐标、提交命令、YARN application ID、topic、offset 和关键日志；
7. 不包含真实业务模型和 MySQL 写入，先证明 connector 本身可用。

### 验证通过条件

- 不出现 connector 找不到、类冲突或 Scala 版本错误；
- Spark 作业能够在 YARN 运行并读取到预期消息；
- checkpoint 目录能够创建并在重启后继续工作；
- connector 坐标和运行命令写入 S4 开发日志及本报告。

### 失败后的处理

- 先确认 Spark/Scala 版本与 connector 坐标；
- 检查 Maven 依赖解析和 executors 端类路径；
- 再核对 Kafka broker 地址、advertised listeners 和 topic 权限；
- 只有确认 connector 不兼容时，才评估更换 connector 版本或 Spark 运行配置，不直接修改业务代码掩盖问题。

### 报告可用表述

Kafka connector 是模拟流与 Structured Streaming 之间的关键运行时边界。为避免将基础设施兼容问题与业务逻辑问题混合，本项目在 S4 开始时先进行最小端到端烟测，通过后再接入在线推理和 MySQL 入库链路。该策略能够缩小故障定位范围，并降低后续返工风险。

---

## D-004：原始数据没有时间字段时，为什么需要人为设计事件时间以及如何实现

### 决策

Give Me Some Credit 原始数据没有业务时间字段。流处理中的 `event_time` 由回放程序显式生成，`ingest_time` 记录数据进入处理链路的真实时间。报告必须明确说明 `event_time` 是模拟时间，不是原始业务事实，也不能作为模型输入特征。

### 背景

本项目需要完成 Kafka 模拟流、Structured Streaming 在线推理、Watermark 和事件时间窗口聚合。窗口聚合和 Watermark 依赖一个表示“事件何时发生”的时间字段，但原始 CSV 只有申请人的静态特征和违约标签，没有申请发生时间。

处理时间表示 Spark 或接收端处理数据的真实时刻，可以用于统计系统处理延迟，但不能代替业务事件时间。如果把处理时间直接当成事件时间，就无法构造和验证乱序数据、迟到事件及 Watermark 边界。

### 备选方案

1. 直接把处理时间当作事件时间；
2. 随机伪造时间，并声称它是原始业务时间；
3. 按回放顺序构造稳定、可控的虚拟事件时间线，同时单独记录真实接收时间。

### 选择理由

选择方案 3，原因如下：

- 虚拟时间线可配置、可复现，适合课堂演示和重复实验；
- `event_time` 与 `ingest_time` 分离，能够区分业务事件发生时间和系统接收时间；
- 可以通过固定随机种子主动注入迟到事件，验证 Watermark 行为；
- 不需要修改原始 CSV，也不会把模拟时间误写成原始数据事实；
- 事件时间只参与流处理时间语义，不作为模型特征，避免改变模型输入。

### 具体实现方案

#### 1. 回放阶段生成字段

S4 回放程序读取 `cs-test.csv`，为每条记录补充以下元数据：

```json
{
  "application_id": "test-000001",
  "event_time": "2026-12-13T10:00:00.000+08:00",
  "ingest_time": "2026-12-13T10:00:01.250+08:00",
  "RevolvingUtilizationOfUnsecuredLines": 0.766,
  "age": 45,
  "NumberOfTime30-59DaysPastDueNotWorse": 2
}
```

字段职责：

| 字段 | 来源 | 用途 |
|---|---|---|
| `application_id` | 原始测试集行号或稳定哈希 | 标识记录、批量流式结果对齐、幂等写入 |
| `event_time` | 回放程序的虚拟时钟 | 事件时间窗口、Watermark、迟到数据处理 |
| `ingest_time` | 回放程序或消费端的真实系统时间 | 端到端延迟统计 |
| 原始申请特征 | `cs-test.csv` | 模型在线推理 |
| 标签 | 不进入在线消息 | 防止标签泄漏 |

#### 2. 生成可控的虚拟时间线

回放程序按照配置生成事件时间：

```text
event_time = replay_start_time
             + sequence × event_interval
             - injected_late_delay
```

其中：

- `replay_start_time` 是回放开始的虚拟时间；
- `sequence` 是记录序号；
- `event_interval` 控制事件之间的虚拟时间间隔；
- `injected_late_delay` 默认是 0，只有按规则注入迟到事件时才设置；
- 固定随机种子后，同一批数据的回放顺序和迟到规则可复现。

建议在 S4 配置中显式保存以下参数：

```yaml
replay:
  start_time: "2026-12-13T10:00:00+08:00"
  event_interval_ms: 1000
  late_event_probability: 0.05
  late_event_delay_seconds: 120
  random_seed: 20261213

streaming:
  window_duration: "1 minute"
  watermark_delay: "2 minutes"
```

参数名可以在 S4 实现时根据配置模块统一调整，但上述时间语义和可配置要求不变。

#### 3. Kafka 消息契约

Kafka 原始 topic 的消息至少包含：

- `application_id`；
- `event_time` 和 `ingest_time`；
- 模型所需的原始申请特征；
- 模型版本或消息 Schema 版本等追踪字段。

在线推理消息不得包含真实标签。`cs-test.csv` 的标签为空，适合作为无标签模拟输入；模型评估仍使用训练集内部划分。

#### 4. Structured Streaming 中的时间处理

Spark 从 Kafka 读取 JSON 后先解析 Schema，再把字符串转换为 timestamp：

```python
parsed_df = (
    raw_kafka_df
    .select(from_json(col("value").cast("string"), event_schema).alias("event"))
    .select("event.*")
    .withColumn("event_time", to_timestamp("event_time"))
    .withColumn("ingest_time", to_timestamp("ingest_time"))
)
```

事件时间窗口和水位线示例：

```python
windowed_df = (
    parsed_df
    .withWatermark("event_time", watermark_delay)
    .groupBy(
        window(col("event_time"), window_duration)
    )
    .count()
)
```

模型推理只选择原始特征列构造特征向量。`event_time`、`ingest_time` 和 `application_id` 是流处理元数据，不进入模型输入。

#### 5. Watermark 与迟到事件验证

S5/S6 需要验证：

- 正常事件能否进入正确的事件时间窗口；
- 超过允许迟到范围的事件是否不会进入已经关闭的窗口；
- 修改 `watermark_delay` 后结果是否产生可解释的变化；
- `ingest_time - event_time` 能否用于统计事件时间和处理时间的差异；
- 同一批输入的批量评分与流式评分是否一致。

### 影响

- Kafka 原始消息必须包含 `event_time` 和 `ingest_time`；
- 回放起始时间、事件间隔、迟到概率、迟到延迟、窗口长度和 Watermark 延迟必须可配置；
- 报告中必须写明事件时间是模拟时间，不得解释为原始申请时间；
- `event_time` 不作为模型输入特征；
- MySQL 预测结果表应保留 `application_id`、`event_time`、`ingest_time` 和模型版本，便于追踪与延迟分析。

### 当前状态与验证证据

当前只完成设计决策，尚未在 S4/S6 实现和运行验证。S4/S6 完成后必须补充：

- 回放程序参数和实际命令；
- Kafka 消息样例；
- Spark Structured Streaming 查询计划或日志；
- 正常事件与迟到事件的数量；
- 窗口聚合结果；
- Watermark 前后结果对比；
- 事件时间与落库时间的延迟统计。

### 报告可用表述

Give Me Some Credit 是静态信用申请数据，原始记录不包含申请发生时间，而本项目的流式环节需要事件时间窗口和 Watermark。为保持实验可复现且不歪曲原始数据事实，项目由回放程序按可配置虚拟时钟生成 `event_time`，并单独记录真实系统接收时间 `ingest_time`。`event_time` 只用于流处理时间语义，不作为模型特征；通过固定随机种子和迟到事件注入规则，可以稳定验证 Watermark 与窗口聚合行为。

---

## D-005：批量评分与流式评分一致性作为主线质量门槛

### 决策

S5 必须对同一批输入分别进行批量评分和流式评分，比较预测概率与预测类别，并定义可接受的数值容差。

### 背景

如果批处理和流处理各自维护特征转换逻辑，容易出现列类型、缺失值处理、特征顺序或模型版本不一致。仅验证“流任务能跑”不能证明线上推理与离线训练一致。

### 备选方案

1. 只验证 MySQL 中有预测记录；
2. 只比较少量人工检查结果；
3. 对同一批记录执行两套推理并自动比较结果。

### 选择理由

方案 3 才能证明训练和在线推理复用同一 `PipelineModel`，并为实验报告提供可量化证据。

### 验证证据

- 输入事件 ID 集合完全一致；
- 预测类别一致率；
- 概率最大绝对误差；
- 不一致记录及原因分析；
- 使用同一模型版本和同一特征列顺序。

---

## D-006：作业完成前不引入平台化技术栈

### 决策

课程主链路完成前，不同时引入 FastAPI、MLflow、Airflow、Docker Compose、ClickHouse 等平台组件。作业完成后的优先顺序为：

1. FastAPI 在线推理接口；
2. MLflow 模型注册和实验记录；
3. Docker Compose；
4. CI 自动测试；
5. 模型漂移监控。

### 背景

课程评分重点是 Spark SQL、MLlib、Kafka、Structured Streaming、MySQL 和可复现演示。平台组件数量增加不等于主链路质量提高，反而会扩大环境配置和故障排查范围。

### 选择理由

先完成“数据清洗 → 模型训练与保存 → 模拟流 → 在线推理 → 幂等入库 → Watermark/窗口 → 图表”的可验证闭环，再围绕该闭环增加服务和工程化能力。这样后续简历增强复用的是已经验证的核心业务代码，而不是在未稳定代码上叠加平台。

### 影响

- 不影响课程主线验收；
- 后续 FastAPI 应复用模型加载与预测模块，不能重新训练模型；
- MLflow 和 CI 应在模型、消息契约和测试稳定后接入。

---

## D-007：开发中留证据，开发完成后写报告

### 决策

每个阶段在开发和验证过程中立即保存命令输出、运行数量、失败与修复、环境和 Git commit；阶段实现稳定后从零重跑最终流程并采集报告截图。正式实验报告在阶段验收后根据统一证据目录和报告提纲撰写。

### 背景

如果等全部开发结束后再回忆实验过程，容易丢失当时的命令、异常数量、失败原因和环境状态；如果开发中途就写正式报告，又会因代码和结果反复变化而返工。

### 备选方案

1. 全部开发完成后凭记忆补报告；
2. 开发过程中直接写正式报告；
3. 开发中保存原始证据，稳定后重跑并采集最终截图，验收后集中写正式报告。

### 选择理由

方案 3 同时保留过程真实性和最终结果的一致性。文本日志便于核对，截图用于证明关键界面和结果确实存在；最终报告只引用最终 commit 下的可复现证据。

### 影响

- 阶段证据统一放在 `reports/<stage>/evidence/`；
- 最终截图必须来自稳定的完整流程，不得伪造或混用开发中途结果；
- 报告必须区分实际结果、计划中的预期值和未执行项；
- 证据和报告不得包含密码、token、`.env` 内容、原始数据或 JDBC JAR；
- 正式报告写作前先阅读 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md`。

### 验证证据

S2 计划 Task 8 将验证证据目录中存在环境、集群健康、清洗、EDA、MySQL/JDBC、YARN、HDFS、测试和差异检查证据，并生成实验报告提纲。

### 报告可用表述

项目采用“开发中留证据，开发完成后写报告”的实验管理方式：开发阶段记录可追溯的原始结果，最终代码稳定后从零重跑完整流程并采集截图，阶段验收后再依据统一证据索引撰写正式报告，从而兼顾过程真实性与结果一致性。

### 修订记录（2026-12-15）

- 原决策中“阶段证据统一放在 `reports/<stage>/evidence/`”“采集最终截图”“依据统一证据索引撰写报告”等内容已被本修订取代；
- 当前规则：开发过程事实统一写入阶段唯一开发日志；`reports/<stage>/` 的人工维护报告文件只保留 `experiment-report-outline.md`；程序生成的 JSON/PNG 等运行产物可保留在配置输出路径，但不保存编号证据日志或截图；
- 2026-12-15 已删除 `reports/s2/evidence/` 与 `reports/s3/evidence/`，后续不得重建；历史 S2 开发日志和既有计划保留原文，以 `AGENTS.md` 与 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md` 最新约束为准；
- 报告可用表述更新为：项目采用“开发中记录事实，开发完成后写报告”的方式，开发过程统一记录在阶段开发日志中，阶段验收并固定最终提交后重跑可复现流程并撰写正式报告，不依赖编号证据日志或截图。

---

## 追加记录模板

```text
## D-XXX：决策标题

### 决策

### 背景

### 备选方案

### 选择理由

### 影响

### 验证证据

### 报告可用表述
```
