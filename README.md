# 基于 Spark 的信用卡违约风险预测与实时推理系统

本项目以 Kaggle **Give Me Some Credit** 数据集为基础，完成一个可在 Hadoop + Spark on YARN 上提交运行的批流一体作业：

- Spark SQL：数据清洗、逐列画像、探索性分析和结果写入 MySQL；
- Spark MLlib：特征工程、逻辑回归与 GBT 对比、保存完整 `PipelineModel`；
- Kafka：将无标签申请数据改造为逐条追加的模拟流；
- Structured Streaming：加载已保存模型进行在线推理，并输出逐条结果与窗口统计；
- MySQL：保存 EDA、模型评估、预测和窗口结果；
- Dashboard：以轻量图表展示实时推理结果。

当前处于 **S6 Watermark 与窗口聚合** 阶段，S5 在线推理已于 2026-12-16 经用户验收完成；S6 已完成预测事件时间窗口、Watermark 去重、迟到丢弃、MySQL 幂等写入与 checkpoint 恢复的实现和真实验证，当前待验收。

## 技术栈

- Python 3.11.x、PySpark 3.5.1
- uv 0.13.x（用于创建 Python 3.11 虚拟环境和安装锁定依赖）
- Hadoop/YARN 3.4.3
- Kafka 3.2.1
- MySQL 8.x
- Java 11、Scala 2.12

## Python 虚拟环境

项目依赖安装在仓库根目录的 `.venv` 中，不使用系统 Python 的全局包。当前已验证环境为 Python 3.11.18；`.venv` 被 `.gitignore` 排除，不提交到 Git。

首次创建或修复环境：

```bash
# 使用清华 PyPI 镜像安装项目依赖
bash scripts/bootstrap_python_env.sh

# 激活环境
source .venv/bin/activate

# 只读检查项目 Python 和 Spark 环境
bash scripts/check_env.sh
```

依赖声明位于 `requirements.txt` 和 `requirements-dev.txt`，完整测试环境快照位于 `requirements.lock.txt`。`scripts/bootstrap_python_env.sh` 默认安装锁定文件并通过清华 PyPI 镜像解析包；可通过 `REQUIREMENTS_FILE` 临时指定其他依赖文件。PySpark 安装在 `.venv` 中，但 Spark 集群本身仍由 `/opt/spark` 提供；`.venv` 不会替代 Spark 安装目录。S3 完成后保留了固定模型依赖快照，S4 已补充并锁定 `kafka-python==3.0.13`。

## 数据路径

原始数据从已有的数据项目复制而来，不在本仓库中提交：

```text
源项目：
/home/bieaz/spark-credit-default-prediction/data/raw/give-me-some-credit/
├── cs-training.csv
└── cs-test.csv

本项目：
data/raw/give-me-some-credit/
├── cs-training.csv
└── cs-test.csv
```

HDFS 训练集：

```text
hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv
```

清洗后的本地 Parquet 写入：

```text
data/cleaned/applications/
```

YARN 模式的清洗结果写入：

```text
hdfs://localhost:9000/data/give-me-some-credit/cleaned/applications
```

`cs-test.csv` 的标签列为空，不能直接用于有监督模型评估。后续应从训练集内部划分训练、验证和测试集；Kaggle 测试集主要用于模拟无标签线上申请流。

## 目录结构

```text
configs/    环境与运行配置
src/        公共 Python 模块
jobs/       spark-submit 入口
scripts/    环境检查、集群启停和运行辅助脚本
sql/        MySQL 建表与查询脚本
dashboard/  轻量实时图表
tests/      测试
data/       原始、清洗、回放与 checkpoint 数据（不提交）
models/     模型产物（不提交）
docs/       设计、计划、开发日志和学习问题
```

## 运行前置条件

- 可用的 Hadoop/YARN 集群；本机当前为单节点伪分布式环境；
- 可用的 Spark 3.5.1；
- 可用的 Kafka broker；
- 可用的 MySQL 服务；
- 运行 `bash scripts/check_env.sh` 完成只读环境检查。

真实密码只放入本地 `.env`，不得提交；可参考 `.env.example`。

## 一键启动本地集群

S0 提供统一的本地集群入口，默认从项目根目录 `.env` 读取连接参数：

```bash
# 首次使用时复制样例，并填写本地连接参数
cp .env.example .env
chmod 600 .env

# 启动 HDFS、YARN、ZooKeeper、Kafka 和 MySQL
bash scripts/cluster.sh start

# 只读检查全部组件；MySQL 会执行只读 SELECT 1
bash scripts/cluster.sh status

# 按依赖逆序停止全部组件
bash scripts/cluster.sh stop
```

`start` 和 `stop` 都是幂等的；日志写入 `logs/cluster/`，该目录不提交到 Git。YARN、ZooKeeper 和 Kafka 通过 `setsid` 脱离当前 shell，关闭启动终端后仍会继续运行。MySQL 未运行时，脚本会在交互终端提示输入本机 sudo 密码。Kafka 启动默认最多尝试 3 次，用于处理 ZooKeeper 中旧 broker 临时节点尚未过期的重启场景；对应参数为 `KAFKA_START_ATTEMPTS`、`KAFKA_READY_TIMEOUT` 和 `KAFKA_RETRY_DELAY`。

## S2 清洗与 EDA 运行

S2 的批处理入口会初始化 MySQL 表、校验 JDBC 驱动、打包源码，然后提交 Spark 作业。运行前确认 `.env` 中的 `MYSQL_*` 连接信息可用，且 `scripts/cluster.sh status` 五项均为 OK。

本地模式：

```bash
bash scripts/run_batch_eda.sh configs/local.yaml
```

YARN 模式：

```bash
bash scripts/run_batch_eda.sh configs/yarn.yaml
```

主要输出：

```text
data/cleaned/applications/                 # 本地清洗 Parquet（YARN 模式写入 HDFS）
reports/s2/eda_summary.json                # 5 张 EDA 聚合表
reports/figures/s2/*.png                   # 4 张 EDA 图
MySQL credit_default.eda_*                 # 5 张 EDA 表
```

实验报告提纲见 `reports/s2/experiment-report-outline.md`；开发过程记录见 `docs/dev-log/2026-12-14-S2-cleaning-eda.md`。

JDBC 回读验证：

```bash
RUN_MYSQL_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_s2_mysql.py -q
```

完整测试：

```bash
.venv/bin/python -m pytest -q
bash tests/test_cluster_script.sh
git diff --check
```

清洗规则、固定分桶和 EDA 口径见 `docs/data/credit-default-data.md`；实验报告提纲见 `reports/s2/experiment-report-outline.md`，开发过程记录见 `docs/dev-log/2026-12-14-S2-cleaning-eda.md`。

## S4 模拟流与 Kafka 运行

S4 先验证 Spark Kafka connector 的 YARN 兼容性，再由独立 Python 生产者把无标签 `cs-test.csv` 转换为 `s4-v1` JSON 消息并回放到 Kafka。运行前先确认 `bash scripts/cluster.sh status` 五项均为 OK。

幂等初始化三个 topic（已存在的 topic 只报告 `[EXISTS]`，不删除、不修改、不重建）：

```bash
bash scripts/init_kafka_topics.sh configs/local.yaml
```

默认创建 `credit_applications`（原始申请）、`credit_predictions`（预测，S4 只创建不写入）和 `credit_applications_smoke`（YARN connector smoke）三个 topic，默认 1 partition / 1 replica。

受控回放示例（每行逐条等待 broker ack；摘要写入被忽略的 `data/replay/`）：

```bash
bash scripts/run_replay_producer.sh \
  --config configs/local.yaml \
  --limit 100 \
  --rate 20 \
  --seed 20261215 \
  --summary-path data/replay/s4_run_summary.json
```

`configs/local.yaml` 的 `raw_test` 默认指向本地 `cs-test.csv`；使用 `configs/yarn.yaml` 时，其 `raw_test` 为 HDFS URI，需额外传入本地 `--input-path data/raw/give-me-some-credit/cs-test.csv`。`--limit` 是本次发送总数；`--loop` 会在文件末尾回绕且保持全局 sequence 递增；`--rate 0` 表示不限速。退出码约定为：校验失败 `2`、Kafka 发送/确认失败 `1`、用户中断 `130`、成功 `0`。

YARN connector smoke（固定 `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`，只允许 `spark.master=yarn`）：

```bash
bash scripts/run_kafka_smoke.sh configs/yarn.yaml
```

只查看 topic offset（不打印消息值）：

```bash
/opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --topic credit_applications
```

可选真实 Kafka 集成测试会在 raw topic 追加 5 条**合成 fixture** 消息（不复制真实 `cs-test.csv` 特征值），并核对 prediction topic 不增加：

```bash
RUN_KAFKA_INTEGRATION=1 \
PYSPARK_PYTHON=.venv/bin/python \
PYSPARK_DRIVER_PYTHON=.venv/bin/python \
.venv/bin/python -m pytest tests/integration/test_s4_kafka.py -q
```

S4 消息和指标口径：

- `application_id = cs-test-{row_id}`；循环回放重复同一记录时 ID 不变，`event_time` 随全局 sequence 继续前进；
- `event_time` 是按配置和 seed 生成的模拟/虚拟时间，不是原始业务发生时间，不进入模型特征；
- `ingest_time` 是每条消息在真实 `producer.send()` 前采集的本机系统时间；
- 原始消息字段固定为 4 个元数据字段 + 10 个无标签特征，不包含 `row_id`、`SeriousDlqin2yrs`、`dataset_split`、`class_weight` 或 S3 派生特征；
- 摘要中的吞吐量是“单条在途、逐条 ack”的受控回放吞吐，不是 Kafka 峰值吞吐；`send_to_ack_latency_ms` 是发送到 broker 确认的延迟，不是 Kafka→Spark→MySQL 端到端延迟；
- S4 不加载模型、不写 MySQL、不向 `credit_predictions` 发布预测消息。

实现与验证记录见 `docs/dev-log/2026-12-15-S4-kafka-replay.md` 和 `reports/s4/experiment-report-outline.md`。

## S5 在线推理运行

S5 消费 Kafka 原始 `s4-v1` 事件，加载 S3 保存的完整 `PipelineModel`，按元数据阈值分类并输出固定风险等级，将严格 9 字段预测记录幂等写入 MySQL `stream_predictions`，再发布到 prediction topic。运行前先确认 `bash scripts/cluster.sh status` 五项均为 OK，并确认 S3 模型目录、Kafka topic 和 MySQL 预测表已就绪。

local 单次运行（`--once` 使用 `availableNow` 处理当前可用微批后退出）：

```bash
bash scripts/run_stream.sh configs/local.yaml --once
```

YARN 单次运行：

```bash
bash scripts/run_stream.sh configs/yarn.yaml --once
```

持续运行 local 流任务时省略 `--once`：

```bash
bash scripts/run_stream.sh configs/local.yaml
```

脚本支持透传 `--checkpoint-path PATH` 和 `--starting-offsets earliest|latest`。运行前会校验参数、配置和 checkpoint；参数或配置错误退出 `2`，运行失败退出 `1`，用户中断退出 `130`，成功退出 `0`。

checkpoint 复用规则：

- 同一 checkpoint 再次启动时只处理 checkpoint 之后的新 Kafka offset，不会重复消费旧批次；
- 脚本不会自动删除、清空或重置 checkpoint，也不会修改或重建 Kafka topic；
- 需要从头重放时应显式选择新的 `--checkpoint-path`；循环回放即使重复发布 prediction topic 消息，MySQL 也按 `(application_id, model_version)` 保持幂等，不新增重复行。

MySQL 的 `stream_predictions_stage` 只允许单个 S5 流查询写入；不要对同一个 MySQL 数据库并发运行多个 S5 流查询，以免批次级 staging 覆盖互相干扰。

实现与验证记录见 `docs/dev-log/2026-12-15-S5-online-inference.md` 和 `reports/s5/experiment-report-outline.md`。

## S6 Watermark 与窗口聚合运行

S6 保留 S5 `jobs/streaming_app.py` 不变，新增独立的 `jobs/window_app.py` 与 `scripts/run_window.sh`。窗口任务只消费 `credit_predictions` topic，不加载模型、不读取原始 topic，也不写入 `stream_predictions`；它按预测消息的 `event_time` 声明 Watermark，在 Watermark 状态范围内去重，把已完成的窗口聚合结果幂等写入 MySQL `stream_window_metrics`。运行前先确认 `bash scripts/cluster.sh status` 五项均为 OK、MySQL 10 张表已初始化，并确保 prediction topic 已有 S5 发布的预测消息。

默认窗口参数为 `window_duration="10 seconds"`、`watermark_delay="20 seconds"`、触发间隔 `5 seconds`，默认独立 checkpoint 为 `data/checkpoints/stream_windows`。窗口区间固定为左闭右开 `[window_start, window_end)`。

local 单次运行（`--once` 使用 `availableNow` 处理启动时已有数据后退出）：

```bash
bash scripts/run_window.sh configs/local.yaml --once
```

YARN 单次运行：

```bash
bash scripts/run_window.sh configs/yarn.yaml --once
```

持续运行 local 窗口任务时省略 `--once`：

```bash
bash scripts/run_window.sh configs/local.yaml
```

脚本支持透传 `--checkpoint-path PATH`、`--starting-offsets earliest|latest`、`--window-duration INTERVAL`、`--watermark-delay INTERVAL` 和 `--once`。运行前会校验配置、参数和 checkpoint；参数或配置错误退出 `2`，运行失败退出 `1`，用户中断退出 `130`，成功退出 `0`。

短窗口改参示例（必须同时使用新 checkpoint 与隔离的事件时间范围）：

```bash
bash scripts/run_window.sh configs/local.yaml \
  --checkpoint-path data/checkpoints/stream_windows_5s_10s \
  --window-duration "5 seconds" \
  --watermark-delay "10 seconds" \
  --once
```

Watermark 与迟到记录规则：

- Watermark 和窗口划分只使用 `event_time`，不使用 `ingest_time` 或 `prediction_time`；Spark 会话时区固定为 `Asia/Shanghai`。
- `append` 模式只在 Watermark 推进并超过窗口结束时间后发射该窗口；需要后续更晚的 `event_time` 事件推进 Watermark。`--once` 若没有更晚事件，末尾窗口保持待完成属于预期行为。
- 超过 Watermark 的迟到事件不会进入窗口结果，也不会写入 MySQL；运行日志中的 `window_progress` 会输出 `batch_id`、`numInputRows` 和各 state operator 的 `numRowsTotal`、`numRowsDroppedByWatermark`，不另设 DLQ。

checkpoint 与幂等规则：

- 同一配置复用同一 checkpoint 时只处理 checkpoint 之后的新 Kafka offset，并恢复未完成窗口状态；
- 修改 `window_duration` 或 `watermark_delay` 必须显式使用新的 checkpoint，同时隔离事件时间范围；脚本不会自动删除、清空或重置 checkpoint，也不会修改或重建 Kafka topic；
- 使用新 checkpoint 重放相同窗口时，MySQL 通过 `(window_start, window_end, model_version)` 主键与 `INSERT IGNORE` 保持幂等，不会新增重复窗口行；
- MySQL 的 `stream_window_metrics_stage` 只允许单个 S6 窗口查询写入；不要对同一个 MySQL 数据库并发运行多个 S6 窗口流查询，以免批次级 staging 覆盖互相干扰。

实现与验证记录见 `docs/dev-log/2026-12-16-S6-watermark-windows.md` 和 `reports/s6/experiment-report-outline.md`。

## 文档入口

先阅读：

1. `docs/PROJECT_STATE.md`
2. `docs/dev-log/INDEX.md`
3. `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
4. `docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
5. 当前阶段计划、对应阶段实验报告提纲与 `docs/learning/questions/README.md`
