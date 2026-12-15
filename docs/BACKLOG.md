# 项目待做清单

> 本文件只记录已经明确、但尚未进入当前阶段实现的事项。
> 事项必须标注所属阶段、是否属于课程主线，以及验收条件。不得把待做事项直接当作当前阶段代码实现。

## 1. 当前 S0 已完成的环境收尾

| 事项 | 状态 | 证据 |
|---|---|---|
| 使用 Python 3.11 创建项目 `.venv` | 已完成 | `.venv/bin/python --version` → `3.11.18` |
| Python 依赖使用国内镜像安装 | 已完成 | 清华 PyPI 镜像；`requirements.txt`、`requirements-dev.txt` |
| 生成依赖锁定文件 | 已完成 | `requirements.lock.txt` |
| 使用 `.venv` 运行 PySpark local smoke test | 已完成 | 输出 `SPARK_VERSION=3.5.1`、`ROWS=10` |
| 使用 `.venv` 运行 PySpark on YARN smoke test | 已完成 | 输出 `S0_PYTHON_VENV_YARN_VERSION=3.5.1`、`ROWS=10` |
| `scripts/check_env.sh` 检查项目 Python 环境 | 已完成 | 输出 `pyspark=3.5.1`、`pandas=2.2.3`、`numpy=1.26.4`、`pyarrow=15.0.2` |

注意：`.venv` 是本机环境，不提交 Git；可提交的是 `requirements*.txt` 和创建脚本。

## 2. 课程主线后续阶段完成

| ID | 事项 | 所属阶段 | 状态 | 说明 |
|---|---|---|---|---|
| S1-SCHEMA-01 | 定义显式 Schema、字段字典和数据来源说明 | S1 | 已完成 | 记录字段类型、业务含义、原始列名和校验信息。 |
| S1-CONFIG-01 | 建立配置加载模块与本地/YARN 路径抽象 | S1 | 已完成 | 业务代码不得硬编码项目绝对路径。 |
| S1-SPLIT-01 | 完成训练/验证/测试划分与防泄漏检查 | S1 | 已完成 | 使用训练集内部划分进行监督评估。 |
| S1-TEST-01 | 编写第一批 pytest 测试 | S1 | 已完成 | 至少覆盖 Schema、配置加载和划分契约；完整业务测试套件仍在作业后补齐。 |
| S2-DB-01 | 创建 MySQL 专用账号 `credit_app`，只授予 `credit_default` 的读写权限 | S2 工程增强 | 待做 | 已纳入主线计划，但不阻塞课程主线；优先在 JDBC 真实入库前完成。课程期间本地 root 仍可由 `.env` 使用。 |
| S2-DB-02 | 验证 MySQL JDBC 连接、建表、写入和读取 | S2 | 已完成 | 5 张 EDA 表已由 Spark JDBC 写入并通过 JDBC 回读核对计数；CLI 仅作为辅助证据。 |
| S2-DB-03 | 创建 EDA、模型指标和预测结果表 | S2/S3/S5 | 部分完成 | S2 的 5 张 EDA 表已完成；模型指标和预测结果表留给 S3/S5，不提前固化。 |
| S3-MODEL-01 | 完成类别不平衡处理并记录依据 | S3 | 待做 | 明确训练权重或采样策略的适用边界，避免只在测试集上比较。 |
| S3-MODEL-02 | 完成 LR 与 GBT 的公平对比和模型评估 | S3 | 待做 | 使用 AUC、KS、Precision、Recall、F1 和混淆矩阵，不只看 Accuracy。 |
| S3-MODEL-03 | 保存完整 `PipelineModel`、元数据和模型加载验证 | S3 | 待做 | 模型版本、特征列、阈值、训练配置和 Spark 版本必须写入元数据。 |
| S3-ENV-01 | 在完整 ML 流程跑通后重新生成并冻结最终依赖快照 | S3 收尾 | 待做 | 重新生成 `requirements.lock.txt`，记录 Python、PySpark、pandas、NumPy、PyArrow 和测试依赖；后续新增 Dashboard 依赖时再次更新。 |
| S4-KAFKA-01 | 固定并验证 Spark Kafka connector | S4 首个前置门槛 | 待做 | 使用 `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1` 做最小端到端 smoke test；通过后才写业务流代码。 |
| S4-KAFKA-02 | 定义 Kafka 原始/预测消息契约 | S4 | 待做 | 包含 `application_id`、特征字段、`event_time`、`ingest_time` 和标签隔离约定。 |
| S4-DATA-01 | 生成仅用于压测和演示的放大回放 | S4 可选增强 | 待做 | 可扩大事件数量并记录吞吐量/延迟；不得用于模型训练或冒充原始数据。 |
| S4-TIME-01 | 为无时间字段的原始数据设计模拟事件时间 | S4/S6 | 待做 | `event_time` 由回放程序显式生成，`ingest_time` 记录真实接收时刻；不能声称是原始业务时间。 |
| S4-METRIC-01 | 记录 Kafka 生产吞吐量和端到端延迟 | S4/S5 | 待做 | 记录消息数、耗时、事件时间与落库时间的对应关系；放大回放仅用于压测。 |
| S5-CONSISTENCY-01 | 对同一批输入验证批量评分与流式评分一致 | S5 | 待做 | 作为批流一体主线的质量门槛，比较预测标签和概率，并定义允许误差。 |
| S5-IDEMP-01 | 设计 MySQL 幂等写入和 checkpoint 恢复 | S5 | 待做 | 使用唯一事件 ID 和冲突更新/去重策略，避免重放重复插入；验证重启恢复。 |
| S6-WINDOW-01 | 实现事件时间 Watermark 和窗口聚合 | S6 | 待做 | 窗口长度、Watermark 延迟和迟到数据处理必须可配置并验证。 |
| S7-DASH-01 | 实时图表和端到端演示脚本 | S7 | 待做 | 读取 MySQL 的预测和窗口结果，支持视频连续演示。 |
| S8-DOC-01 | 报告、PPT、视频、代码附录和 AI 使用声明 | S8 | 待做 | 按课程模板和评分点逐项验收。 |

## 3. 课程主线之外、作业完成后再做

这些事项面向简历和后续工程化，不应在课程主链路完成前引入：

| 顺序 | 事项 | 优先级 | 说明 |
|---|---|---|---|
| 1 | FastAPI 在线推理服务 | 最高 | 复用已保存模型和共享推理逻辑，提供 `/health` 和 `/predict`，不要重新训练模型。 |
| 2 | MLflow 模型注册与实验记录 | 高 | 记录参数、指标、模型版本和数据集版本。 |
| 3 | Docker Compose 本地复现 | 高 | 统一 Spark、Kafka、MySQL 和 Dashboard 的开发环境；课程仍保留 `spark-submit` 验收方式。 |
| 4 | CI 自动测试 | 高 | 执行依赖安装、Shell 测试、Python 单元测试和文档检查；逐步扩展到完整 pytest 业务测试套件。 |
| 5 | 特征漂移与模型性能监控 | 中高 | 监控预测分布、标签延迟和模型衰减。 |
| 6 | Airflow 调度 | 中 | 编排批处理、训练和发布任务，需在前五项稳定后评估。 |
| 7 | Schema Registry | 中 | 在 Kafka 消息契约稳定后引入。 |
| 8 | 生产级密钥管理 | 中 | 替代本地 `.env` 和 root 账号，使用受限账号和密钥管理服务。 |
| 9 | ClickHouse 或数据湖 | 低 | 只有在确实需要更大分析和吞吐量时再引入。 |

## 4. 明确不现在做的事情

- 不在 S0 创建业务库、业务表或 Kafka topic；
- 不在 S0 运行完整 ML 流程；
- 不在 S0 用 Kafka connector 或 JDBC 证明未来阶段的功能；
- 不把 `credit_app`、放大回放和 Dashboard 作为课程首个里程碑；
- 不为了让简历出现更多技术名词而引入 Airflow、MLflow、ClickHouse 等平台组件；
- 不在同一阶段同时引入 FastAPI、MLflow、Airflow、Docker 和 ClickHouse，避免稀释课程主链路并增加交付风险。

## 5. 后续阶段的入口条件

- S2 进入条件：S1 已验收；S2 已按用户启动指令执行，当前等待验收；
- S4 进入条件：S3 模型已保存且可重新加载；Kafka connector smoke test 通过；
- S5 进入条件：S4 消息契约、事件时间和 Kafka 消费链路稳定；
- S6 进入条件：S5 流式预测和 MySQL 写入可重复运行；
- 简历增强入口：S8 课程材料验收完成后再开始。
