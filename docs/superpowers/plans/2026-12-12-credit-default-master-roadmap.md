# 基于 Spark 的信用卡违约预测项目总路线图

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan stage-by-stage. The project is developed in phases; one session only advances one phase. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 按课程要求完成 Spark SQL 清洗与 EDA、MLlib 模型对比与落盘、Kafka 模拟流、Structured Streaming 在线推理、Watermark 窗口聚合、MySQL 入库和实时图表，并保留后续简历扩展空间。

**Architecture:** 采用模块化批流一体方案 B。批处理、模型训练、流推理和文档学习分层；训练与流式预测共用完整 PipelineModel；Kafka 原始 topic 与预测 topic 分离；MySQL 保存离线分析、预测和窗口结果。

**Tech Stack:** PySpark 3.x、Spark SQL、Spark MLlib、Structured Streaming、Kafka、Hadoop/YARN、MySQL、Python、Flask 或 Dash。

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

## Global Constraints

- 每次会话只推进一个阶段；阶段可以跨多个会话。
- 阶段未通过验收，不进入下一阶段。
- 新会话先读 `docs/PROJECT_STATE.md`、最近开发日志、当前阶段计划和对应学习问题。
- 开发日志每次会话新增一篇，只追加、不覆盖。
- 接口变更必须记录修改前、修改后、影响模块、兼容性处理和验证方式。
- 所有核心流程必须可通过 `spark-submit` 在 Hadoop + Spark on YARN 上运行。
- 训练与在线推理必须复用同一个完整 `PipelineModel`。
- 实时链路必须包含 Watermark 和窗口聚合。
- 不在当前阶段实现未来简历扩展内容。

## Review Focus

- 环境可用但版本不兼容：必须通过版本检查证明 Spark、Kafka connector 和 JDBC 驱动匹配。
- 凭据泄露：配置样例不得包含真实密码，`.env` 和运行产物不得提交。
- 训练与流式特征不一致：必须有同一批次数据的一致性验证。
- Kafka 或 MySQL 网络不可达：失败时应给出明确日志和恢复步骤。
- 窗口等待导致演示失败：窗口和 Watermark 必须可配置，并在 S6 验证短窗口方案。

---

## 1. 阶段总览

- [ ] S0 项目基线与环境
- [ ] S1 数据与 Schema
- [ ] S2 清洗与 EDA
- [ ] S3 建模与对比
- [ ] S4 模拟流与 Kafka
- [ ] S5 在线推理
- [ ] S6 Watermark 与窗口
- [ ] S7 图表与端到端
- [ ] S8 交付材料

---

## 2. 各阶段边界与验收

### S0 项目基线与环境

**目标：** 建立可复现的项目骨架、Git 仓库、配置规范和文档治理机制。

**产物：**

- 项目目录骨架；
- `.gitignore`、`.env.example`、`README.md`、`AGENTS.md`；
- 环境检查脚本或命令清单；
- Spark、Hadoop/YARN、Kafka、MySQL、Python、Java 版本记录；
- 本阶段开发日志和状态更新。

**验收：**

- 环境检查命令已实际执行；
- 所有版本和连通性结果写入日志；
- Git 仓库初始化成功；
- 不包含真实密码和不应提交的数据；
- 用户确认 S0 完成。

**详细计划：** `docs/superpowers/plans/2026-12-12-S0-foundation.md`

### S1 数据与 Schema

**目标：** 获取真实数据，建立显式 Schema，确认数据规模、字段含义和划分策略。

**产物：**

- 原始数据与来源说明；
- `src/credit_default/schemas.py`；
- 数据规模、字段统计和重复记录检查；
- 训练/验证/测试划分方案；
- 测试集回放数据生成规则。

**验收：**

- 数据可稳定读取；
- 字段类型和业务含义明确；
- 划分过程无数据泄漏；
- 数据来源和校验信息记录完整。

### S2 清洗与 EDA

**目标：** 使用 Spark SQL 完成统一清洗口径、逐列画像、至少 3 项 EDA，并写入 MySQL。

**产物：**

- 共享清洗 SQL；
- 清洗后 Parquet；
- EDA 结果表；
- 图表文件；
- 清洗前后对比记录。

**验收：**

- 清洗规则可解释且批流共用；
- 至少 3 张图回答明确业务问题；
- MySQL 表可查询；
- 数据质量变化有证据。

### S3 建模与对比

**目标：** 用 ML Pipeline 完成特征工程，比较 LR 与 GBT，保存完整最佳模型。

**产物：**

- 特征 Pipeline；
- LR/GBT 指标对比；
- `PipelineModel` 和 `metadata.json`；
- 模型指标 MySQL 表；
- 模型重新加载验证。

**验收：**

- 对比实验公平；
- 指标包含 AUC、F1 等；
- 模型可加载并产生一致预测；
- 不使用测试集反复调参。

### S4 模拟流与 Kafka

**目标：** 将测试集改造成逐条实时事件并发送到 Kafka。

**产物：**

- 回放数据；
- Kafka topic；
- 生产者程序和参数；
- Kafka 消息契约。

**验收：**

- Kafka 持续收到标准 JSON；
- 速率、数量和循环参数有效；
- 真实标签不进入模型特征；
- topic 和 offset 可观察。

### S5 在线推理

**目标：** Structured Streaming 加载模型，完成在线推理并写入 MySQL。

**产物：**

- 原始 topic 消费逻辑；
- 模型加载与预测；
- MySQL 逐条预测表；
- 预测结果 topic；
- checkpoint 配置。

**验收：**

- 流任务不重新训练模型；
- MySQL 预测记录持续增加；
- 预测结果包含模型版本和事件时间；
- 重启恢复行为明确。

### S6 Watermark 与窗口

**目标：** 基于预测事件实现事件时间 Watermark 和窗口聚合。

**产物：**

- 窗口聚合查询；
- MySQL 窗口统计表；
- 迟到数据策略；
- 短窗口演示配置。

**验收：**

- 窗口结果在窗口结束后输出；
- 超过 Watermark 的数据被丢弃或记录；
- 重启后状态恢复可验证；
- 配置修改后可重跑。

### S7 图表与端到端

**目标：** 提供实时图表，完成端到端联调和演示准备。

**产物：**

- Flask 或 Dash 图表；
- 端到端运行脚本；
- 重启和改参记录；
- 视频演示流程。

**验收：**

- Kafka → Spark → MySQL → 图表链路连续可见；
- 修改参数后可以重跑；
- 关键截图和录屏证据保存。

### S8 交付材料

**目标：** 完成报告、PPT、视频、代码附录和提交包。

**产物：**

- 按模板排版的报告；
- 10—12 页 PPT；
- 演示视频；
- 完整代码附录；
- AI 使用声明；
- `学号-姓名` 提交包。

**验收：**

- 评分点逐项对应；
- 参考文献不少于 3 篇；
- 代码和运行命令可复现；
- 视频包含本人姓名、录音和改参重跑；
- 最终压缩包格式和命名符合要求。

---

## 3. 阶段执行协议

每个阶段开始前：

1. 读取 `PROJECT_STATE.md`；
2. 读取最近开发日志；
3. 读取当前阶段详细计划；
4. 读取当前阶段学习问题；
5. 从问题文件中选出 1—3 个问题先讨论。

每个阶段结束前：

1. 执行验收命令；
2. 记录实际输出；
3. 更新接口变更；
4. 新建本会话开发日志；
5. 更新 `dev-log/INDEX.md`；
6. 更新 `PROJECT_STATE.md`；
7. 请求用户确认阶段验收。

---

## 4. 完成后的扩展方向

作业完成后再考虑：

- FastAPI 在线推理服务；
- MLflow 模型注册；
- Docker Compose；
- Airflow 调度；
- 模型漂移监控；
- ClickHouse 或数据湖；
- CI 和自动化测试。

当前计划不包含这些内容。
