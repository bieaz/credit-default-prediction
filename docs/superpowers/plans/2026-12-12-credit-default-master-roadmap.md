# 基于 Spark 的信用卡违约预测项目总路线图

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan stage-by-stage. The project is developed in phases; one session only advances one phase. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 按课程要求完成 Spark SQL 清洗与 EDA、MLlib 模型对比与落盘、Kafka 模拟流、Structured Streaming 在线推理、Watermark 窗口聚合、MySQL 入库和实时图表，并保留后续简历扩展空间。

**Architecture:** 采用模块化批流一体方案 B。批处理、模型训练、流推理和文档学习分层；训练与流式预测共用完整 PipelineModel；Kafka 原始 topic 与预测 topic 分离；MySQL 保存离线分析、预测和窗口结果。

**Tech Stack:** PySpark 3.x、Spark SQL、Spark MLlib、Structured Streaming、Kafka、Hadoop/YARN、MySQL、Python、Flask 或 Dash。

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

> 本路线图只记录阶段顺序、范围和验收口径；实时阶段状态以 `docs/PROJECT_STATE.md` 与 `docs/superpowers/plans/INDEX.md` 为准。

## Global Constraints

- 每次会话只推进一个阶段；阶段可以跨多个会话。
- 阶段未通过验收，不进入下一阶段。
- 新会话先读 `docs/PROJECT_STATE.md`、当前阶段唯一开发日志和当前阶段计划。
- 每个阶段只维护一篇开发日志；阶段内可修订，跨会话不新建同阶段日志。
- 不预生成学习问题；只在实际开发遇到问题时逐条提出，每次一个。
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

## 0. 主线防遗漏清单

以下事项已经合并进课程主线，不再只散落在待做清单中。详细验收口径见各阶段边界。

### S1 必须完成

- [x] 显式 Schema；
- [x] 数据来源、字段含义和校验信息说明；
- [x] 训练/验证/测试划分及防泄漏检查；
- [x] 数据质量检查；
- [x] 配置加载与路径抽象；
- [x] 第一批 pytest 测试（Schema、配置、划分等基础契约）。

### S2—S3 必须完成

- [x] MySQL JDBC 真实建表、写入和读取；
- [ ] 专用数据库账号；课程本地环境可作为 S2 工程增强项，不阻塞主线；
- [x] 数据清洗与不少于 3 项 EDA；
- [x] 类别不平衡处理及实验说明；
- [x] AUC、KS、Recall、F1 等指标对比；
- [x] 模型保存、重新加载验证和模型元数据。

### S4—S6 必须完成

- [x] Kafka connector 端到端验证；
- [x] 模拟事件时间构造；
- [x] 吞吐量和端到端延迟记录；
- [x] checkpoint 恢复与 MySQL 幂等写入；
- [x] Watermark 与窗口聚合；
- [x] 批量评分与流式评分一致性测试。

### 作业完成后再做

按价值顺序优先考虑：

1. FastAPI 在线推理接口；
2. MLflow 模型注册和实验记录；
3. Docker Compose；
4. CI 自动测试；
5. 模型漂移监控。

禁止在同一阶段同时引入 FastAPI、MLflow、Airflow、Docker、ClickHouse 等平台组件。它们会稀释课程主链路并增加交付风险。

### 关键决策记录

对 Kafka connector 时机、事件时间构造、幂等策略等会影响实验设计的决定，记录在对应阶段开发日志、计划和报告提纲中；决策说明包含背景、选择理由、影响和验证结果。

---

## 1. 阶段总览

- [x] S0 项目基线与环境
- [x] S1 数据与 Schema（实现、验证、用户验收并合并到 `main`）
- [x] S2 清洗与 EDA
- [x] S3 建模与对比
- [x] S4 模拟流与 Kafka
- [x] S5 在线推理
- [x] S6 Watermark 与窗口
- [ ] S7 图表与端到端（实现与验证完成，待验收）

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

**目标：** 获取真实数据，建立显式 Schema，确认数据规模、字段含义和划分策略，并建立最小可测试工程接口。

**产物：**

- 原始数据与来源说明、字段字典和校验信息；
- `src/credit_default/schemas.py`；
- 配置加载模块与路径抽象；
- 数据规模、字段统计和重复记录检查；
- 训练/验证/测试划分方案；
- 测试集回放数据生成规则；
- 第一批 pytest 测试，至少覆盖 Schema、配置加载和划分契约。

**验收：**

- 数据可稳定读取；
- 字段类型和业务含义明确；
- 配置可在本地与 YARN 路径间切换，业务代码不硬编码绝对路径；
- 划分过程无数据泄漏；
- 数据来源和校验信息记录完整；
- 第一批 pytest 测试真实执行通过。

### S2 清洗与 EDA

**目标：** 使用 Spark SQL 完成统一清洗口径、逐列画像和至少 3 项 EDA，并通过真实 JDBC 写入 MySQL。

**产物：**

- 共享清洗 SQL；
- 清洗后 Parquet；
- EDA 结果表；
- 图表文件；
- 清洗前后对比记录；
- MySQL 建表脚本和 JDBC 真实读写 smoke test；
- 可选工程增强：仅授予 `credit_default` 读写权限的 `credit_app` 账号。

**验收：**

- 清洗规则可解释且批流共用；
- 至少 3 张图回答明确业务问题；
- JDBC 不是只验证 CLI，而是经 Spark 真实写入并查询成功；
- 专用账号若实施，用户权限范围经过实际授权验证；
- 数据质量变化有证据。

### S3 建模与对比

**目标：** 用 ML Pipeline 完成特征工程、类别不平衡处理和模型对比，保存完整最佳模型。

**产物：**

- 特征 Pipeline；
- 类别不平衡处理策略及对比记录；
- LR/GBT 指标对比；
- `PipelineModel` 和 `metadata.json`；
- 模型指标 MySQL 表；
- 模型重新加载验证。

**验收：**

- 对比实验公平；
- 类别不平衡策略的训练依据和适用边界说明清楚；
- 指标至少包含 AUC、KS、Recall、F1，并保留混淆矩阵；
- 模型可加载并产生一致预测；
- 元数据包含模型版本、特征列、阈值、训练配置和 Spark 版本；
- 不使用测试集反复调参。

### S4 模拟流与 Kafka

**目标：** 将测试集改造成带模拟事件时间的逐条实时事件，并在 Kafka connector 门槛验证通过后发送到 Kafka。

**产物：**

- Kafka connector 最小 smoke test；
- 回放数据；
- Kafka topic；
- 生产者程序和参数；
- Kafka 消息契约；
- 吞吐量和延迟记录。

**验收：**

- Kafka connector 在 S4 业务流代码前完成 YARN 端到端验证；
- Kafka 持续收到标准 JSON；
- 速率、数量和循环参数有效；
- `event_time` 与 `ingest_time` 的含义和生成方式记录完整；
- 真实标签不进入模型特征；
- topic、offset、吞吐量和延迟可观察。

### S5 在线推理

**目标：** Structured Streaming 加载模型，完成在线推理、批流一致性验证并幂等写入 MySQL。

**产物：**

- 原始 topic 消费逻辑；
- 模型加载与预测；
- MySQL 逐条预测表；
- 预测结果 topic；
- checkpoint 配置和恢复测试；
- 同批输入的批量/流式评分一致性测试。

**验收：**

- 流任务不重新训练模型；
- MySQL 预测记录持续增加；
- 预测结果包含模型版本和事件时间；
- 同一批输入的批量与流式预测类别和概率满足定义的容差；
- 重复重放不会产生不可控重复记录；
- 重启恢复行为明确并留有证据。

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

### S7 图表与端到端（待验收）

**目标：** 提供轻量只读 Flask Dashboard 与完全离线 ECharts 页面，展示当前模型预测和窗口统计，并验证真实端到端链路。

**产物：**

- `DashboardConfig`、只读 PyMySQL 查询层、Flask API 与本地 ECharts 页面；
- `scripts/run_dashboard.sh`、`scripts/run_e2e_demo.sh`；
- 真实 Kafka → S5 → prediction topic → S6 → MySQL → Dashboard 集成；
- 重启、改参重跑和演示说明。

**验收：**

- Dashboard 只读 MySQL，按当前 `model_version` 过滤，不启动 Spark/JVM、不写数据库、不依赖 CDN；
- 真实链路、Flask 重启一致、改参重跑新旧窗口共存通过；
- 定向测试、Shell 契约、真实集成和最终完整 pytest 有实际结果；
- 用户验收前阶段保持“待验收”，不提前开始后续阶段。

---

## 3. 阶段执行协议

每个阶段开始前：

1. 读取 `PROJECT_STATE.md`；
2. 读取当前阶段唯一开发日志；新阶段则从模板建立该阶段日志；
3. 读取当前阶段详细计划；
4. 检查真实数据、代码和环境，识别当前实际需要解决的问题；
5. 只有出现真实选择、异常或阻塞时，才一次提出一个问题并等待回答，不预生成问题清单。

每个阶段结束前：

1. 执行验收命令；
2. 记录实际输出；
3. 更新接口变更；
4. 更新当前阶段同一篇开发日志，不新建同阶段日志；
5. 更新 `dev-log/INDEX.md`；
6. 更新 `PROJECT_STATE.md`；
7. 请求用户确认阶段验收。

---

## 4. 完成后的扩展方向

作业完成后再按价值顺序考虑：

1. FastAPI 在线推理服务；
2. MLflow 模型注册和实验记录；
3. Docker Compose；
4. CI 自动测试；
5. 模型漂移监控；
6. 在确有需要时再评估 Airflow、ClickHouse、Schema Registry 等组件。

当前计划不同时引入这些内容。S0—S6 已建立可持续扩展的 pytest 测试套件；后续阶段仍按影响范围执行定向测试，并在最终代码或配置稳定后执行一次完整测试。
