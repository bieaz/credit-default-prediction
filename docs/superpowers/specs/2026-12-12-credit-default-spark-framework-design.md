# 基于 Spark 的信用卡违约风险预测与实时推理系统：总体框架设计

- 文档状态：设计基线（已按 S0—S6 实施结果校对）
- 选题方向：E. 信用卡违约预测
- 当前主线状态：S0—S6 已完成验收；S7 实现与验证完成，待验收；实时状态见 `docs/PROJECT_STATE.md`
- 初版日期：2026-12-12
- 最近校对：2026-12-19
- 已确认方案：模块化批流一体方案（方案 B）
- 后续用途：先完成课程作业，再在现有框架上扩展简历项目能力

---

## 1. 背景与目标

### 1.1 业务背景

本项目面向信用卡申请或存量客户风险评估场景。系统根据客户年龄、收入、负债率、信用卡额度使用率、历史逾期次数等特征，预测客户未来发生严重违约的概率，并为在线业务提供逐条申请实时推理能力。

默认数据集采用 Kaggle **Give Me Some Credit**，约 15 万条真实信贷记录，目标标签为 `SeriousDlqin2yrs`：

- `1`：未来两年内发生严重违约；
- `0`：未发生严重违约。

选择该数据集的原因：

1. 数据规模适中，可在单机 Hadoop + Spark on YARN 环境运行；
2. 包含缺失值、极端值和类别不平衡，适合体现数据清洗与特征工程；
3. 违约预测是典型二分类任务，便于使用 AUC、KS、F1 等指标；
4. 静态数据可以自然改造成逐条追加的模拟实时申请流；
5. 后续可扩展为信用评分、模型监控和在线推理服务。

如果后续改用营销响应数据集，总体架构不变，只需替换标签、特征解释和业务指标。

### 1.2 项目目标

在课程截止日期前完成一个能够通过 `spark-submit` 提交到 Hadoop + Spark on YARN 的完整闭环：

1. 使用 Spark SQL 完成数据清洗、逐列画像、异常检查和探索性分析；
2. 将清洗和 EDA 结果写入 MySQL；
3. 使用 Spark MLlib Pipeline 完成特征工程和违约二分类建模；
4. 至少比较两类模型，输出可解释的评估指标对比；
5. 保存完整模型 Pipeline 到磁盘；
6. 将测试集改造成逐条追加的模拟实时流；
7. 使用 Kafka 完成数据采集，Structured Streaming 完成接收和在线推理；
8. 使用 Watermark 和窗口聚合生成流式统计结果；
9. 将逐条预测结果和窗口聚合结果实时写入 MySQL；
10. 提供轻量实时图表展示；
11. 形成可复现的代码、脚本、图表、文档、PPT 和演示视频素材。

### 1.3 非目标

本项目当前不实现以下内容：

- 不引入微服务拆分；
- 不引入 Airflow、MLflow、Kubernetes；
- 不实现完整用户权限、登录和前端工程化；
- 不建设特征平台或实时特征存储；
- 不实现复杂的自动超参数搜索；
- 不追求生产级高可用和多机房容灾；
- 不以 Notebook 作为最终交付入口。

这些内容属于作业完成后的简历增强阶段。

### 1.4 反目标

以下做法会增加交付风险，应避免：

- 把所有逻辑堆进一个 Notebook 或单个脚本；
- 训练和线上推理分别手写两套特征逻辑；
- 只保存分类器而不同时保存完整 Pipeline；
- 使用课程实验现成数据和现成链路；
- 为了让窗口快速输出而伪造业务时间或绕过 Watermark；
- 为了视觉效果牺牲主链路完整性；
- 在剩余时间内先做复杂前端或平台化组件。

---

## 2. 约束与假设

### 2.1 课程要求约束

- 全部核心代码使用 PySpark 编写；
- 可运行在 Hadoop + Spark on YARN 集群，允许单机集群；
- 必须通过 `spark-submit` 提交；
- 必须包含 Spark SQL、Spark MLlib、Structured Streaming 和 MySQL；
- 必须包含数据采集程序；
- 必须使用非课程实验数据集；
- 必须完成 Watermark 和窗口聚合；
- 必须加载已保存模型执行在线推理；
- 实时预测结果必须写入 MySQL；
- 需要提供完整代码、文档、PPT、数据和演示视频。

### 2.2 当前技术假设

- Spark 3.x；
- Python 3.8+；
- Hadoop/YARN 可用；
- Kafka 可用；
- MySQL 8.x 可用；
- Kafka 和 MySQL 的 JDBC/连接器可在集群环境加载；
- Spark 集群能够访问 Kafka 和 MySQL 网络地址；
- 课程演示环境允许在本地浏览器访问实时图表。

Spark 和 Kafka 的精确版本需在实际开发前通过环境检查确认，并固定到提交脚本和 README 中。

### 2.3 数据与资源假设

- 原始数据为 CSV；
- 主键在原始数据中不存在，需要生成 `application_id`；
- 原始数据没有事件时间，模拟流发送时生成 `event_time`；
- 训练、验证和测试集划分在流回放前完成；
- 模拟流只回放测试集，避免训练数据泄漏；
- 默认将原始数据 70% 用于训练、15% 用于验证、15% 用于测试；
- 类别不平衡通过指标选择、阈值调整或类别权重处理。

---

## 3. 方案选择

### 3.1 候选方案

| 方案 | 描述 | 优点 | 缺点 |
|---|---|---|---|
| A. 单脚本快速版 | 一个 PySpark 脚本完成清洗、训练和流处理 | 起步快 | 难维护、难测试、训练和流式逻辑容易不一致 |
| B. 模块化批流一体版 | 批处理、训练、流推理、窗口统计、存储和展示分层 | 复杂度可控，完整满足作业，便于后续扩展 | 比单脚本多写公共模块 |
| C. 平台化多服务版 | Airflow、MLflow、FastAPI、Docker、监控平台等 | 简历展示更丰富 | 时间成本高，容易偏离课程主链路 |

### 3.2 已选方案

选择 **方案 B：模块化批流一体架构**。

选择理由：

1. 四个技术环节边界清晰，便于按课程评分点逐项验收；
2. 公共逻辑可以复用于批处理与流处理；
3. 目录和接口规范有利于后续增加 API、监控和模型注册；
4. 当前不需要承担平台化多服务的部署复杂度；
5. 出问题时可以按批处理、训练、流推理、窗口统计分别定位。

---

## 4. 总体架构

```text
原始 Give Me Some Credit CSV
            │
            ▼
┌─────────────────────────────┐
│ batch_eda.py                │
│ Spark SQL 清洗、画像、EDA    │
└──────────────┬──────────────┘
               │
       ┌───────┴────────┐
       ▼                ▼
 MySQL EDA 表      清洗后 Parquet
                        │
                        ▼
┌─────────────────────────────┐
│ train_model.py              │
│ ML Pipeline + 模型对比       │
│ LR vs GBT                   │
└──────────────┬──────────────┘
               │
       ┌───────┴────────────┐
       ▼                    ▼
 PipelineModel         MySQL 模型指标表
 models/best_model
                        │
                        ▼
              留出测试集回放数据
                        │
                        ▼
              replay_producer.py
                逐条发送 Kafka
                        │
                        ▼
             Kafka raw topic
          credit_applications
                        │
                        ▼
┌─────────────────────────────────────┐
│ streaming_app.py                    │
│ 解析 JSON → 加载 PipelineModel      │
│ → 在线预测 → 写 MySQL               │
│             ↓                       │
│        Kafka prediction topic       │
│        credit_predictions           │
│             ↓                       │
│ Watermark + 窗口聚合                │
│ → 写 MySQL 窗口统计表               │
└──────────────────┬──────────────────┘
                   ▼
          MySQL 实时结果表
                   │
                   ▼
       Flask API + 本地 ECharts Dashboard
```

### 4.1 逻辑分层

1. **数据源层**
   - 原始 CSV；
   - 测试集回放文件；
   - Kafka 原始申请 topic。

2. **批处理层**
   - Spark SQL 清洗；
   - 数据画像；
   - EDA 聚合；
   - 清洗结果持久化。

3. **模型层**
   - 特征 Pipeline 构建；
   - Logistic Regression 与 GBTClassifier 对比；
   - 最佳模型选择和保存；
   - 模型指标入库。

4. **实时处理层**
   - 模拟生产者；
   - Kafka 接收；
   - Structured Streaming 在线推理；
   - 预测结果 topic；
   - Watermark 与窗口聚合。

5. **存储与服务层**
   - MySQL 离线分析结果；
   - MySQL 实时预测结果；
   - MySQL 窗口统计；
   - 实时图表轮询。

6. **运维与复现层**
   - 环境变量和配置文件；
   - `spark-submit` 脚本；
   - 日志、运行记录和 checkpoint；
   - 自动化生成代码附录。

### 4.2 为什么使用两个 Kafka topic

使用两个 topic：

- `credit_applications`：保存原始模拟申请事件；
- `credit_predictions`：保存模型预测后的标准事件。

原因：

1. 原始流和预测流职责分离，便于回放和排查；
2. 窗口聚合直接消费预测结果，不重复加载模型和推理；
3. 后续可增加其他预测结果消费者；
4. 可以独立设置 checkpoint 和消费组；
5. 便于演示完整的数据流转过程。

当前实现使用两个独立入口：`jobs/streaming_app.py` 负责在线推理，`jobs/window_app.py` 负责窗口聚合；两者分别维护 checkpoint 与启动参数，代码内部保持职责分离。

---

## 5. 项目目录结构

```text
credit-default-prediction/
├── README.md
├── AGENTS.md
├── configs/                 # local.yaml、yarn.yaml 与配置说明
├── src/credit_default/      # 公共业务与基础设施模块
├── jobs/                    # spark-submit 任务入口
├── scripts/                 # 环境、初始化、打包和运行脚本
├── sql/schema.sql           # MySQL 建表脚本
├── tests/                   # 单元测试、Shell 契约和真实集成测试
├── dashboard/               # S7 只读实时图表
├── data/                    # 原始、清洗、回放和 checkpoint 数据（不提交）
├── models/                  # 模型产物（不提交）
├── reports/                 # 运行摘要、EDA 图和阶段报告提纲
└── docs/                    # 设计、计划、开发日志和数据说明
```

目录职责：

- `jobs/`：任务入口，只负责参数解析、SparkSession 创建和流程编排；
- `src/credit_default/`：可复用业务和基础设施代码；
- `scripts/`：运行、打包、MySQL 初始化和集群检查脚本；
- `tests/`：数据校验、特征一致性、流式契约和关键转换测试；
- `reports/`：运行摘要、EDA 图表和阶段报告提纲；
- `docs/`：设计、计划、开发日志和数据说明。

当前稳定主线为 S0—S6；仓库中的实际文件以 `git ls-files` 为准，通用设计不维护逐文件清单。

---

## 6. 核心模块设计

### 6.1 配置模块

**文件：** `src/credit_default/config.py`

职责：

- 读取环境变量或配置文件；
- 集中管理 Spark、Kafka、MySQL、数据路径、模型路径和 checkpoint 路径；
- 对缺省参数进行校验；
- 避免在业务代码中硬编码地址和密码。

当前配置覆盖 `app_env`、`spark.master`、`paths`、`split`、`mysql`、`model`、`kafka`、`replay`、`streaming` 和 `window` 等配置节，具体字段与环境变量见 `configs/README.md`。MySQL 密码只从 `.env` 或进程环境中的 `MYSQL_PASSWORD` 读取。

### 6.2 Schema 模块

**文件：** `src/credit_default/schemas.py`

职责：

- 定义原始 CSV Schema；
- 定义 Kafka JSON 输入 Schema；
- 定义预测输出 Schema；
- 定义窗口聚合输出 Schema；
- 统一字段类型，避免自动推断带来的类型漂移。

原始字段至少包括：

```text
SeriousDlqin2yrs
RevolvingUtilizationOfUnsecuredLines
age
NumberOfTime30-59DaysPastDueNotWorse
DebtRatio
MonthlyIncome
NumberOfOpenCreditLinesAndLoans
NumberOfTimes90DaysLate
NumberRealEstateLoansOrLines
NumberOfTime60-89DaysPastDueNotWorse
NumberOfDependents
```

流事件字段至少包括：

```text
schema_version
application_id
event_time
ingest_time
10 个无标签原始特征字段
```

原始回放消息不包含 `SeriousDlqin2yrs`、`row_id`、`dataset_split`、`class_weight` 或 S3 派生特征；标签只保留在离线训练数据中。

### 6.3 清洗模块

**文件：** `src/credit_default/cleaning.py`

职责：

- 提供统一的清洗规则；
- 将清洗规则封装为 Spark SQL 表达式或 `SQLTransformer` 可使用的 SQL；
- 为批处理 EDA 和流式特征处理提供一致口径。

初步清洗口径：

1. 显式类型转换；
2. 删除完全重复记录；
3. 检查标签是否仅为 0/1；
4. 年龄小于 18 或大于 100 的记录标记为异常；
5. `MonthlyIncome <= 0` 视为无效；
6. 逾期次数中的 `96/98` 特殊编码替换为缺失值；
7. 信用卡利用率负值视为缺失，极端值做截断或保留并记录；
8. 负债率和收入相关字段做极端值检查；
9. 缺失值由训练得到的 `Imputer` 模型处理，不在流式中写死训练集统计量。

具体阈值将在数据画像后确定，并写入报告。

### 6.4 特征模块

**文件：** `src/credit_default/features.py`

职责：

- 定义输入特征列表；
- 构建特征派生 SQL；
- 构建 Imputer、VectorAssembler、Scaler 等阶段；
- 确保批处理和 Structured Streaming 使用同一套 Pipeline 定义。

建议派生特征：

```text
total_past_due = 三类逾期次数之和
income_per_person = MonthlyIncome / (NumberOfDependents + 1)
has_income
has_dependents
revolving_utilization_capped
debt_ratio_capped
monthly_income_log
```

基础特征 Pipeline：

```text
SQLTransformer：清洗和派生特征
→ Imputer：缺失值填充
→ VectorAssembler：组合特征向量
→ StandardScaler：数值缩放
→ 分类器
```

### 6.5 模型构建与评估模块

**文件：** `src/credit_default/model_builder.py`  
**文件：** `src/credit_default/evaluation.py`

模型对比：

1. Logistic Regression：可解释性强，作为基准模型；
2. GBTClassifier：非线性能力强，作为提升模型。

两者共用同一特征处理阶段，以保证比较公平。

评估指标：

```text
AUC
KS
Accuracy
Precision
Recall
F1
混淆矩阵
```

模型选择原则：

- 以验证集 AUC 为主；
- 在业务可接受召回率下比较 F1 和精确率；
- 最终只在测试集上报告一次最终结果；
- 不根据测试集反复调参。

需保存的模型产物：

```text
models/best_pipeline_model/
├── pipeline_model/        # Spark PipelineModel
└── metadata.json          # 模型与评估元数据
```

`metadata.json` 至少包含：

```text
model_type
feature_columns
label_column
decision_threshold
spark_version
trained_at
train_count
validation_count
test_count
positive_rate
validation_metrics
test_metrics
```

### 6.6 在线预测模块

**文件：** `src/credit_default/prediction.py`

职责：

- 从磁盘加载 `PipelineModel`；
- 对输入 DataFrame 执行 `model.transform()`；
- 将概率向量转换为 `probability_default`；
- 根据阈值生成 `prediction`；
- 生成 `risk_band`；
- 保留 `application_id` 和 `event_time` 供下游使用。

对外接口应尽量保持纯函数形式：

```text
predict_dataframe(spark, model_path, input_df) -> prediction_df
```

这样后续 FastAPI、批处理评分或离线补算都可以复用同一个预测入口。

### 6.7 MySQL 访问模块

**文件：** `src/credit_default/mysql_io.py`

职责：

- 提供 DataFrame 写入 MySQL 的封装；
- 提供批处理覆盖写入和流式追加写入；
- 提供窗口结果写入；
- 统一 JDBC URL、连接属性和日志；
- 避免各任务重复拼接 JDBC 参数。

建议表：

```text
eda_column_profile
eda_default_rate_by_utilization
eda_default_rate_by_age
eda_default_rate_by_delinquency
eda_missing_income_analysis
model_comparison
stream_predictions
stream_window_metrics
pipeline_run_log
```

### 6.8 流式处理模块

**文件：** `src/credit_default/streaming_io.py`  
**入口：** `jobs/streaming_app.py`

职责：

- 从 Kafka 读取原始事件；
- 使用显式 Schema 解析 JSON；
- 加载 PipelineModel；
- 执行在线推理；
- 写入 MySQL 逐条预测表；
- 将预测结果写入预测 topic；
- 从预测 topic 读取并执行 Watermark + 窗口聚合；
- 将窗口结果写入 MySQL。

流处理要求：

1. 使用事件时间而非处理时间；
2. 使用 `withWatermark()`；
3. 使用窗口聚合；
4. 设置唯一 checkpoint 目录；
5. 输出模式与 MySQL 写入策略保持一致；
6. 延迟超过 Watermark 的数据应被丢弃并记录；
7. 不允许在流式代码中重新训练模型。

演示参数可从以下默认值开始：

```text
窗口长度：10 seconds
Watermark：20 seconds
```

生产示例可在文档中说明 5 分钟窗口和 10 分钟 Watermark。所有时间参数必须可配置。

### 6.9 模拟生产者模块

**入口：** `jobs/replay_producer.py`

职责：

- 读取留出测试集回放数据；
- 为每条记录生成 `application_id` 和 `event_time`；
- 将 JSON 消息发送至 Kafka 原始 topic；
- 支持发送速率、条数、循环和随机种子参数。

命令行参数建议：

```text
--bootstrap-servers
--topic
--input-path
--rate
--limit
--loop
--seed
```

生产者与 Spark 流任务解耦，便于改参重跑和视频演示。

### 6.10 实时图表模块

**目录：** `dashboard/`

第一优先级是保证数据库结果正确，第二优先级实现只读图表展示。

当前实现：

- Flask 服务端 JSON API + 本地 ECharts 页面，页面每 2 秒轮询 `/api/dashboard`；
- Dashboard 只读查询 `stream_predictions` 与 `stream_window_metrics`，按当前 `model_version` 过滤，不启动 Spark/JVM、不写数据库；
- 不依赖 CDN 或前端构建流程。

建议展示：

- 最近预测数量；
- 风险等级分布；
- 平均违约概率随时间变化；
- 最新窗口统计；
- 最近若干条预测记录。

其中 Flask + ECharts 依赖较轻，适合课程演示。

---

## 7. 数据契约与接口

### 7.1 Kafka 原始事件

```json
{
  "schema_version": "s4-v1",
  "application_id": "cs-test-1",
  "event_time": "2026-12-13T10:00:00.000+08:00",
  "ingest_time": "2026-12-13T10:00:01.123+08:00",
  "RevolvingUtilizationOfUnsecuredLines": 0.35,
  "age": 42,
  "NumberOfTime30-59DaysPastDueNotWorse": 0,
  "DebtRatio": 0.28,
  "MonthlyIncome": 8500.0,
  "NumberOfOpenCreditLinesAndLoans": 5,
  "NumberOfTimes90DaysLate": 0,
  "NumberRealEstateLoansOrLines": 1,
  "NumberOfTime60-89DaysPastDueNotWorse": 0,
  "NumberOfDependents": 2
}
```

字段约定：

- `schema_version` 固定为 `s4-v1`；
- `application_id` 固定为 `cs-test-{row_id}`，循环回放时可重复；
- `event_time` 是回放虚拟时钟生成的模拟事件时间，不是原始业务时间；
- `ingest_time` 是发送前采集的真实系统时间；
- 原始消息只包含 4 个元数据字段和 10 个无标签特征，不包含标签、行号、划分/权重列或 S3 派生特征；
- 特征缺失时使用 JSON null，不使用空字符串代替数值。

### 7.2 Kafka 预测事件

```json
{
  "schema_version": "s4-v1",
  "application_id": "cs-test-1",
  "event_time": "2026-12-13T10:00:00.000+08:00",
  "ingest_time": "2026-12-13T10:00:01.123+08:00",
  "prediction_time": "2026-12-13T10:00:06.456+08:00",
  "probability_default": 0.213,
  "prediction": 0,
  "risk_band": "LOW",
  "model_version": "s3-v1"
}
```

风险等级固定为 `LOW/MEDIUM/HIGH`，并使用模型元数据中的 `decision_threshold`：

```text
LOW   : probability_default < 0.20
MEDIUM: 0.20 <= probability_default < decision_threshold
HIGH  : probability_default >= decision_threshold
```

预测 topic 消息严格包含 9 个字段，key 为 `application_id`；不携带标签、原始特征或内部辅助列。

### 7.3 模块接口

`batch_eda.py` 输入：

```text
原始 CSV 路径、MySQL 配置
```

输出：

```text
清洗后 Parquet、MySQL EDA 表、图表文件
```

`train_model.py` 输入：

```text
清洗后 Parquet、模型输出路径、MySQL 配置
```

输出：

```text
PipelineModel、metadata.json、MySQL 模型指标表
```

`streaming_app.py` 输入：

```text
Kafka 配置、模型路径、MySQL 配置、checkpoint 路径
```

输出：

```text
MySQL 逐条预测表、Kafka 预测 topic、MySQL 窗口统计表
```

`replay_producer.py` 输入：

```text
测试集回放文件、Kafka 配置、速率参数
```

输出：

```text
Kafka 原始 topic
```

### 7.4 建议的 Python 函数接口

为避免后续实现时入口脚本和业务逻辑耦合，核心模块建议提供以下函数边界。函数名称可在实现阶段微调，但职责应保持稳定。

```text
# config.py
load_config(env_file: str | None) -> AppConfig

# cleaning.py
build_cleaning_sql(config: AppConfig) -> str

# features.py
build_feature_stages(config: AppConfig) -> list[PipelineStage]

# model_builder.py
build_pipeline(feature_stages, classifier) -> Pipeline
train_and_compare(train_df, validation_df, config) -> ModelResult

# evaluation.py
evaluate_binary_model(prediction_df, label_col: str) -> dict

# mysql_io.py
write_dataframe(
    df,
    table_name: str,
    mode: str,
    jdbc_config: MySQLConfig
) -> None

# prediction.py
load_pipeline_model(model_path: str) -> PipelineModel
predict_dataframe(
    model: PipelineModel,
    input_df,
    decision_threshold: float
) -> DataFrame

# streaming_io.py
start_inference_query(
    spark,
    model,
    kafka_config,
    mysql_config,
    checkpoint_path: str
) -> StreamingQuery
start_window_query(
    spark,
    kafka_config,
    mysql_config,
    checkpoint_path: str,
    window_duration: str,
    watermark_delay: str
) -> StreamingQuery

# replay_producer.py
build_event(row: dict, sequence: int) -> dict
send_events(producer, topic: str, events, rate: float) -> None
```

接口约定：

1. 入口脚本负责读取命令行参数并组装配置；
2. 核心函数不直接调用 `sys.exit()`；
3. 核心函数尽量接收普通配置对象和 DataFrame，便于测试；
4. 模型加载与预测逻辑必须可被批处理、流处理和未来 API 共同复用；
5. MySQL 写入逻辑必须集中封装，避免各任务重复实现 JDBC 参数。

---

## 8. 训练与流式特征一致性

这是本项目最重要的工程设计之一。

要求：

1. 清洗和派生特征逻辑集中定义；
2. 训练时保存完整 `PipelineModel`；
3. 流式任务只加载模型并调用 `transform()`；
4. 不在流式代码中重新计算训练集统计量；
5. 不把训练集均值、中位数或分位数硬编码到流式任务中；
6. 使用相同字段名和数据类型；
7. 用测试数据验证批处理与单条流式推理结果一致；
8. 对模型输入特征顺序和字段集合生成元数据。

验收方法：

- 从测试集抽取若干条记录；
- 分别执行批处理预测和推送 Kafka 流式预测；
- 比较 `probability_default` 和 `prediction`；
- 允许极小浮点误差，但分类结果应一致。

---

## 9. MySQL 设计原则

### 9.1 数据库

建议数据库名：

```text
credit_default
```

### 9.2 表职责

| 表 | 用途 | 写入方式 |
|---|---|---|
| `eda_column_profile` | 字段画像 | 批处理覆盖 |
| `eda_default_rate_by_utilization` | 利用率分组违约率 | 批处理覆盖 |
| `eda_default_rate_by_age` | 年龄段违约率 | 批处理覆盖 |
| `eda_default_rate_by_delinquency` | 逾期次数违约率 | 批处理覆盖 |
| `eda_missing_income_analysis` | 收入缺失分析 | 批处理覆盖 |
| `model_comparison` | 模型评估指标 | 批处理覆盖/追加 |
| `stream_predictions` | 逐条实时预测 | 流式追加 |
| `stream_window_metrics` | 窗口聚合结果 | 流式追加 |
| `pipeline_run_log` | 任务执行记录 | 追加 |

### 9.3 写入原则

- 批处理 EDA 表使用覆盖写入；
- 流式逐条预测使用追加写入；
- 窗口结果使用 `append` 输出，只写已完成窗口；
- 所有表建立合适主键或唯一键；
- 对重复提交、重启和重复窗口写入进行幂等性风险评估；
- 作业文档中说明当前实现的幂等策略和限制。

---

## 10. 运行入口与脚本

### 10.1 初始化

```text
scripts/init_mysql.sh
scripts/bootstrap_jdbc.sh
scripts/init_kafka_topics.sh
```

职责：创建 MySQL 业务表、准备 JDBC 驱动，并幂等创建 Kafka topic；不删除或重建既有资源。

### 10.2 批处理

```text
scripts/run_s1_profile.sh
scripts/run_batch_eda.sh
```

职责：生成 S1 数据画像；执行 S2 清洗、EDA、Parquet 与 MySQL 写入，并支持 local 与 YARN 配置。

### 10.3 模型训练

```text
scripts/run_train.sh
```

职责：使用 `spark-submit` 提交 `jobs/train_model.py`，加载清洗后数据，完成 LR/GBT 比较、模型保存与元数据验证，并写入模型评估结果。

### 10.4 实时流

```text
scripts/run_stream.sh
```

职责：使用 `spark-submit` 提交 `jobs/streaming_app.py`，消费 raw topic、加载完整 `PipelineModel`、幂等写入 MySQL 并发布 prediction topic。

### 10.5 窗口聚合

```text
scripts/run_window.sh
```

职责：使用 `spark-submit` 提交 `jobs/window_app.py`，消费 prediction topic，按 `event_time` 声明 Watermark、去重并写入已完成窗口结果。

### 10.6 模拟生产者

```text
scripts/run_replay_producer.sh
scripts/run_kafka_smoke.sh
```

职责：运行独立 Kafka producer 回放无标签 `cs-test.csv`；通过最小 YARN smoke job 验证 Kafka connector 与 checkpoint 恢复。

### 10.7 图表

```text
scripts/run_dashboard.sh
scripts/run_e2e_demo.sh
```

职责：启动只读 Flask Dashboard；在明确边界内编排本地 S5/S6 与受控回放，验证 Kafka → S5 → S6 → MySQL → Dashboard 链路；不自动清理既有 topic、checkpoint 或 MySQL 数据。

### 10.8 打包

```text
scripts/package_src.sh
```

职责：将 `src/credit_default` 打包为 zip，在 `spark-submit` 中使用 `--py-files`，兼容 YARN 执行环境。

---

## 11. 测试与验收

### 11.1 数据测试

- Schema 字段数量和类型正确；
- 标签仅包含 0/1；
- 重复记录处理结果可解释；
- 缺失率和异常值统计可复现；
- 清洗前后记录数变化有日志。

### 11.2 模型测试

- 两个模型均可完成训练；
- 评估指标表包含 AUC、F1 等指标；
- 最佳模型可以重新加载；
- 重新加载后的预测结果与训练后立即预测一致；
- 模型元数据完整。

### 11.3 流式测试

- Kafka 消息可以成功解析；
- 缺失字段不会导致整个任务崩溃；
- 流任务可以加载模型并产生预测；
- MySQL 逐条预测表持续增加；
- 预测 topic 持续产生消息；
- Watermark 和窗口聚合可观察；
- 窗口结果仅在窗口结束后写入；
- checkpoint 重启后不从头重复消费。

### 11.4 演示验收

演示视频需要连续展示：

1. 启动 Kafka 和流任务；
2. 启动生产者；
3. Kafka 原始消息出现；
4. MySQL 预测表新增记录；
5. 窗口统计表新增记录；
6. 实时图表刷新；
7. 修改生产者速率或窗口参数后重新运行；
8. 说明模型来源和关键指标。

---

## 12. 作业评分点映射

| 评分点 | 本项目对应内容 |
|---|---|
| 技术综述 | Spark SQL、MLlib、Structured Streaming、Kafka、MySQL、Watermark |
| 数据清洗与探索 | 显式 Schema、逐列画像、缺失/重复/越界检查、至少 3 组 EDA 图表 |
| 模型构建与对比 | LR vs GBT、统一特征 Pipeline、AUC/F1 等指标对比、模型落盘 |
| 实时链路 | Kafka 模拟流、Structured Streaming、Watermark、窗口聚合、在线推理、MySQL |
| 总结 | 实现过程、问题、解决方案、结果和展望 |
| 代码 | 模块化源码、运行脚本、配置、README、附录 |
| 演示视频 | 连续录屏、改参重跑、实时图表 |
| 排版与参考文献 | 文档模板、至少 3 篇文献、AI 使用声明 |
| PPT 与数据集 | 10—12 页 PPT、原始数据和回放数据 |

---

## 13. 实施顺序

为保证在 2026-12-16 前完成，按以下顺序推进：

1. 数据下载、Schema、清洗口径和 MySQL 建表；
2. Spark SQL 数据画像、EDA 和图表；
3. LR/GBT Pipeline 对比、最佳模型保存；
4. 测试集回放数据和 Kafka 生产者；
5. Structured Streaming 在线推理并写 MySQL；
6. Watermark + 窗口聚合并写 MySQL；
7. 实时图表；
8. 报告、PPT、视频和完整代码附录。

第 1—6 项是主链路，第 7 项是加分项。不得为了图表或平台化组件推迟主链路。

---

## 14. 未来发展与简历扩展方向

当前框架预留以下扩展点，但不在本次作业中实现：

1. **在线推理 API**
   - 使用 FastAPI 加载同一模型；
   - 提供 `/predict` 和 `/health` 接口；
   - 复用 `prediction.py` 的预测逻辑。

2. **模型注册与实验管理**
   - 将模型路径和元数据接入 MLflow；
   - 记录参数、指标、模型版本和数据集版本。

3. **容器化部署**
   - 使用 Docker Compose 编排 Kafka、MySQL、Spark 和 Dashboard；
   - 保留单机 YARN 提交脚本作为课程验收方式。

4. **任务调度**
   - 使用 Airflow 编排批处理、训练和模型发布任务。

5. **模型与数据监控**
   - 监控预测分布、特征漂移、标签延迟到达和模型性能下降；
   - 使用 Prometheus/Grafana 展示运行指标。

6. **存储演进**
   - 将 MySQL 分析结果迁移至 ClickHouse 或数据湖；
   - 保持 `mysql_io.py` 的存储接口可替换。

7. **实时特征与事件契约**
   - 引入 Schema Registry；
   - 对 Kafka 消息进行版本管理；
   - 支持真实业务事件源接入。

8. **自动化质量保障**
   - 增加 PySpark 单元测试和集成测试；
   - 使用 CI 执行 Schema、特征一致性和模型加载测试。

---

## 15. 风险与应对

| 风险 | 影响 | 应对 |
|---|---|---|
| Spark/Kafka 版本不匹配 | 流任务无法启动 | 先执行环境检查，固定 connector 版本 |
| MySQL JDBC 驱动缺失 | 无法入库 | 通过 `--jars` 或 `--packages` 显式携带 |
| 训练与流式特征不一致 | 预测结果不可信 | 共用 PipelineModel，增加一致性测试 |
| 窗口等待时间过长 | 演示看不到结果 | 使用可配置的短窗口和短 Watermark |
| 类别不平衡 | Accuracy 虚高 | 使用 AUC、F1、Recall 和混淆矩阵 |
| 特殊编码未处理 | 模型被异常值干扰 | 将 96/98 转换为缺失并记录口径 |
| Kafka 不可用 | 实时链路无法完成 | 若环境确实无 Kafka，再评估 socket/file 降级方案 |
| 时间不足 | 文档和视频仓促 | 优先完成主链路，图表和扩展功能延后 |

---

## 16. 已确认环境基线

原设计阶段的 Kafka、Spark、MySQL、原始数据、YARN 网络和本地演示环境问题已在 S0—S3 通过实际检查确认。当前环境版本、配置入口和验证基线以 `docs/PROJECT_STATE.md`、`configs/README.md` 和对应阶段开发日志为准；本设计文档不重复维护易变的版本清单。

---

## 17. 完成定义

当以下条件全部满足时，作业主链路视为完成：

- `batch_eda.py` 可在 YARN 运行并完成 MySQL 写入；
- `train_model.py` 可完成 LR/GBT 对比并保存完整 PipelineModel；
- 测试集可被逐条发送至 Kafka；
- `streaming_app.py` 可加载模型并输出逐条预测；
- Watermark 和窗口聚合可运行并写入 MySQL；
- S0—S6 主链路（清洗、建模、回放、推理、窗口）可复现并通过阶段验收；
- 实时图表可读取 MySQL 并展示；
- README 和运行脚本可复现全流程；
- 报告、PPT、视频和代码附录具备提交条件。

---

## 18. 分阶段开发与文档治理

### 18.1 文档治理原则

- 协作规则以根目录 `AGENTS.md` 为准，文档导航以 `docs/README.md` 为准；
- `docs/PROJECT_STATE.md` 是当前阶段、状态、验证基线、风险和下一步的唯一来源；
- 阶段状态统一使用 `未开始 / 进行中 / 待验收 / 已完成 / 已阻塞`，状态变化时同步项目状态、日志索引、计划索引、日志头部和报告提纲头部；
- 开发过程只写入阶段唯一开发日志；`reports/<stage>/` 只维护 `experiment-report-outline.md` 和程序生成的运行产物，不创建 evidence 目录、编号日志或截图目录；
- 阶段验收后冻结日志，后续只追加带日期的更正；历史计划和路线图不承担实时状态维护。

### 18.2 阶段划分

| 阶段 | 主题 | 核心产物 |
|---|---|---|
| S0 | 项目基线与环境 | 项目骨架、Git、环境检查、文档治理 |
| S1 | 数据与 Schema | 原始数据、显式 Schema、数据划分 |
| S2 | 清洗与 EDA | 共享清洗 SQL、Parquet、EDA、MySQL、图表 |
| S3 | 建模与对比 | 特征 Pipeline、LR/GBT 对比、模型产物 |
| S4 | 模拟流与 Kafka | 回放数据、Kafka topic、生产者 |
| S5 | 在线推理 | 模型加载、流预测、MySQL 逐条结果 |
| S6 | Watermark 与窗口 | 状态流、窗口聚合、窗口结果表 |
| S7 | 图表与端到端 | 只读 Dashboard、端到端联调、重启与改参验证 |

S7 当前为“待验收”，用户验收后再冻结阶段日志；后续阶段如需调整，由用户确认新范围和验收标准后更新计划、项目状态与日志。

### 18.3 阶段门禁

每个阶段结束前必须满足：

- 阶段范围内任务已完成；
- 定向验证、必要的真实集成和最终完整测试已实际运行；
- 关键命令、退出状态、计数、失败修复和结论已写入开发日志；
- 接口变化已按六字段记录；
- 未解决问题和边界已明确；
- `PROJECT_STATE.md`、日志索引和计划索引已同步；
- 用户已明确确认阶段结果。

### 18.4 本地集群启动与运行基线

S0 增加 `scripts/cluster.sh`，作为本机单节点环境的统一运维入口：

- `start`：按 HDFS、YARN、ZooKeeper、Kafka、MySQL 顺序启动，并等待健康检查；
- `status`：只读检查端口、组件命令和 MySQL 登录；
- `stop`：按依赖逆序停止组件；
- `.env` 保存本地连接参数，必须被 Git 忽略；
- YARN、ZooKeeper 和 Kafka 使用 `setsid` 脱离调用 shell，启动命令结束后继续运行；
- Kafka 启动支持有限次重试，用于处理 ZooKeeper 中旧 broker 临时节点尚未过期的重启场景；
- MySQL 未运行时，`start/stop` 在交互终端请求本机 sudo 认证；
- 脚本不创建 Kafka topic 或 MySQL 业务库，资源初始化留给后续阶段；
- 健康检查失败时必须输出组件名、日志路径和可执行的恢复线索。
