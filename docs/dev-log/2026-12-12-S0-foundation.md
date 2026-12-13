# 2026-12-12 S0 项目基线与环境

- 阶段：S0
- 状态：已完成
- 阶段开始日期：2026-12-12
- 最后更新：2026-12-13
- 关联计划：`docs/superpowers/plans/2026-12-12-S0-foundation.md`
- 日志规则：本阶段只维护本文件；阶段开发期间直接修订本文件，不再按会话拆分为多个日志。

## 1. 阶段目标与范围

本阶段目标：

- 建立项目状态、开发日志、学习记录和阶段计划体系；
- 确认原始数据来源并复制到当前项目；
- 建立目录骨架、忽略规则、配置样例和环境检查脚本；
- 确认 Python、Java、Spark、Hadoop/YARN、Kafka 和 MySQL 的实际环境；
- 验证 PySpark 能够通过 `spark-submit` 在 YARN 上运行；
- 为 S1 数据与 Schema 阶段提供可复现基线。

本阶段不做：

- 不进行完整数据清洗、逐列画像或 EDA；
- 不创建 Schema、特征工程或模型；
- 不创建 Kafka topic 或 MySQL 业务表；
- 不实现 Structured Streaming 和实时图表；
- 不复制源项目的清洗 Parquet、业务代码、模型或 checkpoint。

## 2. 阶段开始时读取的上下文

- `docs/PROJECT_STATE.md`
- `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- `docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- `docs/superpowers/plans/2026-12-12-S0-foundation.md`
- 用户提供的源数据路径、HDFS 路径和源项目配置路径
- 源项目 `configs/local.yaml`、`configs/yarn.yaml` 和 `configs/base.yaml`

## 3. 开发过程记录

### 3.1 文档治理基线

完成内容：

- 建立 `PROJECT_STATE.md` 作为唯一当前状态来源；
- 建立开发日志目录、索引和模板；
- 建立总路线图和 S0 阶段计划；
- 建立最初的阶段学习问题库。

后续调整：

- 开发日志由“每次会话一篇、只追加”改为“每个阶段一篇、阶段内可修订”；
- 删除预生成问题库，问题改为在实际开发遇到选择、异常或阻塞时逐条提出；
- 原先三个 S0 日志合并为本文件。

### 3.2 数据源核验与落位

原始数据来源：

```text
/home/bieaz/spark-credit-default-prediction/data/raw/give-me-some-credit/
├── cs-training.csv
└── cs-test.csv
```

复制目标：

```text
/home/bieaz/credit-default-prediction/data/raw/give-me-some-credit/
├── cs-training.csv
└── cs-test.csv
```

HDFS 训练数据保持原位：

```text
hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv
```

未复制源项目的清洗结果和业务代码。`data/` 已通过 `.gitignore` 排除，原始 CSV 不会进入 Git。

### 3.3 项目骨架与环境基线

完成内容：

- 建立 `configs/`、`src/credit_default/`、`jobs/`、`scripts/`、`sql/`、`dashboard/`、`tests/`；
- 建立 `data/raw/`、`data/cleaned/`、`data/replay/`、`data/checkpoints/` 和 `models/`；
- 建立 `.env.example`、`README.md`、`configs/README.md`；
- 建立只读环境检查脚本 `scripts/check_env.sh`；
- 执行 Scala SparkPi 和 PySpark smoke test，确认 Spark on YARN 可用；
- 将清洗输出路径统一为 `data/cleaned/applications/`。

### 3.4 按用户反馈修订文档协作规则

用户指出的问题：

- 同一阶段不应按会话生成多篇日志；
- 同一阶段开发期间应允许直接修订该阶段日志；
- 学习问题不应提前批量生成，而应来自开发过程中的真实问题；
- 提问不应一次给出全部题目，而应在实际需要时逐条提出。

已执行的修改：

- 将三个 S0 日志合并为本文件；
- 将开发日志规范改为“一阶段一文件、阶段内可修订、验收后冻结”；
- 删除全部预生成问题文件，仅保留即时问题记录规则；
- 更新协作约定、阶段模板、总体设计、路线图、项目状态和索引；
- 后续开发每次只提出当前真实遇到的一个问题。

### 3.5 本地集群启动与 MySQL 连接验证

本阶段新增本地集群运行入口，解决“组件已安装但启动命令分散、无法一键恢复”的问题：

- 用户确认允许启动脚本调用 `sudo systemctl start/stop mysql`；
- 生成仓库根目录 `.env`，保存本地 MySQL、Kafka、Spark 和路径参数；
- `.env` 已命中 `.gitignore`，权限设置为 `600`，不进入 Git；
- 新增 `scripts/cluster.sh`，提供 `start`、`status`、`stop`、`help`；
- `start` 按 HDFS、YARN、ZooKeeper、Kafka、MySQL 顺序启动，已运行组件跳过；
- `status` 使用实际命令和只读 `SELECT 1` 检查组件，不创建业务资源；
- 先编写 `tests/test_cluster_script.sh` 并观察到脚本缺失导致的 RED，再实现脚本使其通过；
- 当前已实际执行 `start`、`status`、`stop` 和再次 `start`，重复执行 `start` 也未重复启动服务。

完整回归中发现并处理了两个实际运行问题：

- 第一次在非交互工具会话中执行 `stop`，MySQL 的 `sudo` 无法读取密码，导致停止阶段失败；在交互终端中提供本机 sudo 密码后通过。脚本保留 `sudo -n` 快速路径，并在普通终端中回退到交互认证。
- 停止后立即重启时，Kafka 日志出现 `KeeperErrorCode = NodeExists`，原因是 ZooKeeper 仍持有上一次 broker 会话的 `/brokers/ids/0` 临时节点。脚本将 Kafka 启动改为有限次重试，并通过 `KAFKA_START_ATTEMPTS`、`KAFKA_READY_TIMEOUT`、`KAFKA_RETRY_DELAY` 明确参数；第二次启动成功后五项检查全部通过。
- 工具会话结束时会向同一会话内的进程发送 `SIGHUP`，导致 ResourceManager、ZooKeeper 和 Kafka 退出；YARN、ZooKeeper 和 Kafka 启动命令改为 `setsid -f` 后，命令结束再执行 `status` 仍保持五项 OK。

本阶段仍不创建 Kafka topic、MySQL 业务库或业务表。MySQL 业务数据库 `credit_default` 目前仅作为 `.env` 中的目标名称，尚未初始化。


### 3.6 项目 Python 3.11 虚拟环境与依赖锁定（2026-12-13）

本阶段发现系统 Python 为 3.13.7，且早期验证使用全局包，会带来两个可复现性问题：

- 后续 pandas、PyArrow 和 Spark 相关依赖不一定支持最新系统 Python；
- 全局包会随其他项目安装而变化，无法证明当前机器上的依赖组合可重复。

处理过程：

- 通过清华 PyPI 镜像安装 `uv 0.13.15`；
- 使用 uv 安装并管理 Python `3.11.18`；
- 在仓库根目录创建独立的 `.venv`，所有项目 Python 包只安装到该环境；
- 创建 `requirements.txt`、`requirements-dev.txt` 和 `requirements.lock.txt`；
- `scripts/bootstrap_python_env.sh` 默认使用 `requirements.lock.txt`，通过清华镜像安装完整测试环境快照；
- 虚拟环境使用 `--seed` 安装 `pip`、`setuptools` 和 `wheel`，既支持 uv 流程，也支持用户激活后使用熟悉的 `pip` 命令；
- `.env` 中 `PYSPARK_PYTHON` 与 `PYSPARK_DRIVER_PYTHON` 均指向项目的 `.venv/bin/python`；
- `.venv` 保持 Git 忽略，可提交的是依赖声明、锁定文件和引导脚本。

本轮实际验证：

```text
Python 3.11.18
pyspark=3.5.1
pandas=2.2.3
numpy=1.26.4
pyarrow=15.0.2
S0_PYTHON_VENV_LOCAL_VERSION=3.5.1
S0_PYTHON_VENV_LOCAL_ROWS=10
S0_PYTHON_VENV_YARN_VERSION=3.5.1
S0_PYTHON_VENV_YARN_ROWS=10
```

版本边界说明：

- Spark 发行包 3.5.1 自带 Hadoop client `3.3.4`，当前 YARN 集群为 Hadoop `3.4.3`；
- 两者不是官方“同一发行版本组合”，但当前 Spark SQL、Local 和 PySpark on YARN 烟测均通过；
- 后续 S2 JDBC、S3 完整 ML Pipeline 和 S4 Kafka connector 仍需按真实功能验证，不能仅凭版本号宣称完全兼容；
- 当前 `requirements.lock.txt` 是 S0 测试环境快照，S3 完整 ML Pipeline 跑通后必须重新生成最终锁定文件。

### 3.7 主线事项合并与关键决策报告（2026-12-13）

用户确认需要把以下事项从讨论内容固化为课程主线，避免后续遗漏：

- S1：显式 Schema、数据来源/字段说明、训练/验证/测试划分、数据质量检查、配置加载与路径抽象、第一批 pytest 测试；
- S2—S3：MySQL JDBC 真实写入、专用数据库账号、清洗与 EDA、类别不平衡处理、AUC/KS/Recall/F1、模型加载验证与模型元数据；
- S4—S6：Kafka connector 端到端验证、事件时间构造、吞吐量和延迟、checkpoint/幂等写入、Watermark/窗口、批流评分一致性；
- 作业完成后按 FastAPI、MLflow、Docker Compose、CI、模型漂移监控的顺序推进，不同时引入多个平台组件。

已同步到：

- `docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md` 的“主线防遗漏清单”和各阶段验收；
- `docs/BACKLOG.md` 的阶段条目和作业后优先级；
- `docs/PROJECT_STATE.md` 的当前状态与后续入口。

同时建立关键工程决策记录：

```text
docs/learning/report.md
```

首批记录包括 Python 3.11 环境、S0 资源边界、Kafka connector 时机、模拟事件时间、批流一致性，以及作业完成前不引入平台化技术栈。每条记录包含决策、背景、备选方案、选择理由、影响、验证证据和报告可用表述。

Kafka connector 的核心决策是：不在 S0 提前创建 topic，也不等业务流代码完成后才排错；在 S4 开始时先用最小链路验证 `spark-sql-kafka-0-10_2.12:3.5.1`，确保问题定位只涉及 connector 本身。这样既保持阶段边界，又避免 connector、消息契约、模型和 MySQL 问题同时出现。

### 3.8 文档收尾核验（2026-12-13）

完成内容：

- 修正 `docs/PROJECT_STATE.md` 中 S1 未完成事项的摘要，使其与总路线图一致，明确包含数据来源/字段说明、训练/验证/测试划分、数据质量检查、配置路径抽象和第一批 pytest；
- 复核关键工程决策报告中的稳定编号，确认 `D-001` 至 `D-006` 各出现一次且无重复编号；
- 复核主线防遗漏清单，确认用户要求的 S1—S6 事项已经进入总路线图和 `docs/BACKLOG.md`；
- 检查仓库内 Markdown 代码围栏和相对链接，检查范围为 17 个 Markdown 文件；
- 重新执行环境检查和集群脚本测试，确认 S0 的当前环境没有因文档修改产生回归。

本次核验结论：S0 的技术实施和文档证据已经具备验收条件，但阶段状态仍保持“待验收”，不能由 AI 自行标记为“已完成”。必须先由用户明确接受，再提交 S0 Git 基线并进入 S1。

### 3.9 模拟事件时间设计补充（2026-12-13）

用户要求把“原始数据没有时间字段时为什么需要人为设计事件时间，以及如何实现”写入可复用的工程决策报告。

本次处理：

- 将关键工程决策记录归入 `docs/learning/report.md`，承接已有 `D-001`—`D-006`；不再保留原独立目录结构；
- 将 `D-004` 从原则性决策扩充为可实施方案，明确 `event_time`、`ingest_time`、虚拟时钟、迟到事件注入、Kafka 消息字段、Structured Streaming 解析、Watermark 与窗口聚合的关系；
- 明确 `event_time` 是模拟时间，不是原始业务事实，也不作为模型特征；
- 将文档中的报告路径统一为仓库内相对路径，避免后续交接依赖源项目目录；
- 当前只完成设计记录，运行时实现和证据仍等待 S4/S6。
- 同步修正 `docs/README.md` 和 `docs/learning/README.md` 中的目录说明，使 `report.md` 只通过 `docs/learning/` 入口维护。

### 3.10 新旧项目隔离核验（2026-12-13）

用户确认此前可能打开过旧项目，本次只做只读核验，不复制旧项目业务代码，也不改变阶段边界。

核验结果：

- 当前工作目录、命令工作目录和 Git 根目录均为 `/home/bieaz/credit-default-prediction`；
- 旧项目 `/home/bieaz/spark-credit-default-prediction` 是独立 Git 仓库，`git status --porcelain` 为空，未发现本次操作对旧项目产生修改；
- 当前项目的 `data/raw/give-me-some-credit/` 两份 CSV 已存在，并与旧项目对应文件逐字节一致；
- 当前项目 `.env` 中 `PYSPARK_PYTHON` 和 `PYSPARK_DRIVER_PYTHON` 指向当前项目 `.venv`，不是旧项目路径；
- `configs/`、`scripts/` 和 `.env.example` 的运行时路径均指向当前项目或项目相对路径；
- 当前文档中出现的旧项目路径只用于说明原始数据来源或记录历史命令，不是业务运行时依赖；
- `scripts/cluster.sh status` 和 `scripts/check_env.sh` 在当前项目工作目录执行，环境检查结果正常。

结论：目前没有证据表明“打开旧项目”导致当前项目文件被覆盖、路径错接或 Git 仓库混用。旧项目可以作为原始数据和历史设计参考，但当前项目的实现、日志、模型和运行证据均以 `/home/bieaz/credit-default-prediction` 为准；旧项目中的业务代码尚未复制到当前项目。

### 3.11 S0 用户验收（2026-12-13）

- 用户明确确认 S0 验收通过；
- 验收后 S0 阶段日志冻结，仅允许追加带日期的更正记录；
- S0 基线提交为 `0ef002a`（`s0收官`），当前工作区从该提交继续进入 S1；
- S0 阶段状态正式改为“已完成”，不把 S1 规划记录混入 S0 日志。

## 4. 关键决策与理由

| 决策 | 理由 | 替代方案 | 影响 |
|---|---|---|---|
| 每阶段维护一篇开发日志 | 同一阶段多次会话应形成一份连续上下文，避免碎片化 | 每次会话新增一篇 | 阶段内允许修订本文件；验收后冻结，仅追加更正说明 |
| 不预生成学习问题 | 问题应来自真实开发中的选择、失败和风险 | 每个阶段提前写完整题库 | 每次只提出当前实际需要解决的一个问题 |
| 只复制原始 CSV | 保证本项目从数据清洗开始独立实现、可复现 | 复制源项目清洗结果 | S1/S2 需要重新定义清洗口径 |
| 清洗路径统一为 `data/cleaned/applications/` | 与用户提供的配置路径一致 | 保留 `data/processed/` | 后续配置和代码只使用 `cleaned` |
| 环境检查先只读 | 避免在 S0 意外创建 topic、库表或 HDFS 文件 | 直接创建资源做端到端测试 | JDBC 与 Kafka connector 延后到对应阶段验证 |
| 保留本地测试集 | 用户说明 HDFS 当前只有训练集 | 立即上传测试集 | S4 前再决定回放方式 |
| 增加 PySpark on YARN smoke test | 仅检查版本不能证明运行组合可用 | 只记录版本 | 已确认 PySpark 基础任务可运行 |
| 增加本地集群统一入口 | 减少手工启动顺序和遗漏检查 | 继续分别执行各组件的启动命令 | `scripts/cluster.sh` 统一 start/status/stop |
| Kafka 启动加入有限次重试 | 重启后 ZooKeeper 旧 broker 临时节点可能尚未过期 | 单次启动或人工重复执行 | 通过配置参数控制等待时间和重试次数，避免无限重试 |
| 关键服务使用 `setsid` 脱离 shell | 启动命令结束或终端关闭不应立即终止集群服务 | 依赖 `nohup` 或要求保持终端打开 | YARN、ZooKeeper 和 Kafka 能在启动命令结束后继续运行 |
| `.env` 只保存本地连接参数 | 运行参数集中且不进入版本库 | 把凭据写入 README 或脚本 | `.env` 被 Git 忽略，`.env.example` 保留占位值 |
| S0 不创建业务资源 | topic 和库表需要后续阶段确定 schema | 启动时顺便创建 | 避免提前固化未确认的接口 |
| 使用项目 `.venv` 和 Python 3.11 | 避免系统 Python 升级及全局包污染影响复现 | 继续使用 Python 3.13 全局包 | 项目运行时统一由 `.venv/bin/python` 提供 |
| 使用 uv 和国内镜像安装依赖 | 快速固定 Python 版本并从国内源稳定安装 | `venv` + 逐项 pip 安装 | `scripts/bootstrap_python_env.sh` 可重复创建环境 |
| 默认安装 `requirements.lock.txt` | 仅声明直接依赖不能锁定传递依赖和测试包 | 每次按未锁定文件重新解析 | 当前环境可复现；S3 完成后更新最终锁文件 |
| 主线事项同时写入路线图和待做清单 | 聊天结论不可作为可靠交接信息 | 只在对话或单个清单中记录 | 路线图负责阶段边界，待做清单负责逐项跟踪 |
| 关键工程决策单独记录理由 | 报告和答辩需要解释为什么这样选，而不只是记录做了什么 | 只写开发日志中的操作结果 | 决策记录包含备选方案、验证标准和报告表述 |
| Kafka connector 在 S4 首项验证 | 需要隔离依赖兼容问题与业务链路问题 | S0 提前验证或业务代码完成后再验证 | 不越过 S0 资源边界，同时避免多问题混合排错 |

## 5. 接口与路径变更

### 5.1 开发日志接口

- 接口名称：阶段开发日志
- 修改前：每次会话一篇，只追加不覆盖
- 修改后：每个阶段一篇，阶段开发期间可修订
- 影响模块：所有开发会话、文档导航、项目状态
- 兼容性处理：三个 S0 日志合并为本文件，旧文件名不再保留
- 验证方式：索引只链接本文件，旧日志引用已清理

### 5.2 学习问题接口

- 接口名称：学习问题产生方式
- 修改前：按阶段预生成完整问题文件
- 修改后：开发过程中遇到真实问题时，每次提出一个，并记录在阶段日志或笔记中
- 影响模块：开发协作、学习记录、阶段验收
- 兼容性处理：删除全部预生成问题文件
- 验证方式：`docs/learning/questions/` 只保留说明文件

### 5.3 清洗数据路径

- 接口名称：清洗后数据路径
- 修改前：`data/processed/`
- 修改后：`data/cleaned/applications/`
- 影响模块：S1 数据、S2 清洗、S3 模型训练、配置
- 兼容性处理：当前无业务代码依赖旧路径
- 验证方式：README、总体设计、S0 计划和项目状态统一检索

### 5.4 本地集群运维接口

- 接口名称：`scripts/cluster.sh`
- 修改前：HDFS、YARN、ZooKeeper、Kafka、MySQL 分别手工启动和检查
- 修改后：统一使用 `start`、`status`、`stop`、`help` 子命令
- 影响模块：本地环境恢复、S0 验收、后续 `spark-submit` 前置检查
- 兼容性处理：脚本不创建 Kafka topic、MySQL 库表，不改变现有数据路径
- 验证方式：`tests/test_cluster_script.sh`、`bash scripts/cluster.sh start`、`bash scripts/cluster.sh status`、`bash scripts/cluster.sh stop`，再执行一次 `start`
- 运行约束：MySQL 未运行时，`stop/start` 需要用户在交互终端输入本机 sudo 密码；Kafka 启动参数由 `.env` 控制

### 5.5 本地连接配置

- 接口名称：`.env`
- 修改前：`.env.example` 只有占位配置
- 修改后：本地 `.env` 保存实际连接参数，`.env.example` 继续提供无凭据模板
- 影响模块：集群脚本、后续 Spark/JDBC/Kafka 任务
- 兼容性处理：`.env` 已加入 `.gitignore`，不提交
- 验证方式：`git check-ignore -v .env`，脚本可读取并完成 MySQL 只读认证
- 新增参数：`KAFKA_START_ATTEMPTS=3`、`KAFKA_READY_TIMEOUT=60`、`KAFKA_RETRY_DELAY=20`

### 5.6 Python 运行时与依赖接口

- 接口名称：项目 Python 运行时
- 修改前：使用系统 `python3`（3.13.7）和全局 Python 包
- 修改后：使用仓库 `.venv/bin/python`（3.11.18）和 `requirements.lock.txt`
- 影响模块：`scripts/check_env.sh`、PySpark driver/executor、后续作业入口、测试与开发命令
- 兼容性处理：`.env` 保存绝对解释器路径；`.env.example` 保留占位路径；`.venv` 不进入 Git
- 验证方式：导入 `pyspark/pandas/numpy/pyarrow`，执行 PySpark local smoke test 和 PySpark on YARN smoke test
- 环境重建接口：`scripts/bootstrap_python_env.sh`；默认使用清华镜像和 `requirements.lock.txt`，可通过 `PYTHON_VERSION`、`PIP_INDEX_URL`、`UV_BIN`、`REQUIREMENTS_FILE` 覆盖

### 5.7 关键工程决策记录接口

- 接口名称：关键工程决策记录
- 修改前：决策理由只散落在聊天和开发日志中
- 修改后：统一维护仓库内 `docs/learning/report.md`
- 影响模块：实验报告、答辩、阶段计划、后续开发交接
- 兼容性处理：原指定路径中的 D-001—D-006 已复制为仓库内记录；后续以仓库内文件为准；使用稳定编号 D-XXX，不覆盖旧结论
- 每条记录至少包含：决策、背景、备选方案、选择理由、影响、验证证据、报告可用表述
- 验证方式：检查文件存在、编号唯一、Kafka connector 等关键决策均有完整理由

## 6. 文件与目录变更

- 新增：`README.md`
- 新增：`.gitignore`
- 新增：`.env.example`
- 新增：`configs/README.md`
- 新增：`src/credit_default/__init__.py`
- 新增：`scripts/check_env.sh`
- 新增：`scripts/cluster.sh`
- 新增：`scripts/bootstrap_python_env.sh`
- 新增：`requirements.txt`
- 新增：`requirements-dev.txt`
- 新增：`requirements.lock.txt`
- 新增：`docs/BACKLOG.md`
- 归入：`docs/learning/report.md`（仓库内关键工程决策记录，D-001—D-006，并扩充 D-004 的模拟事件时间实现设计）
- 新增：`tests/test_cluster_script.sh`
- 新增：本地 `.env`（Git 忽略）
- 新增：各业务目录下的 `.gitkeep`
- 新增：`data/raw/give-me-some-credit/cs-training.csv`（Git 忽略）
- 新增：`data/raw/give-me-some-credit/cs-test.csv`（Git 忽略）
- 新增：本文件
- 删除：`data/processed/.gitkeep`
- 删除：三个旧 S0 日志文件
- 删除：`docs/learning/questions/` 下所有预生成问题文件
- 修改：`AGENTS.md`、`docs/PROJECT_STATE.md`、`docs/dev-log/README.md`、`docs/dev-log/TEMPLATE.md`、`docs/dev-log/INDEX.md`
- 修改：`docs/README.md`、`docs/learning/README.md`、`docs/learning/notes/README.md`
- 修改：总体设计、总路线图和 S0 计划

## 7. 数据与运行环境

### 7.1 数据文件

- 本地训练集：`data/raw/give-me-some-credit/cs-training.csv`
- 本地测试集：`data/raw/give-me-some-credit/cs-test.csv`
- HDFS 训练集：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv`
- 清洗后 Parquet 计划路径：`data/cleaned/applications/`

CSV 原始首列没有列名，后续 S1 应显式命名为 `row_id`。`cs-test.csv` 的标签列 `SeriousDlqin2yrs` 为空，不能直接用于有监督评估，只用于模拟无标签线上申请流。

### 7.2 环境版本

| 组件 | 版本或状态 |
|---|---|
| 项目 Python | 3.11.18（`.venv`） |
| 系统 Python | 3.13.7（仅作为系统工具解释器，不安装项目依赖） |
| uv | 0.13.15 |
| PySpark | 3.5.1 |
| pandas / NumPy / PyArrow | 2.2.3 / 1.26.4 / 15.0.2 |
| Java | OpenJDK 11.0.31 |
| Spark | 3.5.1，Scala 2.12.18 |
| Hadoop/YARN | 3.4.3 |
| Kafka | 3.2.1 |
| MySQL 客户端 | 8.4.10 |

### 7.3 连通性

- YARN：1 个节点，状态 `RUNNING`；
- Kafka：`127.0.0.1:9092` 可连接，当前 topic 列表为空；
- MySQL：服务 active，`127.0.0.1:3306` 正在监听，业务数据库尚未创建；
- HDFS：训练文件可访问，大小 `7564965` 字节。
- 生命周期回归：`stop` 后所有组件停止，再次 `start` 后五项 `status` 全部通过；启动命令结束后资源仍可由下一次 `status` 检出。

## 8. 实际执行的命令

```bash
# 数据源与目标文件核验
sha256sum /home/bieaz/spark-credit-default-prediction/data/raw/give-me-some-credit/*.csv
sha256sum data/raw/give-me-some-credit/*.csv
hdfs dfs -ls hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv

# 项目 Python 环境创建与版本
bash scripts/bootstrap_python_env.sh
.venv/bin/python --version
uv --version
.venv/bin/python -c 'import pyspark, pandas, numpy, pyarrow; print(pyspark.__version__, pandas.__version__, numpy.__version__, pyarrow.__version__)'

# 环境版本
python3 --version
java -version
spark-submit --version
hadoop version
yarn version
kafka-topics.sh --version
mysql --version

# 连通性
yarn node -list
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list
ss -ltn '( sport = :3306 )'
ss -ltn '( sport = :9092 )'

# Spark on YARN smoke test
spark-submit --master yarn --deploy-mode client \
  --class org.apache.spark.examples.SparkPi \
  /opt/spark/examples/jars/spark-examples_2.12-3.5.1.jar 2

# PySpark local smoke test（使用项目 .venv）
.venv/bin/python -c 'from pyspark.sql import SparkSession; s=SparkSession.builder.master("local[2]").getOrCreate(); print(s.version, s.range(10).count()); s.stop()'

# PySpark on YARN smoke test（临时脚本，不进入仓库，运行时加载 .env）
set -a; source .env; set +a
spark-submit --master yarn --deploy-mode client \
  --conf "spark.yarn.appMasterEnv.PYSPARK_PYTHON=$PYSPARK_PYTHON" \
  --conf "spark.yarn.appMasterEnv.PYSPARK_DRIVER_PYTHON=$PYSPARK_DRIVER_PYTHON" \
  /tmp/credit_default_s0_venv_yarn_smoke.py

# 项目环境检查
bash scripts/check_env.sh

# 集群脚本测试与运行
bash tests/test_cluster_script.sh
bash scripts/cluster.sh help
bash scripts/cluster.sh start
bash scripts/cluster.sh status
bash scripts/cluster.sh stop
bash scripts/cluster.sh start

# MySQL 使用本地 .env 中的账号执行只读查询
source .env
MYSQL_PWD="$MYSQL_PASSWORD" mysql --protocol=TCP -h "$MYSQL_HOST"   -P "$MYSQL_PORT" -u "$MYSQL_USER" -Nse "SELECT VERSION(), CURRENT_USER(), 1;"
```

## 9. 验证结果

| 验证项 | 命令或方法 | 结果 | 证据位置 |
|---|---|---|---|
| 源训练集存在 | `ls -lh` | 约 7.3 MB | 源项目原始数据目录 |
| 源测试集存在 | `ls -lh` | 约 4.8 MB | 源项目原始数据目录 |
| 训练集校验和一致 | `sha256sum` | `1bd46da486a5708c58c7b01a034fae2a13b327f6f7b62ea7ba4fe3b5824b24ac` | 源文件与目标文件一致 |
| 测试集校验和一致 | `sha256sum` | `bab363a2a807218d32a51f5fc9668b8be7977795065edd386abc8546abaa5b78` | 源文件与目标文件一致 |
| HDFS 训练集 | `hdfs dfs -ls` | `7564965` 字节 | HDFS 训练路径 |
| Git 忽略数据 | `git check-ignore -v` | 两个 CSV 均命中 `data/raw/*` | `.gitignore` |
| 项目 Python 版本 | `.venv/bin/python --version` | 3.11.18 | 命令输出 |
| 项目依赖版本 | 导入并打印四个核心包 | PySpark 3.5.1、pandas 2.2.3、NumPy 1.26.4、PyArrow 15.0.2 | 命令输出 |
| 虚拟环境完整性 | `.venv/bin/python -m pip --version` | venv 已包含 seed `pip` | 命令输出 |
| PySpark local | `.venv/bin/python` 执行 SparkSession 烟测 | `S0_PYTHON_VENV_LOCAL_VERSION=3.5.1`、`ROWS=10` | 命令输出 |
| PySpark on YARN | `.venv` 解释器提交 YARN 烟测 | `S0_PYTHON_VENV_YARN_VERSION=3.5.1`、`ROWS=10` | 命令输出 |
| 依赖锁定 | `requirements.lock.txt` + `REQUIREMENTS_FILE` | bootstrap 默认安装锁定文件 | 脚本输出 |
| 主线防遗漏清单 | 检查总路线图和待做清单 | S1—S6 事项均能在路线图中找到，并在待做清单中逐项跟踪 | 文档检索 |
| 关键决策记录 | 检查 `docs/learning/report.md` | 已记录 D-001—D-006，编号唯一；D-004 已包含模拟事件时间、字段契约和验证方案 | 报告文件 |
| YARN 节点 | `yarn node -list` | 1 个节点 `RUNNING` | `bieaz-VMware-Virtual-Platform:33321` |
| Spark on YARN | SparkPi | 成功，`Pi is roughly 3.1437357186785935` | YARN application 日志 |
| PySpark on YARN | smoke test | 输出 `S0_PYSPARK_YARN_COUNT=10` | 临时脚本输出 |
| Kafka broker | `kafka-topics.sh --list` | 命令成功，topic 为空 | `127.0.0.1:9092` |
| MySQL 监听 | `ss -ltn` | `127.0.0.1:3306` 正在监听 | 命令输出 |
| 环境脚本语法 | `bash -n scripts/check_env.sh` | 通过 | 命令输出 |
| 文档代码块 | Python 配对检查 | 通过 | 文档检查输出 |
| 文档路径一致性 | `grep` 检查 | 除历史变更说明外统一使用 `data/cleaned/applications/` | 文档检查输出 |
| S0 日志唯一性 | `find docs/dev-log -maxdepth 1 -type f -name '*S0*'` | 仅 `2026-12-12-S0-foundation.md` | 命令输出 |
| 预生成问题清理 | `find docs/learning/questions -maxdepth 1 -type f` | 仅保留规则说明 `README.md` | 命令输出 |
| 旧 S0 日志引用 | `rg 'S0-docs-infrastructure|S0-data-source-verification|S0-environment-baseline'` | 无匹配 | 命令输出 |
| Markdown 结构 | Python 代码块与本地链接检查 | 18 个 Markdown 文件无未闭合代码块、无失效本地链接 | 文档检查输出 |
| Git 变更格式 | `git diff --check` | 通过 | 命令输出 |
| 集群脚本测试 | `bash tests/test_cluster_script.sh` | 通过，帮助和整体 status 检查通过 | 测试输出 |
| 组件健康检查 | `bash scripts/cluster.sh status` | HDFS、YARN、ZooKeeper、Kafka、MySQL 全部 OK | 命令输出 |
| 启动幂等性 | 重复执行 `bash scripts/cluster.sh start` | 全部组件识别为已运行，没有重复启动 | 命令输出 |
| 完整停止后重启 | `stop` 后执行 `start` | 五项服务最终全部 OK | 命令输出 |
| Kafka 重启重试 | 首次重启出现 ZooKeeper `NodeExists` 后由脚本重试 | 第二次尝试成功，未无限重试 | `logs/cluster/kafka-*` 与 `status` |
| 会话脱离 | 启动命令结束后再次执行 `status` | HDFS、YARN、ZooKeeper、Kafka、MySQL 仍全部 OK | 命令输出 |
| MySQL 真实认证 | `.env` 凭据执行 `SELECT VERSION(), CURRENT_USER(), 1` | 成功返回 `8.4.10`、`root@localhost`、`1` | 命令输出 |
| 本地配置隔离 | `git check-ignore -v .env logs/cluster` | `.env` 和集群日志均被忽略 | 命令输出 |

## 10. 开发中遇到的实际问题与解决

| 问题 | 原因 | 解决方案 | 结果 |
|---|---|---|---|
| 数据位于另一个项目 | 当前项目未包含原始数据 | 仅从源项目复制两个原始 CSV | 已解决 |
| 文档混用 `processed` 和 `cleaned` | 早期规划路径未统一 | 统一为 `data/cleaned/applications/` | 已解决 |
| 只检查版本不能证明 PySpark 可用 | 组件安装不等于 YARN 集成成功 | 执行 SparkPi 和 PySpark smoke test | 已解决 |
| MySQL 系统用户直接执行 `mysqladmin ping` 被拒绝 | 当前系统用户没有对应 MySQL 认证 | 使用本地 `.env` 的 root 凭据执行只读 `SELECT 1`，成功确认服务可用 | 已解决 |
| 本地服务启动命令分散 | HDFS、YARN、Kafka、ZooKeeper、MySQL 没有统一入口 | 新增幂等的 `scripts/cluster.sh` | 已解决 |
| Kafka 当前没有 topic | S0 不提前创建资源 | 记录 broker 可达，S4 再创建 | 延后到 S4 |
| 测试集标签为空 | Kaggle 测试集不提供目标标签 | 用训练集内部划分做评估，测试集用于模拟流 | 已明确口径 |
| 原始首列没有列名；测试集标签列为空 | CSV 带行号索引；Kaggle 测试集不提供标签 | S1 将首列命名为 `row_id`；测试集仅用于模拟无标签流 | 待 S1 实现 |
| 开发日志按会话拆分导致上下文分散 | 原规则为每次会话一篇 | 改为每阶段一篇并合并 S0 日志 | 已解决 |
| MySQL 停止在非交互会话中失败 | `sudo` 无法从重定向后的 stdin 读取密码 | 交互终端提供 sudo 密码；脚本保留 `sudo -n` 快速路径 | 已解决 |
| Kafka 重启报 `/brokers/ids/0` 已存在 | ZooKeeper 旧 broker 会话临时节点尚未过期 | 加入有限次启动重试和可配置等待时间 | 已解决 |
| 启动命令结束后服务被 `SIGHUP` 清理 | 服务仍处于当前 shell 会话 | 关键服务使用 `setsid -f` 脱离会话 | 已解决 |
| 系统 Python 3.13 与全局包不利于复现 | 后续库兼容性不确定，全局环境会随其他项目变化 | 建立 Python 3.11 项目 `.venv`，固定并锁定依赖 | 已解决 |
| 首次 uv 创建的 `.venv` 不含 pip | uv 默认只创建解释器环境 | 引导脚本增加 `--seed`，保留 uv 安装方式同时提供常规 pip 入口 | 已解决 |

## 11. 未解决问题

- S0 等待用户验收；
- 验收后需要提交 S0 Git 基线；
- `cluster.sh` 的 `stop/start` MySQL 步骤需要用户提供本机 sudo 密码，无法在无交互环境中自动完成；
- MySQL 业务库 `credit_default` 和业务表尚未创建，留给 S2；
- 项目 `.venv`（Python 3.11.18）已通过 PySpark local 与 YARN 烟测；完整 ML Pipeline 与最终依赖锁定仍需在 S3 验证；
- MySQL 应用账号、数据库和 JDBC 驱动需要在 S2 验证；
- Kafka topic、消息格式和 Structured Streaming connector 需要在 S4 验证；
- HDFS 测试集尚未上传，S4 前决定是否需要。

## 12. 下一阶段入口

先验收 S0。验收通过后：

1. 提交 S0 基线；
2. 进入 S1 数据与 Schema；
3. 在读取真实 CSV 后再提出第一个与实际数据有关的问题，不提前生成问题清单；
4. 当前不开始数据清洗、建模或实时流开发。

## 13. AI 辅助内容及本人验证方式

- 工具：Codex
- 使用环节：文档治理、数据源核验、项目骨架、Python 环境、依赖锁定、环境检查、集群启停、主线计划同步、关键决策记录
- 辅助内容：生成复制与校验命令、目录结构、Python 3.11 引导脚本、依赖文件、环境检查脚本、`scripts/cluster.sh`、测试脚本、主线清单、决策记录模板、模拟事件时间设计和文档修改
- 本人验证方式：复核 `sha256sum`、`hdfs dfs -ls`、`yarn node -list`、`kafka-topics.sh --list`、`.venv/bin/python --version`、核心包版本导入、PySpark local/YARN 烟测、`scripts/check_env.sh`、`tests/test_cluster_script.sh`、`scripts/cluster.sh start/status/stop/start`、MySQL 只读查询、Markdown 代码围栏/本地链接检查、决策编号检查和 `git diff --check`，以及总路线图与决策报告的逐项核对
- 是否直接采用：目录、Python 环境和运维脚本已采用；原始数据来自用户指定源项目；未复制源项目业务代码

## 14. 学习复盘

- 原始数据、清洗数据、模型产物和运行环境应有清晰边界；
- 环境“已安装”必须通过实际运行验证；
- 无标签测试集可以模拟线上推理输入，但不能直接计算监督学习指标；
- 后续问题只在真实开发遇到具体选择或异常时提出，并记录到本阶段日志。
- “已安装”不等于“可一键恢复”，集群脚本需要同时覆盖启动、等待就绪和验证；
- MySQL 服务和 MySQL 应用认证是两个不同的检查点；
- 在 S0 只验证基础设施，不提前创建 topic 或业务库，可以避免把未确认的表结构固化下来。
- 一次停启回归比只做 `status` 更容易发现真实问题；本次因此定位了 sudo 认证、Kafka 临时节点和 shell 会话清理三个问题。
- 解释器版本、直接依赖版本和传递依赖版本是三层不同的复现问题；只写 `requirements.txt` 不能完整锁定运行环境。
- 项目 `.venv` 解决的是 Python 包隔离，不替代 Spark、Hadoop、Kafka 和 MySQL 本身的安装。
- “核心包可导入”仍不等于完整 ML Pipeline 可用，真正的兼容性要在 S3 训练、保存和重新加载模型时验证。
- 开发计划需要区分“阶段边界”和“验证顺序”：S0 可以验证基础服务，但 Kafka connector 属于 S4 的运行时接口，应在该阶段首项单独验证。
- 工程决策不仅要记录“选了什么”，还要记录“为什么不选其他方案”和“怎样证明选择有效”，否则实验报告只能描述操作，不能解释设计。
