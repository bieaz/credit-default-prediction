# S0 项目基线与环境实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan. Execute only S0 in the next session. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 建立可复现、可提交、便于后续阶段扩展的项目骨架，并确认 Spark on YARN、Kafka、MySQL 和 Python 环境是否满足课程要求。

**Architecture:** 根目录保存项目说明、协作约定和忽略规则；`configs/` 保存配置样例；`src/` 保存公共模块；`jobs/` 保存 spark-submit 入口；`scripts/` 保存运行和环境检查脚本；`docs/` 保存设计、计划、日志和学习材料。

**Tech Stack:** PySpark 3.x、Hadoop/YARN、Kafka、MySQL、Python、Bash。

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

**执行状态：** 已完成（2026-12-13 用户验收；基线提交 `0ef002a`）。
**文档状态：** 已冻结（2026-12-19 统一归档；历史执行计划）。

## Global Constraints

- 不提交真实密码、原始大数据、模型、checkpoint 和日志。
- 所有环境检查先只读执行，再创建仓库和配置文件。
- Spark、Kafka、MySQL 版本必须写入开发日志。
- 不在 S0 下载数据或实现业务逻辑。

## Review Focus

- Kafka 未安装但 Spark/MySQL 可用：必须记录阻塞并给出后续决策点。
- `spark-submit` 存在但 YARN 不可用：必须记录实际可用的 master。
- MySQL 服务存在但凭据未知：只检查客户端和服务可达性，不尝试猜测密码。
- Kafka connector 版本未知：S0 只记录 Spark 版本，S4 前再确定 connector。
- 当前目录不是 Git 仓库：S0 必须创建并验证首次状态。

---

## File Structure

`sql/schema.sql` and `scripts/package_src.sh` were later created in S2; S0 does not create them.

- Create: `.gitignore`
- Create: `.env.example`
- Create: `README.md`
- Modify: `AGENTS.md`
- Create: `configs/README.md`
- Create: `src/credit_default/__init__.py`
- Create: `jobs/.gitkeep`
- Create: `dashboard/.gitkeep`
- Create: `scripts/check_env.sh`
- Create: `tests/.gitkeep`
- Create: `data/raw/.gitkeep`
- Create: `data/cleaned/.gitkeep`
- Create: `data/replay/.gitkeep`
- Create: `data/checkpoints/.gitkeep`
- Create: `models/.gitkeep`
- Modify: `docs/PROJECT_STATE.md`
- Create/Modify: `docs/dev-log/2026-12-12-S0-foundation.md`（S0 唯一阶段日志）

### Task 1: 初始化 Git 与目录骨架

**Files:**
- Create: `.gitignore`
- Create: project directories listed above
- Modify: none

- [x] **Step 1: 检查当前目录是否已经是 Git 仓库**

Run: `git rev-parse --is-inside-work-tree`
Expected: 若不是仓库，命令失败；若已是仓库，记录现有远端和分支。

- [x] **Step 2: 初始化 Git**

Run: `git init`
Expected: 输出 `Initialized empty Git repository` 或确认已有仓库。

- [x] **Step 3: 创建目录和占位文件**

Run: `mkdir -p configs src/credit_default jobs dashboard sql scripts tests data/raw data/cleaned data/replay data/checkpoints models`
Run: `touch jobs/.gitkeep dashboard/.gitkeep tests/.gitkeep data/raw/.gitkeep data/cleaned/.gitkeep data/replay/.gitkeep data/checkpoints/.gitkeep models/.gitkeep`
Expected: 目录和占位文件存在。

- [x] **Step 4: 写入 `.gitignore` 并验证敏感产物被忽略**

`.gitignore` 至少包含：

```text
.env
.venv/
__pycache__/
*.pyc
data/raw/*
data/cleaned/*
data/replay/*
data/checkpoints/*
models/*
logs/
dist/
reports/figures/*
!**/.gitkeep
```

Run: `git status --short`
Expected: 不出现 `.env`、原始数据、模型和 checkpoint。

### Task 2: 建立环境检查脚本

**Files:**
- Create: `scripts/check_env.sh`
- Test: 直接运行脚本并检查输出

- [x] **Step 1: 编写环境检查脚本**

脚本应只读检查：

```text
python3 --version
java -version
spark-submit --version
hadoop version
yarn version
kafka-topics.sh --version
mysql --version
```

对不存在的命令输出 `MISSING`，但不要中断后续检查。

- [x] **Step 2: 运行脚本**

Run: `bash scripts/check_env.sh`
Expected: 每个工具均输出版本或 `MISSING`。

- [x] **Step 3: 保存关键输出**

将实际输出摘要写入本阶段开发日志，避免只记录“检查通过”。

### Task 3: 建立配置与项目说明

**Files:**
- Create: `.env.example`
- Create: `README.md`
- Create: `configs/README.md`
- Create: `AGENTS.md`

- [x] **Step 1: 编写 `.env.example`**

字段至少包括：

```text
SPARK_MASTER=yarn
MYSQL_HOST=127.0.0.1
MYSQL_PORT=3306
MYSQL_DATABASE=credit_default
MYSQL_USER=credit_user
MYSQL_PASSWORD=change_me
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092
KAFKA_RAW_TOPIC=credit_applications
KAFKA_PREDICTION_TOPIC=credit_predictions
MODEL_PATH=models/best_pipeline_model
CHECKPOINT_ROOT=data/checkpoints
```

真实 `.env` 不得提交。

- [x] **Step 2: 编写 README**

README 至少包含：

- 项目目标；
- 技术栈；
- 当前阶段；
- 目录结构；
- 运行前置条件；
- 文档阅读入口。

- [x] **Step 3: 验证配置样例和 README 不包含真实密码**

Run: `rg -n 'password|secret|token' README.md .env.example configs/README.md`
Expected: 仅出现占位值，不出现真实凭据。

### Task 4: 连通性检查

**Files:**
- Modify: `docs/dev-log/2026-12-12-S0-foundation.md`

- [x] **Step 1: 检查 YARN**

Run: `yarn node -list`
Expected: 输出节点列表；若失败，记录实际错误。

- [x] **Step 2: 检查 Kafka broker**

Run: `kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --list`
Expected: 能列出 topic；若失败，记录是未安装、未启动还是网络不可达。

- [x] **Step 3: 检查 MySQL 客户端连接**

Run: `mysql --version`
Expected: 输出客户端版本。没有凭据时不猜测密码，不执行写操作。

- [x] **Step 4: 检查 Python 依赖**

Run: `python3 -c 'import pyspark; print(pyspark.__version__)'`
Expected: 输出 PySpark 版本；若导入失败，记录后续安装方案。

### Task 5: S0 验收与交接

**Files:**
- Modify: `docs/dev-log/2026-12-12-S0-foundation.md`
- Modify: `docs/dev-log/INDEX.md`
- Modify: `docs/PROJECT_STATE.md`

- [x] **Step 1: 更新当前阶段唯一开发日志**

使用 `docs/dev-log/TEMPLATE.md` 的记录口径，在同一份 `docs/dev-log/2026-12-12-S0-foundation.md` 中补充任务 1—4 的命令和结果，不新建额外日志。

- [x] **Step 2: 更新日志索引**

在 `docs/dev-log/INDEX.md` 中保留且只保留 S0 阶段开发日志链接。

- [x] **Step 3: 更新项目状态**

把当前阶段状态改为 `待验收`，写明已完成项、阻塞项和下一阶段入口。

- [x] **Step 4: 用户验收**

请用户确认：

- 环境是否满足要求；
- 是否接受 Git 初始化；
- Kafka 是否可用；
- 是否可以进入 S1。

### Task 6: 本地集群一键启动与运行状态检查

**Files:**
- Create: `scripts/cluster.sh`
- Create: `tests/test_cluster_script.sh`
- Modify: `.env.example`
- Modify: `README.md`
- Modify: `docs/dev-log/2026-12-12-S0-foundation.md`
- Modify: `docs/PROJECT_STATE.md`

**Interfaces:**
- Consumes: `.env` 中的 MySQL、Kafka、Spark 和项目路径配置；
- Produces: `scripts/cluster.sh {start|status|stop|help}`；
- `start` 启动 HDFS、YARN、ZooKeeper、Kafka 和 MySQL，并等待健康检查；
- `status` 对全部组件执行只读检查；
- `stop` 按依赖顺序停止 Kafka、ZooKeeper、YARN、HDFS 和 MySQL。

- [x] **Step 1: 先写失败测试**

`tests/test_cluster_script.sh` 验证脚本存在、命令帮助包含 `start/status/stop`，并执行 `status` 检查所有组件。

- [x] **Step 2: 运行测试，确认因脚本不存在而失败**

Run: `bash tests/test_cluster_script.sh`
Expected: 失败并指出 `scripts/cluster.sh` 缺失。

- [x] **Step 3: 实现最小启动脚本**

脚本必须支持：
- 加载本地 `.env`；
- 幂等启动；
- 端口和组件健康等待；
- 启动失败时输出日志路径；
- 不创建 Kafka topic、MySQL 业务库或业务表。

- [x] **Step 4: 运行测试并检查实际状态**

Run: `bash tests/test_cluster_script.sh`
Expected: 通过；`status` 显示 HDFS、YARN、ZooKeeper、Kafka 和 MySQL 均可用。

- [x] **Step 5: 验证 MySQL 真实连接**

Run: `bash scripts/cluster.sh status`
Expected: MySQL 使用 `.env` 中的账号执行只读 `SELECT 1`，不输出密码。

- [x] **Step 6: 更新 S0 日志和项目状态**

在现有 `docs/dev-log/2026-12-12-S0-foundation.md` 中追加本次接口、脚本行为、测试证据和未解决项；不新建日志。

## Task 7: Python 3.11 项目虚拟环境与锁定依赖

**Files:**
- Create: `requirements.txt`
- Create: `requirements-dev.txt`
- Create: `requirements.lock.txt`
- Create: `scripts/bootstrap_python_env.sh`
- Create: `docs/BACKLOG.md`
- Modify: `.env`
- Modify: `.env.example`
- Modify: `README.md`
- Modify: `scripts/check_env.sh`
- Modify: `docs/PROJECT_STATE.md`
- Modify: `docs/dev-log/2026-12-12-S0-foundation.md`

**Interfaces:**
- Consumes: Python 3.11、uv、国内 PyPI 镜像；
- Produces: 项目 `.venv`、可重建的锁定依赖环境、`.env` 中的 PySpark 解释器路径。

- [x] **Step 1: 使用 uv 安装 Python 3.11**

运行 `uv python install 3.11`，确认解释器版本为 Python 3.11.18。

- [x] **Step 2: 创建项目 `.venv` 并通过清华镜像安装锁定依赖**

运行 `bash scripts/bootstrap_python_env.sh`，确认脚本默认使用 `requirements.lock.txt` 和 `https://pypi.tuna.tsinghua.edu.cn/simple`。

- [x] **Step 3: 验证核心包和环境隔离**

验证 PySpark 3.5.1、pandas 2.2.3、NumPy 1.26.4、PyArrow 15.0.2，并确认 `.venv` 被 Git 忽略。

- [x] **Step 4: 验证 PySpark Local 与 YARN**

分别执行项目 `.venv` 的 SparkSession smoke test 和 `spark-submit --master yarn` smoke test；两次均输出行数 10。

- [x] **Step 5: 更新文档与后续事项**

在同一 S0 日志中记录变更、接口、证据和 AI 使用；将 `credit_app`、放大回放、事件时间、批流一致性和作业后工程化事项写入 `docs/BACKLOG.md`。

## Task 8: 合并主线防遗漏清单并建立关键决策报告

**Files:**
- Modify: `docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- Modify: `docs/BACKLOG.md`
- Modify: `docs/PROJECT_STATE.md`
- Modify: `docs/README.md`
- Modify: `docs/dev-log/2026-12-12-S0-foundation.md`
- Create: 历史关键决策记录（该记录已于 2026-12-19 随文档重构删除）

**Interfaces:**
- Consumes: 用户确认的 S1—S6 必做事项和作业后优先级；
- Produces: 总路线图中的主线防遗漏清单、待做清单中的阶段条目，以及带理由和验证标准的 D-XXX 决策记录。

- [x] **Step 1: 合并 S1—S6 主线事项**

将显式 Schema、数据划分、配置路径抽象、第一批 pytest、JDBC、不平衡处理、指标、connector、事件时间、吞吐量/延迟、checkpoint/幂等、Watermark 和批流一致性合并到总路线图和待做清单。

- [x] **Step 2: 固化作业后优先级**

按 FastAPI、MLflow、Docker Compose、CI、模型漂移监控排序，并明确禁止同时引入多个平台组件。

- [x] **Step 3: 记录关键工程决策**

在用户指定报告中记录 Python 环境、S0 资源边界、Kafka connector、模拟事件时间、批流一致性和平台化技术栈延期等项目决策。

- [x] **Step 4: 验证文档一致性**

检查总路线图、待做清单、项目状态、文档导航和报告路径，确保事项没有被重复遗漏或错误放入非当前阶段。
