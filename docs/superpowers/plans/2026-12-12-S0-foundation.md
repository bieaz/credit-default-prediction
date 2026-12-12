# S0 项目基线与环境实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan. Execute only S0 in the next session. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 建立可复现、可提交、便于后续阶段扩展的项目骨架，并确认 Spark on YARN、Kafka、MySQL 和 Python 环境是否满足课程要求。

**Architecture:** 根目录保存项目说明、协作约定和忽略规则；`configs/` 保存配置样例；`src/` 保存公共模块；`jobs/` 保存 spark-submit 入口；`scripts/` 保存运行和环境检查脚本；`docs/` 保存设计、计划、日志和学习材料。

**Tech Stack:** PySpark 3.x、Hadoop/YARN、Kafka、MySQL、Python、Bash。

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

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

`sql/schema.sql` will be created in S1. `scripts/build_pyfiles.sh` will be created when Spark packaging is first required, no earlier than S1.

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
- Create: `data/processed/.gitkeep`
- Create: `data/replay/.gitkeep`
- Create: `data/checkpoints/.gitkeep`
- Create: `models/.gitkeep`
- Modify: `docs/PROJECT_STATE.md`
- Create: `docs/dev-log/YYYY-MM-DD-S0-environment-baseline.md`

### Task 1: 初始化 Git 与目录骨架

**Files:**
- Create: `.gitignore`
- Create: project directories listed above
- Modify: none

- [ ] **Step 1: 检查当前目录是否已经是 Git 仓库**

Run: `git rev-parse --is-inside-work-tree`
Expected: 若不是仓库，命令失败；若已是仓库，记录现有远端和分支。

- [ ] **Step 2: 初始化 Git**

Run: `git init`
Expected: 输出 `Initialized empty Git repository` 或确认已有仓库。

- [ ] **Step 3: 创建目录和占位文件**

Run: `mkdir -p configs src/credit_default jobs dashboard sql scripts tests data/raw data/processed data/replay data/checkpoints models`
Run: `touch jobs/.gitkeep dashboard/.gitkeep tests/.gitkeep data/raw/.gitkeep data/processed/.gitkeep data/replay/.gitkeep data/checkpoints/.gitkeep models/.gitkeep`
Expected: 目录和占位文件存在。

- [ ] **Step 4: 写入 `.gitignore` 并验证敏感产物被忽略**

`.gitignore` 至少包含：

```text
.env
.venv/
__pycache__/
*.pyc
data/raw/*
data/processed/*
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

- [ ] **Step 1: 编写环境检查脚本**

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

- [ ] **Step 2: 运行脚本**

Run: `bash scripts/check_env.sh`
Expected: 每个工具均输出版本或 `MISSING`。

- [ ] **Step 3: 保存关键输出**

将实际输出摘要写入本阶段开发日志，避免只记录“检查通过”。

### Task 3: 建立配置与项目说明

**Files:**
- Create: `.env.example`
- Create: `README.md`
- Create: `configs/README.md`
- Create: `AGENTS.md`

- [ ] **Step 1: 编写 `.env.example`**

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

- [ ] **Step 2: 编写 README**

README 至少包含：

- 项目目标；
- 技术栈；
- 当前阶段；
- 目录结构；
- 运行前置条件；
- 文档阅读入口。

- [ ] **Step 3: 验证配置样例和 README 不包含真实密码**

Run: `rg -n 'password|secret|token' README.md .env.example configs/README.md`
Expected: 仅出现占位值，不出现真实凭据。

### Task 4: 连通性检查

**Files:**
- Modify: `docs/dev-log/YYYY-MM-DD-S0-environment-baseline.md`

- [ ] **Step 1: 检查 YARN**

Run: `yarn node -list`
Expected: 输出节点列表；若失败，记录实际错误。

- [ ] **Step 2: 检查 Kafka broker**

Run: `kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --list`
Expected: 能列出 topic；若失败，记录是未安装、未启动还是网络不可达。

- [ ] **Step 3: 检查 MySQL 客户端连接**

Run: `mysql --version`
Expected: 输出客户端版本。没有凭据时不猜测密码，不执行写操作。

- [ ] **Step 4: 检查 Python 依赖**

Run: `python3 -c 'import pyspark; print(pyspark.__version__)'`
Expected: 输出 PySpark 版本；若导入失败，记录后续安装方案。

### Task 5: S0 验收与交接

**Files:**
- Create: `docs/dev-log/YYYY-MM-DD-S0-environment-baseline.md`
- Modify: `docs/dev-log/INDEX.md`
- Modify: `docs/PROJECT_STATE.md`

- [ ] **Step 1: 新建开发日志**

使用 `docs/dev-log/TEMPLATE.md`，记录任务 1—4 的命令和结果。

- [ ] **Step 2: 更新日志索引**

在 `docs/dev-log/INDEX.md` 中增加 S0 环境基线日志链接。

- [ ] **Step 3: 更新项目状态**

把当前阶段状态改为 `待验收`，写明已完成项、阻塞项和下一阶段入口。

- [ ] **Step 4: 用户验收**

请用户确认：

- 环境是否满足要求；
- 是否接受 Git 初始化；
- Kafka 是否可用；
- 是否可以进入 S1。
