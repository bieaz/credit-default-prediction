# 基于 Spark 的信用卡违约风险预测与实时推理系统

本项目以 Kaggle **Give Me Some Credit** 数据集为基础，完成一个可在 Hadoop + Spark on YARN 上提交运行的批流一体作业：

- Spark SQL：数据清洗、逐列画像、探索性分析和结果写入 MySQL；
- Spark MLlib：特征工程、逻辑回归与 GBT 对比、保存完整 `PipelineModel`；
- Kafka：将无标签申请数据改造为逐条追加的模拟流；
- Structured Streaming：加载已保存模型进行在线推理，并输出逐条结果与窗口统计；
- MySQL：保存 EDA、模型评估、预测和窗口结果；
- Dashboard：以轻量图表展示实时推理结果。

当前处于 **S2 数据清洗与探索性分析** 阶段，已完成本地/YARN 批处理、MySQL/JDBC 和真实数据验证，等待用户验收；S3 特征工程与建模尚未开始。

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

依赖声明位于 `requirements.txt` 和 `requirements-dev.txt`，完整测试环境快照位于 `requirements.lock.txt`。`scripts/bootstrap_python_env.sh` 默认安装锁定文件并通过清华 PyPI 镜像解析包；可通过 `REQUIREMENTS_FILE` 临时指定其他依赖文件。PySpark 安装在 `.venv` 中，但 Spark 集群本身仍由 `/opt/spark` 提供；`.venv` 不会替代 Spark 安装目录。完整 ML Pipeline 跑通后会在 S3 重新生成并固定最终依赖快照。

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

## 文档入口

先阅读：

1. `docs/PROJECT_STATE.md`
2. `docs/dev-log/INDEX.md`
3. `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
4. `docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
5. 当前阶段计划、对应阶段实验报告提纲与 `docs/learning/questions/README.md`
