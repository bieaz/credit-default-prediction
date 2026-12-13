# 项目当前状态

> 本文件只记录“现在”的状态。阶段开发历史写入对应阶段的唯一开发日志。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S0 项目基线与环境
- 阶段状态：待验收
- 最后更新：2026-12-13
- 当前开发模式：分阶段开发；一个阶段只维护一篇开发日志
- 技术方案：模块化批流一体方案 B
- Git 仓库：`main` 分支；已有基线提交 `f6805c4`，S0 变更尚未提交

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 本阶段目标

完成项目文档治理基础设施，并建立可复现的 S0 环境基线：

- 建立项目状态、阶段开发日志和阶段计划体系；
- 确认 Python、Java、Spark、Hadoop/YARN、Kafka 和 MySQL 的实际版本；
- 验证 YARN、Kafka、MySQL 和 HDFS 的可用性；
- 建立目录骨架、忽略规则、配置样例和环境检查脚本；
- 为 S1 数据与 Schema 阶段提供可复现起点。

## 已完成

- [x] 总体框架设计文档；
- [x] 文档导航、项目状态、阶段日志规范和模板；
- [x] 总路线图和 S0 阶段实施计划；
- [x] 三个 S0 开发日志已合并为 `docs/dev-log/2026-12-12-S0-foundation.md`；
- [x] 删除所有预生成学习问题文件；
- [x] Git 仓库已存在并位于 `main` 分支；
- [x] 原始训练集和测试集已从源项目复制；
- [x] 本地训练集与测试集 SHA-256 校验通过；
- [x] HDFS 训练集路径和文件大小已确认；
- [x] 原始数据、清洗数据、模型和 checkpoint 已被 Git 忽略；
- [x] 项目目录骨架已建立；
- [x] `.env.example`、`README.md`、`configs/README.md` 已建立；
- [x] `scripts/check_env.sh` 已建立并执行；
- [x] uv 0.13.15 和 uv 管理的 Python 3.11.18 已安装；
- [x] Python 3.11 项目虚拟环境 `.venv` 已建立，依赖通过清华镜像安装；
- [x] `.venv` 已通过 `--seed` 提供 pip/setuptools/wheel；
- [x] `requirements.txt`、`requirements-dev.txt`、`requirements.lock.txt` 已建立；
- [x] `scripts/bootstrap_python_env.sh` 默认安装 `requirements.lock.txt`；
- [x] `.venv` PySpark local smoke test 已通过；
- [x] `.venv` PySpark on YARN smoke test 已通过；
- [x] `.env` 本地配置已建立并加入 Git 忽略；
- [x] `scripts/cluster.sh` 已建立并通过 `start/status/stop/start` 完整生命周期实测；
- [x] `tests/test_cluster_script.sh` 已通过；
- [x] MySQL 已使用本地 `.env` 账号完成只读连接验证；
- [x] Kafka 重启重试机制已通过一次真实未就绪场景验证；
- [x] YARN、ZooKeeper、Kafka 已通过 `setsid` 验证可在启动命令结束后继续运行；
- [x] SparkPi 已通过 `spark-submit --master yarn` 运行；
- [x] PySpark smoke test 已通过 YARN 运行；
- [x] 清洗输出路径已统一为 `data/cleaned/applications/`；
- [x] S1—S6 的主线防遗漏清单已合并到总路线图和 `docs/BACKLOG.md`；
- [x] 关键工程决策记录已建立：`docs/learning/report.md`；
- [x] 关键工程决策记录已归入 `docs/learning/report.md`，相关导航引用已统一；
- [x] 新旧项目隔离核验通过：当前 Git 根、运行配置和数据路径均指向新项目；旧项目仅作为原始数据来源，未复制其业务代码；
- [x] Kafka connector 的决策时机、备选方案、验证标准和报告表述已记录；
- [x] `D-004` 已补充无原始时间字段时的模拟事件时间设计、字段契约和 S4/S6 验证方案。

## 未完成

- [ ] 用户验收 S0；
- [ ] 验收后提交 S0 基线；
- [ ] S2 可选增强：是否创建只读/读写范围受限的 `credit_app` 账号（已列入 `docs/BACKLOG.md`，不阻塞课程主线）；
- [ ] S1 显式 Schema、数据来源/字段说明、训练/验证/测试划分、数据质量检查、配置路径抽象和第一批 pytest 测试；
- [ ] S4 根据回放方案决定是否上传 `cs-test.csv` 到 HDFS。

## 当前有效接口

当前尚未实现业务代码，暂无稳定业务代码接口。

已确认的环境与数据接口：

- 项目 Python：`.venv/bin/python`（Python 3.11.18）；
- 环境重建入口：`scripts/bootstrap_python_env.sh`，默认使用清华镜像和 `requirements.lock.txt`；
- 集群入口：`scripts/cluster.sh {start|status|stop|help}`；
- `.env` 保存本机绝对解释器路径和连接参数，不提交 Git；

- 原始训练集：`data/raw/give-me-some-credit/cs-training.csv`；
- 原始测试集：`data/raw/give-me-some-credit/cs-test.csv`；
- HDFS 训练集：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv`；
- 清洗后 Parquet：`data/cleaned/applications/`；
- 主标签：`SeriousDlqin2yrs`；
- 模型：Logistic Regression 与 GBTClassifier 对比；
- 模型产物：完整 `PipelineModel` + `metadata.json`；
- 流处理：Kafka → Structured Streaming → MySQL；
- 时间语义：事件时间、Watermark、窗口聚合。

## 当前关键路径

- 原始数据：本地训练集和测试集均已就位，HDFS 训练集已确认；
- 清洗后数据：计划路径已确定，等待 S2 生成；
- 模型目录：尚未生成模型；
- MySQL：服务 active，`127.0.0.1:3306` 正在监听；本地 `.env` 账号已通过只读 `SELECT 1` 验证；业务数据库和业务表尚未创建；
- Kafka：broker 正在监听 `9092`，当前 topic 列表为空；topic 将在 S4 创建；
- Spark：3.5.1，Scala 2.12.18，PySpark 3.5.1；
- Hadoop/YARN：Hadoop 3.4.3，单节点 `RUNNING`；
- Java：OpenJDK 11.0.31；
- Python：项目 `.venv` 为 3.11.18；系统 Python 为 3.13.7，仅作为系统工具解释器。
- Python 工具：uv 0.13.15；`.venv` 内含 pip、setuptools、wheel。
- Python 依赖：PySpark 3.5.1、pandas 2.2.3、NumPy 1.26.4、PyArrow 15.0.2、pytest 8.3.5；S0 锁定快照见 `requirements.lock.txt`。
- Spark 发行包：3.5.1；其自带 Hadoop client 为 3.3.4；当前连接的本机 Hadoop/YARN 为 3.4.3，Local 与 YARN 烟测通过，完整业务兼容性留待 S2—S4 验证。
- 集群脚本：`scripts/cluster.sh` 当前五项健康检查全部通过；MySQL 业务库和 Kafka topic 仍按阶段边界保持未初始化。
- 项目虚拟环境脚本：`scripts/bootstrap_python_env.sh`，使用 Python 3.11、清华 PyPI 镜像和锁定依赖。

## 当前风险与决策点

- `cs-test.csv` 的标签列为空，不能直接用于有监督评估；后续使用训练集内部划分评估，Kaggle 测试集用于无标签模拟流；
- 项目 `.venv` 已完成 PySpark basic local/YARN 验证，但完整 ML Pipeline 仍需在 S3 实际验证；
- 当前 `requirements.lock.txt` 是 S0 测试环境快照；S3 完整 ML Pipeline 跑通后必须重新生成最终锁定文件；
- Kafka 3.2.1 与 Spark 3.5.1 的真实 connector 兼容性需在 S4 验证；
- MySQL JDBC 驱动和账号权限需在 S2 写入前验证；`credit_app` 专用账号已列入 `docs/BACKLOG.md`，不提前创建；
- HDFS 测试集尚未上传，是否上传由 S4 回放方案决定；
- Kafka connector 在 S4 首个前置门槛验证；
- 放大回放、事件时间设计和批量/流式一致性测试已列入 `docs/BACKLOG.md`，按阶段推进；
- 需求、指标和吞吐量/延迟记录均已合并到总路线图，防止只存在于聊天或待做清单。
- Kafka 重启时可能短暂遇到 ZooKeeper 旧 broker 临时节点；脚本已加入有限次重试，若持续失败需检查 `$KAFKA_HOME/logs/kafkaServer.out`。
- 旧项目 `/home/bieaz/spark-credit-default-prediction` 是独立实现，仅用于原始数据来源和历史参考；不得把旧项目的代码、日志或运行结果当作当前项目证据。

## 问题提出规则

- 不预生成学习题；
- 只有实际开发中出现选择、异常、失败或验证问题时才提问；
- 每次只提出一个当前最需要解决的问题；
- 问题与结论记录在当前阶段开发日志中。

## 当前阻塞项

- S0 无技术阻塞，等待用户验收；Python 3.11 虚拟环境和 PySpark on YARN 已验证；
- `cluster.sh start/status/stop/start` 已完成一次完整停启回归；
- `stop/start` 中的 MySQL 操作需要用户在本机交互终端提供 sudo 认证；
- 未进入 S1，尚未开始 Schema 与数据划分。

## 下一步动作

1. 用户确认 S0 环境、数据和日志规则；
2. 验收后提交 S0 基线；
3. 进入 S1，读取真实 CSV 和 Schema 后再提出第一个实际开发问题；
4. 当前不进行数据清洗、建模或实时流开发。
5. 主线后续事项和简历增强事项见 `docs/BACKLOG.md`。

## 相关文档

- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S0 计划：`docs/superpowers/plans/2026-12-12-S0-foundation.md`
- S0 阶段日志：`docs/dev-log/2026-12-12-S0-foundation.md`
- 问题规则：`docs/learning/questions/README.md`
- 关键工程决策记录：`docs/learning/report.md`
