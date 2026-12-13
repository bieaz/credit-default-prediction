# 项目当前状态

> 本文件只记录“现在”的状态。阶段开发历史写入对应阶段的唯一开发日志。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S1 数据与 Schema
- 阶段状态：进行中
- 最后更新：2026-12-13
- 当前开发模式：分阶段开发；一个阶段只维护一篇开发日志
- 技术方案：模块化批流一体方案 B
- Git 仓库：`main` 分支；S0 基线提交为 `0ef002a`（`s0收官`）；S1 规划文档尚未提交

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 本阶段目标

完成 S1 数据与 Schema 阶段的可复现基础：

- 定义原始 CSV 的显式 Schema；
- 记录数据来源、字段字典、校验信息和基础质量画像；
- 建立本地/YARN 配置加载与路径抽象；
- 完成训练/验证/测试划分并检查数据泄漏；
- 明确 `cs-test.csv` 回放数据规则；
- 编写第一批 pytest 测试。

## 已完成

- [x] S0 项目基线与环境；
- [x] S0 用户验收（2026-12-13）；
- [x] S0 基线提交 `0ef002a`；
- [x] S1 实施计划已建立：`docs/superpowers/plans/2026-12-13-S1-data-schema.md`；
- [x] S1 唯一开发日志已建立：`docs/dev-log/2026-12-13-S1-data-schema.md`；
- [x] 真实训练集和测试集已只读核验；
- [x] 原始 CSV 首列无表头、`cs-test.csv` 标签全空、重复业务行和缺失值已记录；
- [x] 本地 Spark 裸路径被解释为 HDFS 的实际问题已定位，计划使用 `file://` URI；
- [x] S0 的 `requirements.lock.txt` 和环境基线仍可作为 S1 起点。

## 未完成

- [ ] S1 显式 Schema 和 CSV 读取器；
- [ ] 本地/YARN 配置加载与路径抽象；
- [ ] 数据质量画像；
- [ ] 训练/验证/测试划分与防泄漏检查；
- [ ] 第一批 pytest 测试；
- [ ] 真实数据画像 JSON 和数据字典；
- [ ] S1 用户验收；
- [ ] S2 及后续阶段事项仍按 `docs/BACKLOG.md` 推进。

## 当前有效接口

当前尚无已实现的 S1 业务代码接口。计划接口为：

- `src/credit_default/schemas.py`：显式原始 CSV Schema；
- `src/credit_default/config.py`：`AppConfig`、`SplitConfig`、`load_config(...)`；
- `src/credit_default/data.py`：`read_raw_csv(...)`；
- `src/credit_default/quality.py`：`profile_dataframe(...)`；
- `src/credit_default/splitting.py`：稳定哈希划分；
- `src/credit_default/reporting.py`：S1 画像报告。

已确认的资源接口：

- 原始训练集：`data/raw/give-me-some-credit/cs-training.csv`；
- 原始测试集：`data/raw/give-me-some-credit/cs-test.csv`；
- HDFS 训练集：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv`；
- 清洗后 Parquet 计划路径：`data/cleaned/applications/`；
- 主标签：`SeriousDlqin2yrs`；
- 本地资源路径应使用 `file://` URI，避免被当前默认 HDFS 文件系统误解释；
- `cs-test.csv` 标签全空，只用于后续模拟无标签流。

## 当前关键路径

- 原始数据：训练集 150000 行、测试集 101503 行，均已就位；
- 训练标签：0 为 139974 行，1 为 10026 行；
- 测试标签：101503 行全部为空；
- 清洗后数据：等待 S2 生成；
- 模型目录：尚未生成模型；
- MySQL：服务 active，`127.0.0.1:3306` 正在监听；业务库和业务表尚未创建；
- Kafka：broker 正在监听 `9092`，topic 列表为空；topic 将在 S4 创建；
- Spark：3.5.1，Scala 2.12.18，PySpark 3.5.1；
- Hadoop/YARN：Hadoop 3.4.3，单节点 `RUNNING`；
- Java：OpenJDK 11.0.31；
- Python：项目 `.venv` 为 3.11.18；系统 Python 为 3.13.7，仅作为系统工具解释器；
- Python 依赖：PySpark 3.5.1、pandas 2.2.3、NumPy 1.26.4、PyArrow 15.0.2、pytest 8.3.5；S0 锁定快照见 `requirements.lock.txt`。

## 当前风险与决策点

- S1 计划尚未经用户审阅，不能直接开始业务代码实现；
- 本地 Spark 裸路径会按 HDFS 解释，必须使用 `file://` URI；
- 原始 CSV 首列表头为空，显式 Schema 必须命名为 `row_id`；
- `cs-test.csv` 标签全部为空，不能直接用于有监督评估；
- 训练集存在重复业务行、缺失收入/家属数和 96/98 特殊编码，清洗策略留给 S2；
- `requirements.lock.txt` 仍是 S0 快照，增加 PyYAML 后需更新并验证；
- 完整 ML Pipeline 仍需在 S3 验证；
- Kafka 3.2.1 与 Spark 3.5.1 的 connector 兼容性需在 S4 验证；
- MySQL JDBC 驱动和账号权限需在 S2 写入前验证；
- HDFS 测试集尚未上传，是否上传由 S4 回放方案决定。

## 问题提出规则

- 不预生成学习题；
- 只有实际开发中出现选择、异常、失败或验证问题时才提问；
- 每次只提出当前最需要解决的问题；
- 问题与结论记录在当前阶段开发日志中。

## 当前阻塞项

- S1 无技术阻塞；
- S1 计划等待用户审阅和确认执行方式；
- `cluster.sh` 的 MySQL `stop/start` 仍需要用户在交互终端提供 sudo 密码。

## 下一步动作

1. 用户审阅 S1 计划；
2. 确认执行方式后，按计划先写失败测试；
3. 完成 S1 代码、真实画像报告、数据字典和阶段日志；
4. S1 用户验收通过后，才进入 S2。

## 相关文档

- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S0 计划：`docs/superpowers/plans/2026-12-12-S0-foundation.md`
- S0 阶段日志：`docs/dev-log/2026-12-12-S0-foundation.md`
- S1 计划：`docs/superpowers/plans/2026-12-13-S1-data-schema.md`
- S1 阶段日志：`docs/dev-log/2026-12-13-S1-data-schema.md`
- 问题规则：`docs/learning/questions/README.md`
- 关键工程决策记录：`docs/learning/report.md`
