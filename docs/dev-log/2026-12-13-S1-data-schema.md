# 2026-12-13 S1 数据与 Schema

- 阶段：S1
- 状态：进行中
- 阶段开始日期：2026-12-13
- 最后更新：2026-12-13
- 关联计划：`docs/superpowers/plans/2026-12-13-S1-data-schema.md`
- 日志规则：本阶段只维护本文件；阶段内按日期修订，不新建同阶段日志

## 1. 阶段目标与范围

本阶段建立真实数据的可复现读取和契约基础：

- 定义原始 CSV 的显式 Schema；
- 记录数据来源、字段字典、校验信息和基础质量画像；
- 建立本地/YARN 配置加载与路径抽象；
- 完成训练/验证/测试划分并检查数据泄漏；
- 明确 `cs-test.csv` 回放数据的字段规则；
- 编写第一批 pytest 测试。

本阶段不做：

- 不实现清洗规则、清洗后 Parquet 或 EDA 图表；
- 不实现特征工程、模型训练或模型保存；
- 不创建 MySQL 业务库表、Kafka topic 或 Streaming 作业；
- 不引入 FastAPI、MLflow、Docker 等作业后增强。

## 2. 阶段开始时读取的上下文

- `docs/PROJECT_STATE.md`
- `docs/dev-log/2026-12-12-S0-foundation.md`
- `docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- `docs/BACKLOG.md` 中 S1-SCHEMA-01、S1-CONFIG-01、S1-SPLIT-01、S1-TEST-01
- 真实数据 `data/raw/give-me-some-credit/cs-training.csv` 与 `cs-test.csv`
- S0 已完成的环境、Git 提交和依赖基线

## 3. 开发过程记录

### 2026-12-13：S1 启动与真实数据只读核验

- 用户确认 S0 验收通过，S0 基线提交为 `0ef002a`；
- 建立 S1 详细实施计划 `docs/superpowers/plans/2026-12-13-S1-data-schema.md`；
- 只读检查真实 CSV，不写入数据、不改变阶段边界；
- 训练集共 150000 行、12 列，标签正例 10026、负例 139974；
- 测试集共 101503 行、12 列，`SeriousDlqin2yrs` 全部为空，不能直接用于监督评估；
- 训练集 `MonthlyIncome` 缺失 29731 行、`NumberOfDependents` 缺失 3924 行；
- 测试集 `MonthlyIncome` 缺失 20103 行、`NumberOfDependents` 缺失 2626 行；
- 排除 `row_id` 后，训练集重复业务行额外副本为 609，测试集为 328；
- 训练集年龄范围 0—109，测试集 21—104；逾期次数字段存在 96/98 特殊编码；
- 确认原始 CSV 首列表头为空，显式 Schema 必须将首列命名为 `row_id`。

发现的实际环境问题：

- 在当前 Spark/Hadoop 配置下，本地裸路径会被默认文件系统解释为 `hdfs://localhost:9000/...`，HDFS 未启动时读取本地 CSV 失败；
- 使用 `file:///home/bieaz/credit-default-prediction/...` 后本地读取成功；
- 因此 S1 配置契约固定为：相对本地路径解析为绝对 `file://` URI，显式 `hdfs://` URI 原样保留。

### 2026-12-13：S0 Shell 基线失败诊断

- 实际现象：`bash tests/test_cluster_script.sh` 返回 1，只输出 HDFS、YARN、ZooKeeper、Kafka 四条 `[WARN]`；MySQL 为 `[OK]`；
- 系统在 2026-12-13 22:54 发生了新的启动（`uptime` 与 `journalctl --list-boots` 均确认），12:31 启动的 HDFS、YARN、ZooKeeper、Kafka 进程已不存在；
- `cluster.sh` 的 preflight 能通过，命令和安装目录均存在；四项失败是端口没有监听、进程没有运行，而不是缺少安装或路径配置；
- MySQL 由 systemd 管理且 `enabled/active`；HDFS、YARN、ZooKeeper、Kafka 没有 systemd 服务单元，S0 的契约是手工执行 `bash scripts/cluster.sh start`，没有承诺开机自动启动；
- `scripts/cluster.sh status` 在任一组件不健康时返回 1，这是合理的健康检查语义；
- `tests/test_cluster_script.sh` 使用 `set -euo pipefail` 和 `status_output="$(bash scripts/cluster.sh status)"`，因此 `status` 返回 1 时会在执行组件名称断言前直接退出；此外 `[WARN]` 写入 stderr，测试只捕获 stdout，即使不退出也找不到停机组件的名称；
- 结论：这不是环境未安装或启动脚本失效，而是 S0 测试把“脚本静态契约检查”和“需要服务全部运行的健康检查”混在了一起；S0 运行时实现曾通过实际 start/status/stop/start 验证，但该测试的分类和前置条件设计不完整。

### 2026-12-13：集群手动启动复验与结论收敛

- 用户明确当前采用“重启后手动启动集群”的工作方式，不需要 systemd 开机自启；
- 实际执行 `bash scripts/cluster.sh start`：HDFS、YARN、ZooKeeper、Kafka、MySQL 最终全部 `OK`；
- Kafka 第一次启动在 60s 内未就绪，脚本按既有规则等待 20s 后第二次启动成功，与 S0 记录的旧 broker 临时节点场景一致；
- 集群启动后执行 `bash tests/test_cluster_script.sh`，输出 `[PASS] cluster.sh 帮助与整体状态检查通过`；
- 最终结论：先前失败的直接原因就是 HDFS、YARN、ZooKeeper、Kafka 未启动；集群启动链路正常，不需要修改 `cluster.sh` 行为。今后频繁重启后，如需运行该 Shell 健康测试，先执行 `bash scripts/cluster.sh start` 即可。

## 4. 关键决策与理由

| 决策 | 理由 | 替代方案 | 影响 |
|---|---|---|---|
| 显式 Schema 定义 12 个字段 | 防止空表头和自动推断造成类型漂移 | 依赖 Spark 类型推断 | 后续读取和测试共用同一契约 |
| 首列命名为 `row_id` | 原始 CSV 首列表头为空且值是行标识 | 使用 `_c0` 或自动生成列名 | 划分和回放使用稳定业务标识 |
| 本地路径输出 `file://` URI | 当前默认文件系统会优先解释为 HDFS | 依赖 Spark 当前工作目录 | 本地与 YARN 路径可通过配置切换 |
| 稳定哈希划分 70/15/15，seed=42 | 可复现、互斥、无需依赖行顺序 | `randomSplit` 或按时间划分 | S1 不引入未来信息，测试可固定结果 |
| `cs-test.csv` 只用于无标签回放 | 该文件标签全空 | 用测试集做监督评估 | 监督指标必须在训练集内部划分上计算 |

## 5. 接口与路径变更

本阶段当前尚无已实现业务代码接口；以下为计划中的接口，需在实现时逐项记录修改前后和验证方式：

- `schemas.py`：`RAW_CSV_SCHEMA`、`RAW_COLUMNS`、`FEATURE_COLUMNS`、`ID_COLUMN`、`LABEL_COLUMN`；
- `config.py`：`AppConfig`、`SplitConfig`、`load_config(...)`；
- `data.py`：`read_raw_csv(spark, path, *, require_label)`；
- `quality.py`：`DataQualityReport`、`profile_dataframe(df)`；
- `splitting.py`：`assign_dataset_split(...)`、`split_dataframe(...)`；
- `reporting.py`：`build_s1_report(...)`。

路径契约：

- 本地相对路径：`data/raw/...` -> 绝对 `file:///home/bieaz/credit-default-prediction/data/raw/...`；
- YARN 资源：`hdfs://localhost:9000/data/give-me-some-credit/raw/...` 原样保留；
- 不提交 `.env`、原始 CSV、运行产物或真实凭据。

## 6. 文件与目录变更

- 新增：`docs/superpowers/plans/2026-12-13-S1-data-schema.md`
- 新增：`docs/dev-log/2026-12-13-S1-data-schema.md`
- 修改：`docs/dev-log/2026-12-12-S0-foundation.md`（仅记录用户验收和冻结状态）
- 修改：`docs/dev-log/INDEX.md`
- 修改：`docs/superpowers/plans/INDEX.md`
- 修改：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`（S0 已完成）
- 修改：`docs/superpowers/plans/2026-12-12-S0-foundation.md`（用户验收步骤完成）
- 修改：`docs/PROJECT_STATE.md`

## 7. 实现逻辑或数据流

计划中的 S1 数据流：

```text
configs/local.yaml / configs/yarn.yaml
        + .env / 环境变量
        -> load_config()
        -> AppConfig
        -> read_raw_csv()
        -> profile_dataframe()
        -> split_dataframe()
        -> reports/s1/data_profile.json
```

当前只完成配置和真实数据的只读探索，尚未写入上述生产实现。

## 8. 数据与表结构

- 训练数据：`data/raw/give-me-some-credit/cs-training.csv`，150000 行；
- 测试数据：`data/raw/give-me-some-credit/cs-test.csv`，101503 行；
- HDFS 训练路径仍为 `hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv`；
- 标签字段：`SeriousDlqin2yrs`，训练集为 0/1，测试集全部为空；
- MySQL 表：本阶段不创建；
- Kafka 消息：本阶段不创建；S4 回放契约初步为 `application_id = cs-test-{row_id}`，`event_time` 由虚拟时钟生成，`ingest_time` 由生产者记录。

## 9. 实际执行的命令

```bash
# 检查工作区和阶段文档
git status --short
git log --oneline -5
git show --stat --oneline HEAD

# 只读检查真实 CSV
head -n 3 data/raw/give-me-some-credit/cs-training.csv
head -n 3 data/raw/give-me-some-credit/cs-test.csv
wc -l data/raw/give-me-some-credit/cs-training.csv data/raw/give-me-some-credit/cs-test.csv

# 用项目 Python 统计缺失、重复和异常值
.venv/bin/python

# 确认本地 Spark 的路径解释行为
# 裸路径读取失败，file:// URI 读取成功

# 诊断 S0 Shell 基线失败
uptime
journalctl --list-boots --no-pager
bash scripts/cluster.sh status
bash -x tests/test_cluster_script.sh
systemctl is-enabled mysql
systemctl is-active mysql
```

## 10. 验证结果

| 验证项 | 命令或方法 | 结果 | 证据位置 |
|---|---|---|---|
| 训练集行数 | `wc -l` / pandas | 150000 数据行 | 只读命令输出 |
| 测试集行数 | `wc -l` / pandas | 101503 数据行 | 只读命令输出 |
| 训练标签分布 | pandas `value_counts` | 0=139974，1=10026 | 只读命令输出 |
| 测试标签 | pandas `isna` | 101503 行全部为空 | 只读命令输出 |
| 训练重复业务行 | 排除 `row_id` 后统计 | 额外副本 609 | 只读命令输出 |
| 测试重复业务行 | 排除 `row_id` 后统计 | 额外副本 328 | 只读命令输出 |
| 本地裸路径行为 | 本地 Spark 读取 | 被解释为 HDFS 并连接失败 | 错误输出 |
| 本地 `file://` 行为 | 本地 Spark 读取 | 成功读取并统计 | 运行输出 |
| 稳定哈希划分预检 | Spark 本地读取训练集 | train=105040，validation=22550，test=22410；正例率约 0.0666/0.0674/0.0675 | 运行输出 |
| S0 Shell 基线失败 | `bash tests/test_cluster_script.sh` | 返回 1；`status` 返回 1，HDFS/YARN/ZooKeeper/Kafka 未运行 | 第 3 节开发过程记录、命令输出 |
| 主机启动状态 | `uptime`、`journalctl --list-boots` | 22:54 新启动，12:31 启动的集群进程已消失 | 命令输出 |
| 测试提前退出 | `bash -x tests/test_cluster_script.sh` | `status_output="$(...)"` 在 `set -e` 下收到返回码 1 后直接退出 | 命令输出 |
| 集群手动启动复验 | `bash scripts/cluster.sh start` | 五项最终全部 OK；Kafka 第二次尝试成功 | 命令输出 |
| 启动后 Shell 测试 | `bash tests/test_cluster_script.sh` | `[PASS] cluster.sh 帮助与整体状态检查通过` | 命令输出 |

## 11. 真实问题与解决

| 问题 | 原因 | 解决方案 | 结果 |
|---|---|---|---|
| 本地 Spark 读取裸路径失败 | Hadoop 默认文件系统是 HDFS，裸路径没有明确 scheme | 本地配置统一输出 `file://` URI；HDFS URI 原样保留 | 待实现并由测试固定 |
| 原始 CSV 首列表头为空 | 数据导出时保留了无索引列名的首列 | 显式 Schema 将首列定义为 `row_id`，读取时跳过表头 | 待实现并由测试固定 |
| 测试集标签全部为空 | Kaggle 测试集不提供标签 | `require_label=False` 允许空标签；仅用于无标签回放 | 待实现并由测试固定 |
| S0 Shell 基线在服务停机后失败 | 测试依赖全部服务健康，且 `set -e` 使 `status` 的返回码 1 提前终止测试 | 用户采用手动启动模式；运行测试前执行 `cluster.sh start` | 已确认，启动后测试通过 |

## 12. 未解决问题

- S1 业务代码和 pytest 尚未实现；
- S1 详细计划等待用户审阅和确认执行方式；
- S0 Shell 测试按用户当前工作方式作为“集群已启动后的健康检查”使用，不要求开机自启；
- 本地/YARN 配置和 `file://` 路径规则尚未由代码和测试验证；
- 真实数据画像 JSON 尚未生成；
- 当前阶段不进入 S2 清洗与 EDA。

## 13. 下一阶段入口

1. 用户审阅并确认 S1 计划；
2. 按计划先写失败测试，再实现 Schema、配置、读取器、质量画像和划分；
3. 生成真实画像报告并更新 S1 日志；
4. S1 完成并提交用户验收后，才进入 S2。

## 14. AI 辅助内容及本人验证方式

- 工具：Codex
- 使用环节：S1 范围梳理、真实 CSV 只读核验、阶段计划草案
- 辅助内容：读取数据和生成计划结构；没有生成或修改业务实现代码
- 本人验证方式：待用户按计划实际运行测试、检查画像 JSON、复核数据字典和接口记录
- 是否直接采用：尚未采用任何业务实现；计划需要用户审阅确认

## 15. 学习复盘

- 数据文件本身可以读取，不代表 Spark 能按预期解释路径；
- 空表头、空标签和特殊编码是必须在 Schema 和测试中显式处理的真实数据问题；
- 先定义数据契约和划分规则，再进入清洗和建模，可以避免把未来阶段的假设提前固化。
