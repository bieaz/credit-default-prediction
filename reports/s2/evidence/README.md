# S2 清洗与 EDA 证据索引

> 开发阶段：S2 清洗与 EDA<br>
> 最终证据采集日期：2026-12-14<br>
> 状态：待验收<br>
> 主证据：本目录下的文本日志；截图用于报告展示，不替代原始日志。

## 1. 证据对应的代码状态

- 工作树：`/home/bieaz/credit-default-prediction/.worktrees/s2-cleaning-eda`
- 分支：`s2-cleaning-eda`
- 采集时 `HEAD`：`8c84b09a2a5bc89301ddcc8b3a80afaaea266a19`（`main` 基线）
- 采集时代码状态：S2 最终候选改动尚未提交，`git status --short` 已记录在 `00-environment.txt`
- 2026-12-15 实现提交：`cee59f24ae03c7a021d74122a62a2c3882b45e36`（`s2-cleaning-eda`）
- 2026-12-15 主线合并：已合并到 `main`，阶段状态继续保持“待验收”
- 源码/测试/脚本/配置指纹：`0a1e404499f6ca090407cd5d2f7fbf44e2678c1419903da2255252a399a7a7fe`
  - 计算范围：`src tests jobs scripts sql configs` 下非缓存文件，按路径排序后对 SHA-256 清单取 SHA-256。
- 说明：证据采集先于实现提交，因此 `00-environment.txt` 中的 `HEAD` 和 Git 状态保留采集时快照；2026-12-15 已在实现提交 `cee59f2` 复算指纹并确认与上述记录完全一致，且复跑完整测试、JDBC 集成测试、Shell 契约和 `git diff --check` 均通过。

## 2. 运行环境和配置

| 项目 | 本次环境 |
|---|---|
| OS | Ubuntu 25.10 x86_64 |
| Python | 3.11.18（`.venv`） |
| PySpark / Spark | 3.5.1 |
| pandas | 2.2.3 |
| Matplotlib | 3.9.2 |
| pytest | 8.3.5 |
| Java | OpenJDK 11.0.31 |
| Hadoop / YARN | 3.4.3，单节点 |
| MySQL | 8.4.10 |
| JDBC 驱动 | MySQL Connector/J 8.4.0 |
| 本地配置 | `configs/local.yaml`，`local[2]`，本地 Parquet |
| 分布式配置 | `configs/yarn.yaml`，Spark on YARN，HDFS Parquet |

完整环境输出见 `00-environment.txt`。

## 3. 输入数据和固定数字

| 输入 | 行数 | 大小 | SHA-256 |
|---|---:|---:|---|
| `data/raw/give-me-some-credit/cs-training.csv` | 150000 | 7564965 bytes | `1bd46da486a5708c58c7b01a034fae2a13b327f6f7b62ea7ba4fe3b5824b24ac` |
| `data/raw/give-me-some-credit/cs-test.csv` | 101503 | 4983329 bytes | `bab363a2a807218d32a51f5fc9668b8be7977795065edd386abc8546abaa5b78` |
| `lib/jdbc/mysql-connector-j-8.4.0.jar` | - | 2533399 bytes | `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5` |

`cs-test.csv` 标签全部为空，本次没有用于监督 EDA、训练或调参。S2 EDA 只消费训练集内部 `dataset_split == "train"` 分区；该分区共 104610 行。

固定清洗结果：

```text
raw_row_count=150000
cleaned_row_count=149391
removed_duplicate_count=609
age_out_of_range_count=14
invalid_monthly_income_count=1616
invalid_revolving_utilization_count=0
special_past_due_code_row_count=225
parquet_row_count=149391
figure_count=4
```

MySQL/JDBC 回读的行数：

```text
column_profile=12
default_rate_by_utilization=8
default_rate_by_age=9
default_rate_by_delinquency=6
missing_income_analysis=3
```

## 4. 文本证据清单

| 文件 | 采集内容 | 证明事项 |
|---|---|---|
| `00-environment.txt` | OS、Python/Spark/Java/Hadoop/MySQL 版本、输入哈希、配置和 Git 状态 | 运行环境与数据版本可追溯 |
| `01-cluster-status.txt` | `bash scripts/cluster.sh status` | HDFS、YARN、ZooKeeper、Kafka、MySQL 五项 OK |
| `02-tests.log` | `.venv/bin/python -m pytest -q` | 64 passed、1 skipped，退出码 0 |
| `03-local-batch.log` | `bash scripts/run_batch_eda.sh configs/local.yaml` | 本地清洗、Parquet、EDA、MySQL/JDBC 写入和回读完整成功 |
| `04-mysql-tables.txt` | MySQL CLI `SHOW TABLES` 与五张表计数 | MySQL 表真实存在，计数为 12/8/9/6/3 |
| `05-jdbc-readback.log` | `RUN_MYSQL_INTEGRATION=1 ... test_s2_mysql.py` | Spark JDBC 读取五张表并与本地 EDA 聚合计数一致 |
| `06-yarn-batch.log` | `bash scripts/run_batch_eda.sh configs/yarn.yaml` 与 YARN 状态 | YARN 作业 `application_1797216724950_0002` 为 `FINISHED/SUCCEEDED` |
| `07-hdfs-cleaned-files.txt` | `hdfs dfs -ls /data/give-me-some-credit/cleaned/applications` | HDFS 清洗目录有 200 个 Parquet part 文件和 1 个 `_SUCCESS` |
| `08-diff-check.txt` | Shell 测试、Shell 语法检查和 `git diff --check` | 脚本契约通过，差异格式无错误 |
| `01-task1-red.log` 至 `36-task7-yarn-batch.log` | Task 1—7 的 RED、GREEN、故障和修复过程日志 | 保留 TDD 与真实问题定位过程 |

## 5. 报告截图索引

当前执行环境没有 GUI 或 `DISPLAY`，因此不能生成窗口管理器中的“现场终端截图”。`scripts/render_s2_evidence.py` 从上述真实文本日志和真实生成图表渲染 10 张证据卡片；每张卡片都明确标注：

```text
LOG-RENDERED EVIDENCE CARD - not a live terminal screenshot
```

这些图片不是伪造运行结果，也不能替代文本日志。正式报告可以将它们作为“证据图”使用，并注明来源；若课程要求现场终端截图，可按下文第 8 节重新运行后人工截取。

| 图片 | 来源 | 报告中的证明事项 |
|---|---|---|
| `screenshots/01-cluster-status.png` | `01-cluster-status.txt` | 五项集群健康检查 OK |
| `screenshots/02-cleaning-counts.png` | `03-local-batch.log` | 清洗前后计数和异常标记数 |
| `screenshots/03-eda-summary.png` | `reports/s2/eda_summary.json` | 四类 EDA 聚合结果 |
| `screenshots/04-eda-figures.png` | `reports/figures/s2/*.png` | 四张真实 Matplotlib 图表的并排预览 |
| `screenshots/05-mysql-tables.png` | `04-mysql-tables.txt` | 五张 MySQL EDA 表及计数 |
| `screenshots/06-jdbc-readback.png` | `05-jdbc-readback.log` | Spark JDBC 回读测试通过 |
| `screenshots/07-yarn-application.png` | `06-yarn-batch.log` | YARN Application ID 与成功状态 |
| `screenshots/08-hdfs-output.png` | `07-hdfs-cleaned-files.txt` | HDFS Parquet 文件和 `_SUCCESS` |
| `screenshots/09-test-result.png` | `02-tests.log` | Python 测试通过数量 |
| `screenshots/10-environment.png` | `00-environment.txt` | 版本、数据和 Git 状态 |

重新生成证据卡片：

```bash
.venv/bin/python scripts/render_s2_evidence.py
```

## 6. 图表与业务问题

| 图表 | 业务问题 | 主要观察 |
|---|---|---|
| `default_rate_by_utilization.png` | 循环授信利用率与违约率是否呈单调关系？ | 本次 train 分区中，利用率从 `(0, 0.3)` 到 `> 1.0` 时违约率整体上升；`> 1.0` 桶为 36.9952%。 |
| `default_rate_by_age.png` | 不同年龄段的违约率是否存在差异？ | 18—25 岁桶为 11.9335%，随年龄段上升整体下降；`>100` 仅 8 行，不能据此推断稳定规律。 |
| `default_rate_by_delinquency.png` | 历史逾期严重程度与违约风险的关系是什么？ | `none` 桶为 2.7063%，`4+` 桶为 52.0198%；`special_code` 桶为 62.9139%，但仅 151 行。 |
| `missing_income_analysis.png` | 非正收入、缺失收入和有效收入的违约率有何差异？ | 有效收入 6.9456%，收入缺失 5.7412%，非正收入 3.7071%；该结果只描述关联，不表示因果。 |

空桶不绘制违约率，避免把“没有样本”误画成 0。完整数值和分桶顺序见 `reports/s2/eda_summary.json`。

## 7. 可复现与不可逐字复现的内容

可稳定复核：

- 输入 SHA-256 和行数；
- 清洗后 149391 行、去重 609 行及各类异常计数；
- 训练内部分区行数和 EDA 分桶计数；
- 五张 MySQL 表的结构与行数；
- 自动化测试通过数量和退出码；
- HDFS 产物存在，以及 `_SUCCESS` 标记。

每次运行可能变化：

- YARN Application ID、开始/结束时间和资源分配；
- Spark 临时目录和日志时间戳；
- HDFS part 文件名中的随机 UUID；
- 终端日志顺序和详细程度。

## 8. 从零复现实验

以下命令在项目工作树根目录执行。真实密码只从本地 `.env` 读取，禁止把 `.env` 内容写入日志或截图。

```bash
bash scripts/cluster.sh start
bash scripts/cluster.sh status

.venv/bin/python -m pytest -q
bash scripts/run_batch_eda.sh configs/local.yaml

set -a
source .env
set +a

MYSQL_PWD="$MYSQL_PASSWORD" mysql \
  -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" "$MYSQL_DATABASE" \
  -e "SHOW TABLES; SELECT 'eda_column_profile' AS table_name, COUNT(*) AS row_count FROM eda_column_profile UNION ALL SELECT 'eda_default_rate_by_utilization', COUNT(*) FROM eda_default_rate_by_utilization UNION ALL SELECT 'eda_default_rate_by_age', COUNT(*) FROM eda_default_rate_by_age UNION ALL SELECT 'eda_default_rate_by_delinquency', COUNT(*) FROM eda_default_rate_by_delinquency UNION ALL SELECT 'eda_missing_income_analysis', COUNT(*) FROM eda_missing_income_analysis;"

RUN_MYSQL_INTEGRATION=1 .venv/bin/python \
  -m pytest tests/integration/test_s2_mysql.py -q

hdfs dfs -mkdir -p /data/give-me-some-credit/raw
hdfs dfs -put -f data/raw/give-me-some-credit/cs-training.csv \
  /data/give-me-some-credit/raw/cs-training.csv
bash scripts/run_batch_eda.sh configs/yarn.yaml
hdfs dfs -ls /data/give-me-some-credit/cleaned/applications

.venv/bin/python scripts/render_s2_evidence.py
git diff --check
```

若需要真正的现场终端截图，应在桌面终端中重复上述命令，并只截取命令和关键输出；不要截取 `.env`、密码提示、token 或无关个人信息。

## 9. 安全边界和已知限制

- 不提交 `.env`、真实密码、原始 CSV、`.venv`、JDBC JAR 或 `.worktrees/`；
- `lib/jdbc/.gitkeep` 可以提交，JAR 由 `scripts/bootstrap_jdbc.sh` 下载并校验；
- MySQL 密码通过 `.env` 或进程环境传入，证据中只出现 `MYSQL_PWD` 变量名，不出现值；
- 当前 MySQL 账号是最小权限增强前的本地账号，`credit_app` 最小权限账号仍属于后续工程增强；
- S2 不实现缺失值填补、特征工程、模型训练或流式推理；
- 本证据采集于实现提交前；2026-12-15 已确认实现提交 `cee59f2` 的代码指纹与证据一致，并复跑关键验证。

## 10. 人工验收检查

- [ ] `02-tests.log` 显示 `64 passed, 1 skipped`；
- [ ] `03-local-batch.log` 和 `06-yarn-batch.log` 的固定计数一致；
- [ ] `04-mysql-tables.txt` 中五张 EDA 表均存在且计数正确；
- [ ] `05-jdbc-readback.log` 显示 JDBC 回读测试通过；
- [ ] `06-yarn-batch.log` 显示 `Final-State : SUCCEEDED`；
- [ ] `07-hdfs-cleaned-files.txt` 显示 200 个 part 文件和 1 个 `_SUCCESS`；
- [ ] 10 张 PNG 均存在且可打开；
- [ ] 文档、日志和图片中没有真实密码或 token；
- [ ] 用户确认后，才将 S2 状态从“待验收”改为“已完成”。
