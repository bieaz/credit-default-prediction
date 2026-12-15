# S2 清洗与 EDA 实验报告提纲

> 用途：指导阶段验收后的正式实验报告写作。<br>
> 原则：开发中留证据，开发完成后写报告。本文只整理已由证据支持的事实；正式报告不得把计划值、过程截图或未执行内容写成最终结果。<br>
> 证据入口：`reports/s2/evidence/README.md`

## 1. 题目与摘要

建议题目：

> 基于 Spark 的信用卡申请数据清洗与探索性分析：本地批处理与 YARN 分布式验证

摘要建议回答：

- 数据来源是什么，为什么必须先清洗和 EDA；
- 采用什么批处理架构和防泄漏边界；
- 清洗前后各有多少行，发现哪些异常；
- 四类 EDA 的主要观察是什么；
- 如何证明本地、MySQL/JDBC 和 YARN 链路真实可用；
- 结论只停留在“数据质量和关联模式”，不要写模型效果或因果结论。

可引用的核心数字：

```text
150000 原始行 -> 149391 清洗后行，移除 609 条重复副本
年龄异常 14 行
非正收入 1616 行
负循环授信利用率 0 行
特殊逾期编码 96/98 行 225 行
```

## 2. 实验背景与目标

写作问题：

1. 为什么信用违约预测需要先处理重复记录、缺失值、特殊编码和异常值？
2. 为什么 `cs-test.csv` 的全空标签不能用于监督 EDA 或调参？
3. 为什么 EDA 只能看训练集内部 `train` 分区？
4. 为什么清洗规则要能在未来流式阶段复用？

本阶段目标应限定为：

- 建立共享逐行清洗口径；
- 生成清洗后 Parquet；
- 生成 5 张 EDA 聚合表、4 张图；
- 验证 MySQL/JDBC；
- 在本地 `local[2]` 和 YARN 上运行同一份代码。

不要写入本报告：特征工程、模型训练、AUC、KS、Kafka 流式推理或 Dashboard。

## 3. 数据与 Schema

建议表格：

| 项目 | 内容 |
|---|---|
| 原始训练集 | 150000 行，SHA-256 `1bd46...24ac` |
| 无标签测试集 | 101503 行，SHA-256 `bab363...5b78` |
| 标签 | `SeriousDlqin2yrs`，0/1 |
| 主键/行号 | `row_id`，清洗后用于定位，不作为模型特征 |
| 内部划分 | 固定 `seed=42`、`xxhash64(row_id, seed)`、70/15/15 |
| S2 EDA 范围 | 仅 `dataset_split == "train"`，104610 行 |

必须说明：

- 显式 Schema 读取，不依赖类型推断；
- 字面量 `NA` 按 NULL 处理；
- `cs-test.csv` 仅计划作为后续无标签回放数据；
- EDA 不使用 validation 和内部 holdout test。

证据：`00-environment.txt`、`docs/data/credit-default-data.md`。

## 4. 数据清洗方法

建议按“规则—理由—实现—结果—限制”逐条写：

| 规则 | 实现 | 本次结果 | 报告解释 |
|---|---|---|---|
| 完全重复业务记录 | 排除 `row_id` 后按全部业务字段分组，保留最小 `row_id` | 移除 609 行，清洗后 149391 行 | 避免同一申请被重复计数 |
| 年龄 `<18` 或 `>100` | 保留原值并标记 `age_out_of_range` | 14 行 | 不凭主观规则静默删除或截断 |
| `MonthlyIncome <= 0` | 转 NULL 并标记 `invalid_monthly_income` | 1616 行 | 非正收入无法直接作为有效连续变量 |
| 循环授信利用率 `<0` | 转 NULL 并标记 `invalid_revolving_utilization` | 0 行 | 规则保留，但当前训练集无此类记录 |
| 逾期字段 `96/98` | 转 NULL 并标记 `has_special_past_due_code` | 225 行 | 特殊编码不能当作真实逾期次数 |
| `DebtRatio` / 利用率极端值 | S2 保留并统计，不硬截断 | 见列画像 | 截断阈值留给 S3 根据训练数据决定 |
| 缺失值 | S2 不填充 | - | 统一留给 S3 的 Spark ML `Imputer` |

报告必须说明批处理与未来流式的边界：

- 逐行 SQL 由 `build_cleaning_sql()` 复用；
- 全局去重只在批处理中执行；
- 不能把本批次全局去重逻辑直接等同于流式去重。

证据：`03-local-batch.log`、`reports/s2/eda_summary.json` 的 `column_profile`。

## 5. EDA 方法

每个结论按“问题—方法—结果—解释—限制”五步写，避免只贴图不解释。

### 5.1 利用率分桶

- 图：`reports/figures/s2/default_rate_by_utilization.png`
- 问题：利用率越高，违约率是否越高？
- 方法：固定桶 `negative_invalid`、`missing`、`zero`、`(0,0.3)`、`[0.3,0.6)`、`[0.6,0.9)`、`[0.9,1.0]`、`>1.0`。
- 可引用结果：`(0,0.3)` 为 2.1135%，`>1.0` 为 36.9952%。
- 限制：这是观察性关联；`>1.0` 可能是额度使用异常或数据质量问题，不能直接解释为因果。

### 5.2 年龄分桶

- 图：`reports/figures/s2/default_rate_by_age.png`
- 问题：不同年龄段的违约率是否存在差异？
- 方法：`<18`、18—25、26—35、36—45、46—55、56—65、66—100、`>100`、missing。
- 可引用结果：18—25 为 11.9335%，66—100 为 2.3762%。
- 限制：`>100` 只有 8 行，不能据此形成稳定结论。

### 5.3 逾期严重程度

- 图：`reports/figures/s2/default_rate_by_delinquency.png`
- 问题：历史逾期的次数/严重程度与违约率有什么关系？
- 方法：`special_code`、`all_missing`、`none`、1、2—3、4+。
- 可引用结果：`none` 为 2.7063%，`4+` 为 52.0198%；`special_code` 为 62.9139%，样本仅 151 行。
- 限制：`all_missing` 本次为 0 行；特殊编码组样本少，报告不得夸大。

### 5.4 收入状态

- 图：`reports/figures/s2/missing_income_analysis.png`
- 问题：非正收入、缺失收入和有效收入的违约率差异如何？
- 方法：`nonpositive`、`missing`、`valid`。
- 可引用结果：nonpositive 3.7071%，missing 5.7412%，valid 6.9456%。
- 限制：收入缺失不是随机缺失的证明；该结果不能直接作为填充策略效果评价。

## 6. 系统实现与数据流

建议画一条数据流：

```text
CSV
  -> 显式 Schema 读取
  -> 标签校验
  -> 批处理全局去重
  -> SQLTransformer 兼容逐行清洗
  -> 固定 70/15/15 内部划分
  -> Parquet
       -> train-only EDA 聚合
       -> JSON + 4 PNG
       -> MySQL JDBC 写入
       -> Spark JDBC 回读计数核对
```

需要写清的接口：

- `build_cleaning_sql()`：共享逐行清洗 SQL；
- `clean_applications()`：批处理标签校验、去重、清洗；
- `assign_dataset_split()`：稳定划分；
- `build_eda_tables()`：train-only 五张聚合表；
- `write_eda_outputs()`：JSON 和 PNG；
- `write_dataframe()`、`read_table()`：MySQL/JDBC；
- `jobs/batch_eda.py`：串联整个流程；
- `scripts/run_batch_eda.sh`：初始化 MySQL、校验 JDBC、打包源码、提交 Spark。

证据：`docs/dev-log/2026-12-14-S2-cleaning-eda.md` 的接口变更记录。

## 7. MySQL/JDBC 与本地/YARN 验证

建议结果表：

| 验证项 | 命令 | 结果 |
|---|---|---|
| 集群健康 | `bash scripts/cluster.sh status` | 五项 OK |
| 完整测试 | `.venv/bin/python -m pytest -q` | 64 passed，1 skipped |
| 本地批处理 | `bash scripts/run_batch_eda.sh configs/local.yaml` | 退出码 0，149391 行 |
| MySQL 表 | `SHOW TABLES` + 计数查询 | 5 张表，12/8/9/6/3 行 |
| JDBC 回读 | `RUN_MYSQL_INTEGRATION=1 ...` | 1 passed |
| YARN 运行 | `bash scripts/run_batch_eda.sh configs/yarn.yaml` | `FINISHED / SUCCEEDED` |
| HDFS 输出 | `hdfs dfs -ls .../cleaned/applications` | 200 part + 1 `_SUCCESS` |

YARN Application ID 本次为 `application_1797216724950_0002`，只能作为本次证据；重跑时 ID 会变化。MySQL 密码不得写入报告，截图只显示变量名或脱敏后的命令。

## 8. 真实问题与修复

建议按“现象—根因—修复—回归证据”写成小表：

| 问题 | 根因 | 修复 | 证据 |
|---|---|---|---|
| 运行脚本首次找不到配置/模块 | `PYTHONPATH` 设置晚于配置加载 | 在脚本入口提前导出项目源码路径 | `27-task7-pythonpath-red.log`、`28-task7-pythonpath-green.log` |
| YARN 客户端把源码 ZIP 根目录推成 `dist/` | Spark 客户端与 AppMaster 文件布局不同 | 增加 `CREDIT_DEFAULT_PROJECT_ROOT` 显式覆盖并传给 YARN | `30-task7-zip-root-red.log`、`31-task7-zip-root-green.log` |
| JDBC 集成测试出现 Python worker 版本不一致 | 测试独立创建 SparkSession 时回退到系统 Python | 将 `PYSPARK_PYTHON`、`PYSPARK_DRIVER_PYTHON` 和 Spark 两项配置固定为 `sys.executable` | `05-jdbc-readback.log`、`tests/integration/test_s2_mysql.py` |
| MySQL 脚本契约测试缺少占位文件 | `lib/jdbc/` 空目录未被 Git 保留 | 增加 `lib/jdbc/.gitkeep` | Task 5 重跑日志 |
| EDA 测试首轮逾期分桶计数错误 | 测试 fixture 把同一逾期次数复制到三个字段 | 修正 fixture，生产逻辑不变 | Task 2 GREEN 重跑日志 |

报告中只写真实发生的问题，不要把“预期可能发生的问题”写成已解决。

## 9. 验证证据与截图放置建议

正式报告至少引用：

1. 集群健康：`screenshots/01-cluster-status.png`
2. 清洗计数：`screenshots/02-cleaning-counts.png`
3. EDA 汇总：`screenshots/03-eda-summary.png`
4. 四张图预览：`screenshots/04-eda-figures.png`
5. MySQL 表：`screenshots/05-mysql-tables.png`
6. JDBC 回读：`screenshots/06-jdbc-readback.png`
7. YARN：`screenshots/07-yarn-application.png`
8. HDFS 输出：`screenshots/08-hdfs-output.png`
9. 测试：`screenshots/09-test-result.png`
10. 环境：`screenshots/10-environment.png`

截图说明必须写：

> 图中内容由已保存的真实命令日志和程序生成图表渲染为证据卡片；卡片明确标注 `LOG-RENDERED EVIDENCE CARD - not a live terminal screenshot`。原始文本日志是主要证据，截图用于报告阅读和定位。

如果课程要求现场终端截图，可按 `reports/s2/evidence/README.md` 第 8 节从零复现再人工截取；不能用占位图替代未执行的结果。

## 10. 局限、风险和 S3 入口

应写明的限制：

- S2 只做清洗和 EDA，不训练模型，不能给出违约预测性能；
- EDA 是 train 分区上的观察性分析，不证明因果；
- `>100`、`special_code` 等小样本桶的解释力有限；
- 不使用固定常量或训练统计量填补缺失，填补策略留给 S3 `Imputer`；
- 本次证据对应未提交 S2 候选工作树，授权提交后需记录新 commit SHA；
- MySQL 最小权限账号 `credit_app` 尚待后续工程增强；
- HDFS/YARN 是单节点伪分布式，不能直接外推到生产集群性能。

进入 S3 前至少需要：

- S2 经用户验收；
- 清洗后 Parquet schema 稳定；
- train/validation/test 防泄漏规则确认；
- 明确哪些特征进入 S3，`row_id` 与标签不能作为模型特征；
- 决定缺失值 `Imputer`、异常值截断和类别不平衡策略。

## 11. 可复现命令和不可逐字复现项

复现命令以 `reports/s2/evidence/README.md` 第 8 节为准。正式报告应区分：

- 可重复核对：输入哈希、行数、异常计数、表行数、图表计算逻辑、测试通过情况；
- 不可逐字重复：YARN Application ID、时间戳、临时目录、日志顺序、HDFS part 文件 UUID。

## 12. 结论写法模板

建议结论只写以下层次：

> 本阶段在真实 150000 行训练数据上建立了可复用的清洗规则，清洗后保留 149391 行并生成四类 EDA 结果。EDA 显示循环授信利用率、历史逾期严重程度等变量与违约率存在明显关联，但该结果是训练集内部分区的描述性观察，不能解释为因果关系。系统已通过完整测试、MySQL/JDBC 回读、本地批处理和 YARN 分布式运行验证。下一阶段将在此基础上进行特征工程和模型训练。

不要在 S2 报告中加入模型指标、线上延迟、流式吞吐或 Dashboard 效果。

## 13. AI 使用声明建议

可以在报告附录写：

> 本阶段 AI 协助完成了测试与实现草稿、命令编排、问题定位、证据整理和报告提纲；所有关键结果均由项目内实际命令生成，并由人工复核行数、测试输出、MySQL/JDBC 回读、YARN 状态、HDFS 产物和证据索引。阶段状态只能由用户验收后变更。

最后在验收时由人工确认：`reports/s2/evidence/README.md` 的检查项、所有截图可打开、无敏感信息、S2 状态仍为“待验收”。
