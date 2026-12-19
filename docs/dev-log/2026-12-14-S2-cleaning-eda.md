# 2026-12-14 S2 清洗与 EDA

- 阶段：S2
- 状态：已完成（2026-12-15 用户验收；2026-12-19 同步状态）
- 文档状态：已冻结（2026-12-19 统一归档；仅允许带日期的更正）
- 阶段开始日期：2026-12-14
- 最后更新：2026-12-19（状态同步与路径更正）
- 关联计划：`docs/superpowers/plans/2026-12-14-S2-cleaning-eda.md`
- 唯一日志规则：本阶段只维护本文件；不得创建同阶段重复日志

## 1. 阶段目标与范围

本阶段建立信用卡申请数据的可复用清洗口径，生成清洗后 Parquet、EDA 聚合表、图表和 MySQL 表，并通过 Spark JDBC 和 YARN 完成真实验证。

本阶段包含：

- 共享清洗 SQL 与批处理清洗；
- 5 张 EDA 聚合表；
- 4 张 EDA PNG 与 JSON 汇总；
- MySQL 配置、JDBC 封装、建表和初始化；
- 本地与 YARN 批处理编排；
- 真实数据、真实 MySQL/JDBC 和 YARN 验收证据。

本阶段不包含：

- 特征工程、模型训练、模型保存或评估；
- Kafka、Structured Streaming、Watermark 或 Dashboard；
- FastAPI、MLflow、Airflow、Docker 或监控增强；
- 使用 `cs-test.csv` 进行监督式 EDA、训练或调参。

## 2. 阶段输入与输出

输入：

- S1 已验收的显式 Schema、读取器、画像和稳定划分接口；
- 真实训练集 150000 行；
- `configs/local.yaml` 和 `configs/yarn.yaml`；
- 本地 MySQL 和 HDFS/YARN 集群。

计划输出：

- `data/cleaned/applications`（本地）或 HDFS 清洗 Parquet；
- 5 张 EDA 聚合表；
- `reports/s2/eda_summary.json`；
- `reports/figures/s2/` 下 4 张 PNG；
- MySQL 5 张 EDA 表；
- `reports/s2/evidence/` 证据和三份本地/YARN 运行日志；
- 本开发日志、S2 报告提纲和更新后的项目状态。

## 3. 阶段边界与关键规则

- 清洗逐行 SQL 必须能被 `SQLTransformer` 执行，并保留原始 12 列后接 4 个异常标记；
- 批处理去重排除 `row_id`，按业务字段识别重复并保留最小 `row_id`；
- 90 天逾期字段的 `96/98` 只映射为 NULL，不自行发明数值；
- 年龄异常保留原值并标记；非正收入转 NULL 并标记；负循环授信利用率转 NULL 并标记；
- `DebtRatio` 和信用卡利用率极端值本阶段保留，不硬截断；
- EDA 只使用 `dataset_split == "train"`；
- MySQL 密码只从本地 `.env` 或环境变量读取，不写入日志、截图或 Git；
- JDBC 写入后必须通过 Spark JDBC 重新读取并核对计数，不能只凭 MySQL CLI 证明。

## 4. 开发方式与 AI 声明

本阶段按已审阅计划的 Task 顺序执行，采用 TDD：先写失败测试并记录 RED，再写最小实现并记录 GREEN。AI 协助代码、测试、文档和命令执行；人工需要审阅结果、运行验收命令并确认阶段验收。任何提交都必须先报告拟提交文件、提交信息和验证结果，并取得当次明确授权。

## 5. 工作记录

### 2026-12-14：S2 启动与基线

- 从 `main` 创建隔离工作树 `.worktrees/s2-cleaning-eda`，分支 `s2-cleaning-eda`；
- 读取 `docs/PROJECT_STATE.md`、S2 计划、实验报告指南和 S1 接口；
- 本地工作树基线测试：`22 passed in 26.50s`；
- 因原始数据被 `.gitignore` 排除，隔离工作树通过符号链接复用主工作树的训练集、测试集和 `.env`，不复制、不提交原始数据或密码；
- 下一步执行 Task 1：共享清洗 SQL 与批处理清洗。

### 2026-12-14：Task 1 共享清洗规则完成

- 先编写 `tests/test_cleaning.py` 并运行 RED；失败原因是 `credit_default.cleaning` 尚不存在，符合预期；
- 实现 `credit_default.cleaning`，包括共享逐行 SQL、标签校验、批处理去重和清洗汇总；
- Task 1 定向测试：`9 passed in 22.05s`；
- 完整测试套件：`31 passed in 36.59s`；
- Evidence：`reports/s2/evidence/01-task1-red.log`、`reports/s2/evidence/02-task1-green.log`、`reports/s2/evidence/03-task1-full-suite.log`。

### 2026-12-14：Task 2 EDA 聚合完成

- 先编写 `tests/test_eda.py` 并确认 RED（`credit_default.eda` 不存在）；
- 实现 `EDA_TABLE_NAMES`、固定分桶、train-only 过滤、违约率和原始字段画像；
- 首轮 GREEN 暴露测试 fixture 把同一逾期次数复制到三个字段，导致分桶放大；修正 fixture 后生产逻辑未改；
- Task 2 定向测试：`8 passed in 23.56s`；完整测试套件：`39 passed in 43.74s`；
- Evidence：`reports/s2/evidence/04-task2-red.log`、`05-task2-green.log`、`06-task2-green-rerun.log`、`07-task2-full-suite.log`。

### 2026-12-14：Task 3 EDA 输出完成

- 实现 `credit_default.eda_reporting.write_eda_outputs()`，将聚合表转换为固定形状 JSON 和 4 张 PNG；
- 图表使用非交互式 Matplotlib 后端，空分桶不绘制伪造的违约率；
- 定向测试通过：`2 passed in 30.11s`；
- Evidence：`reports/s2/evidence/08-task3-red.log`、`09-task3-matplotlib-install.log`、`10-task3-green.log`。

### 2026-12-14：Task 4 MySQL/JDBC 接口完成

- 在配置层增加 `MySQLConfig`、`mysql_environ()` 和密码隐藏的 `repr`；
- 在 `mysql_io.py` 增加表名校验、JDBC URL、DataFrame 写入和 JDBC 读取；
- 定向测试通过：`20 passed in 6.22s`；
- Evidence：`reports/s2/evidence/11-task4-red.log`、`12-task4-green.log`。

### 2026-12-14：Task 5 MySQL 建表与运行脚本完成

- 创建 `sql/schema.sql` 的 5 张 EDA 表及主键，创建 `scripts/init_mysql.sh` 和 `scripts/bootstrap_jdbc.sh`；
- JDBC 驱动固定为 `com.mysql:mysql-connector-j:8.4.0`，下载后 SHA-256 为 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`；
- Shell 契约测试首次因缺少 `lib/jdbc/.gitkeep` 失败，补齐占位文件后重跑通过；
- 实际初始化输出：`MySQL 数据库 credit_default 和 5 张 EDA 表已就绪`；
- Evidence：`reports/s2/evidence/13-task5-red.log` 至 `17-task5-bootstrap-jdbc.log`。

### 2026-12-14：Task 6 批处理编排完成

- 创建 `jobs/batch_eda.py`、源码打包脚本和本地/YARN 运行脚本；
- 批处理串联读取、清洗、划分、Parquet、EDA、MySQL/JDBC 写入和回读计数核对；
- 测试替身初始化缺陷 `written_modes=[]` 修正为 `{}`，生产逻辑不变；
- Task 6 定向测试：`5 passed in 43.03s`；当时完整套件：`61 passed in 76.09s`；
- Shell 语法、源码包和帮助输出检查通过；
- Evidence：`reports/s2/evidence/18-task6-red.log` 至 `21-task6-shell-and-package.log`。

### 2026-12-14：Task 7 真实数据与集群验证完成

- 新增真实训练集清洗/划分/EDA 集成测试和 Spark JDBC 回读测试；初始运行 `1 passed, 1 skipped`，跳过项是未显式启用的 MySQL 集成测试；完整套件为 `62 passed, 1 skipped`；
- 运行脚本首次暴露 `PYTHONPATH` 设置晚于配置加载的问题，先记录 RED 后修复，回归测试通过；
- 源码 ZIP 客户端首次把配置根目录推算为 `dist/`，新增 `CREDIT_DEFAULT_PROJECT_ROOT` 覆盖机制并在 `spark-submit` 中传入，RED/GREEN 均留证；
- 本地批处理成功：原始 150000 行、清洗后 149391 行、去重 609 行、年龄标记 14 行、非正收入标记 1616 行、负利用率标记 0 行、特殊逾期标记 225 行；
- MySQL CLI 辅助回读：`column_profile=12`、`default_rate_by_age=9`、`default_rate_by_delinquency=6`、`default_rate_by_utilization=8`、`missing_income_analysis=3`；Spark JDBC 回读测试 `1 passed in 20.78s`；
- YARN 批处理退出码 0，Application ID 为 `application_1797216724950_0001`；HDFS 训练集上传成功，清洗目录已有 200 个 Parquet part 文件和 `_SUCCESS`；
- Evidence：`reports/s2/evidence/22-task7-cluster-status.log` 至 `36-task7-yarn-batch.log`。

### 2026-12-14：Task 8 最终证据与报告交接完成

- 按当时的实验报告写作规范（文件已删除）建立 `reports/s2/evidence/README.md`，索引环境、输入哈希、固定计数、文本证据、截图来源、复现命令和已知限制；
- 在最终候选代码上从零重跑集群健康、完整测试、本地批处理、MySQL CLI、Spark JDBC 回读、HDFS 上传和 YARN 批处理；最终 YARN Application ID 为 `application_1797216724950_0002`，状态 `FINISHED / SUCCEEDED`；
- 最终测试：`.venv/bin/python -m pytest -q` → `64 passed, 1 skipped, 122 warnings in 81.13s`，退出码 0；跳过项为未设置 `RUN_MYSQL_INTEGRATION=1` 的普通测试运行；
- JDBC 首次独立运行暴露 `Python in worker has different version (3, 13) than driver (3, 11)`；根因是测试自建 SparkSession 时回退到系统 Python。已在 `tests/integration/test_s2_mysql.py` 固定 `PYSPARK_PYTHON`、`PYSPARK_DRIVER_PYTHON`、`spark.pyspark.python` 和 `spark.pyspark.driver.python` 为 `sys.executable`，随后 JDBC 测试 `1 passed in 25.90s`；
- 当前环境无 GUI 和 `DISPLAY`，无法生成现场终端截图；新增 `scripts/render_s2_evidence.py`，仅从已保存真实日志和程序生成 PNG 渲染 10 张证据卡片，卡片明确标注 `LOG-RENDERED EVIDENCE CARD - not a live terminal screenshot`；`04-eda-figures.png` 直接合成 4 张真实 EDA PNG；
- 首轮证据卡片中文字体显示为方框，改用系统 `Noto Sans CJK` 字体后重新生成全部 10 张 PNG 并人工抽查；
- 创建 `reports/s2/experiment-report-outline.md`，按“问题—方法—结果—解释—限制”组织正式报告，区分固定可复现数字和 YARN ID、时间戳、临时目录等不可逐字复现项；
- 最终证据：`reports/s2/evidence/00-environment.txt` 至 `08-diff-check.txt`、`screenshots/01-cluster-status.png` 至 `10-environment.png`、`reports/s2/experiment-report-outline.md`。

### 2026-12-14：S2 完整性复核

- 回答“是否只完成 Task 1”时重新核对计划，Task 1—8 的所有 Step 均为 `[x]`，无剩余实现任务；
- 重新运行完整测试：`.venv/bin/python -m pytest -q` → `64 passed, 1 skipped, 122 warnings in 99.43s`，退出码 0；跳过项仍是未设置 `RUN_MYSQL_INTEGRATION=1` 的普通测试运行；
- 重新运行 Shell 检查：`bash tests/test_cluster_script.sh`、`bash tests/test_mysql_scripts.sh`、`bash -n scripts/*.sh` → 全部退出码 0；
- 重新运行集群健康检查：HDFS、YARN、ZooKeeper、Kafka、MySQL 五项 `[OK]`；
- 复核证据：10 张 PNG 均存在且为 `1800 x 1200`，必需文本证据和报告提纲均非空，`git diff --check` 退出码 0；
- 结论：S2 实现与验证已完成，当前只因尚未获得用户明确验收而保持“待验收”，并非只完成 Task 1。

### 2026-12-15：集群启动与状态复核

- 在项目根目录执行 `bash scripts/cluster.sh start`，按 HDFS → YARN → ZooKeeper → Kafka → MySQL 顺序启动并等待就绪；
- HDFS、YARN、ZooKeeper、MySQL 首次检查即就绪；Kafka 第 1 次启动 60 秒内未就绪，第 2 次重试后成功，属于启动等待窗口问题而非代码改动；
- 执行 `bash scripts/cluster.sh status` → HDFS、YARN、ZooKeeper、Kafka、MySQL 五项全部 `[OK]`，退出码 0；
- 本次会话未修改 S2 代码或计划，未推进 S3，未执行 Git 提交或合并；S2 状态继续保持“待验收”。

### 2026-12-15：提交授权与项目约束

- 用户在本会话明确授权本次 S2 提交；本次提交范围为完整 S2 候选改动，提交到 `s2-cleaning-eda`，不包含合并 `main`；
- 按用户要求将 Git 提交授权约束写入 `AGENTS.md`：未经用户在当前对话中的明确批准，AI 不得执行 `git commit`；每次授权只适用于用户当次批准的特定提交；
- 同步保留“开发中留证据，开发完成后写报告”的项目约束；
- S2 阶段状态仍为“待验收”，代码提交不等于阶段验收，也不自动合并 `main`。

### 2026-12-15：全部分支审计、复验与主线合并准备

- 检查全部本地分支与工作树：`main` 位于 `5259031`，只新增 S2 计划/指南等文档；`s1-data-schema` 位于 `a77c1a0`，已在 `main` 历史中，且工作树只有过期的未提交 S1 收尾文档改动；`s2-cleaning-eda` 位于 `cee59f2`，包含完整 S2 实现、测试和证据且工作树干净；
- 结论：`s2-cleaning-eda` 是唯一完整满足 S2 验收标准的分支，选择该分支合并到 `main`；不修改或丢弃 `s1-data-schema` 工作树中的未提交内容；
- 在实现提交 `cee59f2` 上独立复验：完整 pytest `64 passed, 1 skipped, 122 warnings in 115.01s`；MySQL/JDBC 集成测试 `1 passed in 25.17s`；集群健康五项 `[OK]`；Shell 契约和 `bash -n` 通过；`git diff --check` 退出码 0；
- 复算源码/测试/脚本/配置指纹为 `0a1e404499f6ca090407cd5d2f7fbf44e2678c1419903da2255252a399a7a7fe`，与 `reports/s2/evidence/README.md` 记录完全一致；
- 合入 `main` 时仅发生 3 个文档冲突：`docs/PROJECT_STATE.md`、`docs/superpowers/plans/2026-12-14-S2-cleaning-eda.md`、`docs/superpowers/plans/INDEX.md`；均采用已完成 S2 的分支版本，无代码冲突；
- 合并后的项目状态保持“待验收”，只有用户明确验收后才能改为“已完成”并冻结本日志；本轮不提前开始 S3。

## 6. 接口变更记录

### Task 1：共享清洗接口

| 项目 | Before | After |
|---|---|---|
| 逐行清洗 | S1 只有只读质量画像，无清洗转换接口 | `build_cleaning_sql() -> str` 生成以 `FROM __THIS__` 结尾的单个 `SELECT` |
| 批处理清洗 | 重复行和异常编码的去留未决定 | `clean_applications(df, *, require_label) -> DataFrame` 校验标签、去重后应用清洗 SQL |
| 清洗标记 | 无固定异常标记字段 | `age_out_of_range`、`invalid_monthly_income`、`invalid_revolving_utilization`、`has_special_past_due_code` |
| 清洗统计 | 无固定汇总接口 | `summarize_cleaning(raw_df, cleaned_df) -> dict[str, object]` 返回固定键计数 |

- Affected modules：`src/credit_default/cleaning.py`、`tests/test_cleaning.py`；消费 S1 的 `schemas.py` 和 `quality.py` 常量。
- Compatibility handling：清洗 SQL 可由 `SQLTransformer` 直接执行；输出固定为 12 个原始字段后接 4 个标记字段；不修改 S1 Schema、读取器或划分接口。
- Verification：定向测试覆盖 SQLTransformer 兼容、业务字段去重、标签规则、异常值映射/标记、合法极端值保留及汇总固定键；完整测试套件通过。

Ruling：批处理函数内的“业务字段全量去重”只属于批处理边界。未来流式任务只复用 `build_cleaning_sql()` 的逐行规则，不能直接复用依赖全量窗口的去重逻辑；若未来需要流式去重，应另做有界状态设计。代价是本阶段不会产生流式去重实现，但避免把无界窗口错误地引入后续阶段。

### Task 2：EDA 聚合接口

| 项目 | Before | After |
|---|---|---|
| EDA 聚合 | 无 | `build_eda_tables(df) -> dict[str, DataFrame]` |
| MySQL 逻辑映射 | 无 | `EDA_TABLE_NAMES` 固定 5 张业务表名 |
| 数据边界 | S1 划分尚未接入分析 | 仅消费 `dataset_split == "train"`，缺少划分列即报错 |

- Affected modules：`src/credit_default/eda.py`、`tests/test_eda.py`。
- Compatibility handling：4 张比率表统一为 `bucket_order, bucket, row_count, default_count, default_rate`；空分桶保留且比率为 NULL。
- Verification：固定分桶顺序、train-only、label=1 计数、8 位违约率、列画像字段和缺划分报错均通过定向测试。

### Task 3：EDA 输出接口

| 项目 | Before | After |
|---|---|---|
| EDA 结果持久化 | 只有 DataFrame 聚合，无报告产物 | `write_eda_outputs(tables, figure_dir, summary_path) -> None` |
| 图表格式 | 无 | 4 张固定英文标题 PNG，供报告直接引用 |
| 机器可读汇总 | 无 | 固定形状 `reports/s2/eda_summary.json`，包含 figures 和 5 张表 |

- Affected modules：`src/credit_default/eda_reporting.py`、`tests/test_eda_reporting.py`。
- Compatibility handling：不改变 EDA DataFrame 列名和分桶顺序；只消费已有聚合表。

### Task 4：MySQL 与 JDBC 接口

| 项目 | Before | After |
|---|---|---|
| 配置 | `AppConfig` 没有 MySQL 字段 | `MySQLConfig` 与 `AppConfig.mysql`；`mysql_environ()` 仅抽取 `MYSQL_*` |
| JDBC 写入 | 无 | `write_dataframe(df, table_name, mode, config)`，表名白名单校验 |
| JDBC 读取 | 无 | `read_table(spark, table_name, config)` |
| 密码保护 | 密码不在配置模型内 | 密码 `field(repr=False)`，不会出现在 `repr`、日志或 YAML |

- Affected modules：`src/credit_default/config.py`、`src/credit_default/mysql_io.py`、`tests/test_config.py`、`tests/test_mysql_io.py`。
- Compatibility handling：S1 配置字段和 `load_config()` 调用方式保持不变；没有 `mysql` 段的旧配置使用非秘密默认值。

### Task 5—6：建表、批处理与运行接口

| 项目 | Before | After |
|---|---|---|
| MySQL 建表 | 无 | `sql/schema.sql` 与 `scripts/init_mysql.sh` |
| JDBC 驱动 | 无固定版本 | `scripts/bootstrap_jdbc.sh` 固定 8.4.0 并校验 SHA-256 |
| 批处理入口 | 无 | `jobs/batch_eda.py:run_batch()` 与 `scripts/run_batch_eda.sh` |
| YARN 源码包 | 无 | `scripts/package_src.sh` 生成顶层 `credit_default` 包 ZIP |

- Affected modules：`sql/schema.sql`、`scripts/*.sh`、`jobs/batch_eda.py`、相关测试。
- Compatibility handling：本地和 YARN 共用同一批处理函数；切换配置只改变 Spark master、数据路径和输入 URI，不改变业务代码。

### Task 7：源码 ZIP 根目录覆盖

| 项目 | Before | After |
|---|---|---|
| 项目根目录 | 只能从 ZIP 内 `config.py` 的父目录推断 | `CREDIT_DEFAULT_PROJECT_ROOT` 可显式覆盖 |
| 运行脚本 | ZIP 客户端可能把 `dist/` 当项目根目录 | `run_batch_eda.sh` 显式传入真实根目录，并传给 YARN App Master/Executor |

- Affected modules：`src/credit_default/config.py`、`scripts/run_batch_eda.sh`、`tests/test_config.py`。
- Compatibility handling：未设置覆盖变量时保留原有 `Path(__file__).resolve().parents[2]` 行为；普通源码运行不受影响。
- Verification：ZIP 根目录 RED 日志显示 `dist/configs/local.yaml` 路径错误，GREEN 回归测试通过；YARN 真实运行成功。

## 7. 验证证据

### Task 1

- RED：`.venv/bin/python -m pytest tests/test_cleaning.py -q` → 退出码 2，`ModuleNotFoundError: No module named 'credit_default.cleaning'`；日志：`reports/s2/evidence/01-task1-red.log`。
- GREEN：`.venv/bin/python -m pytest tests/test_cleaning.py -q` → `9 passed in 22.05s`，退出码 0；日志：`reports/s2/evidence/02-task1-green.log`。
- Full suite：`.venv/bin/python -m pytest -q` → `31 passed in 36.59s`，退出码 0；日志：`reports/s2/evidence/03-task1-full-suite.log`。

### Task 2

- RED：`.venv/bin/python -m pytest tests/test_eda.py -q` → 退出码 2，`ModuleNotFoundError: No module named 'credit_default.eda'`。
- Initial GREEN：7 passed、1 failed；失败来自测试 fixture 对逾期字段的错误构造，修正后通过。
- GREEN rerun：`8 passed in 23.56s`；Full suite：`39 passed in 43.74s`。

### Task 3—7

- Task 3 定向：`.venv/bin/python -m pytest tests/test_eda_reporting.py -q` → `2 passed in 30.11s`；日志 `reports/s2/evidence/10-task3-green.log`。
- Task 4 定向：配置、MySQL/JDBC 相关测试 → `20 passed in 6.22s`；日志 `reports/s2/evidence/12-task4-green.log`。
- Task 5 Shell：`bash tests/test_mysql_scripts.sh` → 首次缺少 `lib/jdbc/.gitkeep` 后修复，重跑 `[PASS] MySQL schema and bootstrap script contract`。
- Task 6 定向：`.venv/bin/python -m pytest tests/test_batch_eda.py -q` → `5 passed in 43.03s`；完整套件 `61 passed in 76.09s`。
- Task 7 真实数据：初始 `1 passed, 1 skipped`；修复后完整套件 `62 passed, 1 skipped`。
- Spark JDBC：`RUN_MYSQL_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_s2_mysql.py -q` → `1 passed in 20.78s`，退出码 0。
- 最终回归（文档整理前）：`.venv/bin/python -m pytest -q` → `64 passed, 1 skipped, 122 warnings in 82.54s`；Shell 基线 `[PASS]`；`git diff --check` 退出码 0。

## 8. 真实运行摘要

### 本地模式

命令：`bash scripts/run_batch_eda.sh configs/local.yaml`

关键输出：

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
mysql_readback_counts={"column_profile": 12, "default_rate_by_age": 9, "default_rate_by_delinquency": 6, "default_rate_by_utilization": 8, "missing_income_analysis": 3}
```

### YARN 模式

命令：`bash scripts/run_batch_eda.sh configs/yarn.yaml`

- 退出码：0；
- Task 7 中间运行的 Application ID：`application_1797216724950_0001`；Task 8 最终证据运行的 Application ID：`application_1797216724950_0002`；
- 关键行数：`raw_row_count=150000`、`cleaned_row_count=149391`、`parquet_row_count=149391`、`figure_count=4`；
- MySQL 回读计数与本地模式一致；
- HDFS 清洗输出：`/data/give-me-some-credit/cleaned/applications`，200 个 Parquet part 文件加 `_SUCCESS`。

完整日志：`reports/s2/evidence/32-task7-local-batch-rerun.log`、`33-task7-mysql-tables.log`、`34-task7-jdbc-readback.log`、`35-task7-hdfs-upload.log`、`36-task7-yarn-batch.log`。

## 9. 风险与未决问题

- Task 1—8 已实现并完成真实验证；当前状态为“待验收”，只有用户明确验收后才能改为“已完成”并冻结日志；
- MySQL `credit_app` 最小权限账号是后续工程增强，当前使用 `.env` 配置的本地账号；不把密码写入任何可提交文件；
- YARN Application ID、运行时间、临时目录和日志时间戳只作为本次证据，不可能逐字复现；
- 原始数据和 JDBC JAR 不提交 Git；`.venv` 也不提交；
- 证据在 S2 实现提交前采集；2026-12-15 已确认实现提交 `cee59f2` 的源码/测试/脚本/配置指纹与证据一致，`00-environment.txt` 保留原始采集快照不改写；
- 10 张 PNG 是日志渲染证据卡片，不是现场 GUI 截图；若课程模板强制要求现场终端截图，应按 `reports/s2/evidence/README.md` 重新运行后人工采集。

## 10. AI 协助与人工验证

- AI 协助：按计划完成代码与测试草稿、Spark/MySQL/JDBC/YARN 运行编排、失败定位与修复、证据渲染、证据索引和报告提纲；
- AI 实际执行：RED/GREEN 测试、完整 pytest、壳脚本检查、真实本地批处理、MySQL 计数查询、Spark JDBC 回读、HDFS 上传、YARN 提交与状态查询、`git diff --check`；
- 人工验证：用户需打开 `reports/s2/evidence/README.md`，核对固定计数、5 张 MySQL 表、JDBC 测试、YARN 成功状态、HDFS 文件数、10 张 PNG 和敏感信息边界；
- 阶段验收：由用户在审阅上述证据后明确确认；AI 不自行将状态改为“已完成”，也不在未获当次授权时执行 Git 提交或合并。

## 11. 明确标注的更正（2026-12-19）

- S2 已于 2026-12-15 经用户明确验收完成，头部状态同步为“已完成”，实现提交为 `cee59f2`；
- `reports/s2/evidence/` 已按用户要求删除，历史正文中的旧证据路径不再可访问；过程事实以本日志、`docs/BACKLOG.md` 的现行说明和当前阶段产物为准；
- 原独立学习记录与报告规范目录已删除，相关旧说明不再作为活动入口。
