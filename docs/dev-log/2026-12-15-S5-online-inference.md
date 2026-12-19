# S5 在线推理开发日志

> 状态：已完成  
> 文档状态：已冻结（2026-12-19 统一归档；仅允许带日期的更正）
> 阶段：S5 在线推理  
> 启动日期：2026-12-15  
> 开发基线：`main` 分支 `HEAD=4c93edf`（`S4 模拟流与 Kafka`）  
> 计划：`docs/superpowers/plans/2026-12-15-S5-online-inference.md`  
> 实验报告提纲：`reports/s5/experiment-report-outline.md`

## 启动核对与范围

- 用户于 2026-12-15 明确验收 S4，并指示“接下来开发 s5”；
- 已阅读 `AGENTS.md`、`docs/PROJECT_STATE.md`、`docs/dev-log/INDEX.md`、S4 唯一开发日志、总体设计、S5 计划以及现有配置、Schema、模型产物、MySQL、Kafka 和入口代码；
- 本阶段只实现计划中的 S5 在线推理：加载 S3 完整 `PipelineModel`、解析 Kafka 原始 `s4-v1` 消息、逐条预测、幂等写 MySQL、发布 prediction topic、验证批流一致与 checkpoint 恢复；
- 不实现 S6 Watermark 与窗口聚合、S7 图表、FastAPI、MLflow、Airflow、Docker 或其他范围外增强；
- 采用 TDD：每个任务先写失败测试并观察 RED，再做最小实现至 GREEN，最后记录实际命令、退出码和计数；
- 工作区决策：继续在当前 `main` 工作区实施，S5 计划与计划索引变更已在当前工作区，未新建 worktree；不触碰既有 `.worktrees/s1-data-schema` 与 `.worktrees/s2-cleaning-eda`；
- Git 决策：当前未获得用户在本对话中的提交授权，不执行 `git commit`；无 remote，不推送或合并。

## 任务进度

- [x] Task 1：流式配置、模型加载与预测契约
- [x] Task 2：MySQL 预测表与幂等写入
- [x] Task 3：Kafka 解码、微批编排与批流一致性
- [x] Task 4：流式应用入口与运行脚本
- [x] Task 5：真实集成、checkpoint 恢复与阶段文档

## 接口变更记录

| 接口名称 | Before | After | 影响模块 | 兼容性处理 | 验证方式 |
| --- | --- | --- | --- | --- | --- |
| `StreamingConfig` | 无 | 冻结配置对象：`checkpoint_path`、`trigger_interval_seconds`、`starting_offsets`，构造时校验路径、正整数和 offset 枚举 | `credit_default.config`、`configs/*.yaml`、流式入口 | 旧 YAML 缺省 `streaming` 时使用默认值 | `tests/test_config.py` 向后兼容、YAML 与非法值用例 |
| `AppConfig.streaming` | `AppConfig` 无流式节 | 带默认工厂的 `StreamingConfig` 字段 | `credit_default.config` 及 `AppConfig` 调用方 | 不要求现有 `AppConfig` 构造调用传入新字段 | 同上 |
| `LoadedPredictionModel` | 无 | 冻结对象，保存完整 `PipelineModel`、模型版本、阈值与特征列 | `credit_default.prediction`、后续流任务 | 新接口，不修改 S3 模型产物格式 | `tests/test_prediction.py` |
| `load_prediction_model(model_dir, expected_model_version=None)` | 无 | 校验 metadata 后只调用 `PipelineModel.load()`，禁止 fitting/读取训练数据 | `credit_default.prediction` | 直接兼容 S3 `pipeline_model` + `metadata.json` 产物 | 模型加载、元数据泄漏/缺失/阈值用例 |
| `predict_dataframe(input_df, model, *, prediction_time)` | 无 | 完整调用保存的 Pipeline，校验概率向量并输出严格 9 列 `PREDICTION_MESSAGE_SCHEMA`；恢复流元数据，使用 metadata 阈值与风险带 | `credit_default.prediction`、后续微批编排 | 输入批次要求含内部唯一 `row_id` 与信封/特征列；不向后泄漏标签和调试列 | 边界阈值、null 特征、标签覆盖、非法概率和 schema 用例 |
| `write_stream_predictions(batch_df, config)` | 无 | 严格校验 9 列；按 `(application_id, model_version)` 确定性去重后覆盖 stage，再经项目 JDBC 驱动执行 `INSERT IGNORE`，返回 MySQL 实际新增行数 | `credit_default.mysql_io`、流式微批编排 | 新接口；不增加 Python MySQL 依赖，不修改 S2/S3 既有表 | `tests/test_mysql_io.py` schema、去重、SQL 与 JDBC helper 用例 |
| `stream_predictions` / `stream_predictions_stage` | 无 | 预测表含 9 列且主键为 `(application_id, model_version)`；stage 表同 9 列且无主键/唯一键 | `sql/schema.sql`、`scripts/init_mysql.sh`、MySQL 集成 | 新表由幂等 `CREATE TABLE IF NOT EXISTS` 创建，既有 6 表不变 | DDL 契约测试、`tests/test_mysql_scripts.sh` |
| `decode_raw_messages(kafka_df)` | 无 | 要求 Kafka `value/topic/partition/offset` 列；按 `RAW_MESSAGE_SCHEMA` 显式解码，生成 `topic:partition:offset` 的 `row_id`，输出 `row_id/topic/partition/offset`、原始消息字段及 `is_valid`；畸形 JSON、空值、错误版本、缺失或非法信封字段标 `is_valid=false`，特征 null 仍有效 | `credit_default.streaming_io`、微批编排 | 新接口；无效记录保留供计数，不丢弃字段 | `tests/test_streaming_io.py` JSON、信封、时间与特征 null 用例 |
| `BatchSummary` | 无 | 冻结摘要：`batch_id`、`input_count`、`valid_count`、`invalid_count`、`mysql_inserted_count`、`kafka_published_count`、`prediction_time` | `credit_default.streaming_io`、流式应用 | 新接口；供运行日志输出，不包含特征值 | `tests/test_streaming_io.py` 微批摘要与空批次用例 |
| `process_micro_batch(batch_df, batch_id, *, model, config, write_mysql, publish_predictions)` | 无 | driver 每批生成一次 aware `prediction_time`；解码后仅对有效记录调用 `predict_dataframe()`，先写 MySQL、成功后再发布 Kafka；空/无有效批次不调用外部写入；校验 MySQL 新增数范围与 Kafka 发布数等于有效数 | `credit_default.streaming_io`、流式应用 `foreachBatch` | 新接口；外部写入失败向上抛出，避免提交 checkpoint | `tests/test_streaming_io.py` 顺序、计数、失败传播与批流一致用例 |
| `build_prediction_kafka_records()` / `publish_prediction_messages()` | 无 | 要求输入严格等于 9 列预测契约；记录含 `topic/key/value`，key 为 UTF-8 `application_id`、value 为固定顺序 9 字段 JSON；发布到 `kafka.prediction_topic` 并返回发布条数 | `credit_default.streaming_io`、prediction topic | 新接口；不添加额外字段，0 条不写 Kafka | `tests/test_streaming_io.py` key、payload 字段顺序与空批次用例 |
| `jobs/streaming_app.py` CLI | 无 | 提供 `--config`、`--checkpoint-path`、`--starting-offsets earliest\|latest`、`--once`；启动前校验配置/checkpoint/offset 并只加载一次模型，再创建 SparkSession、读取 Kafka、`foreachBatch` 调用 `process_micro_batch()`、写 `checkpointLocation`，并在 `--once` 时使用 `availableNow`、否则使用 `processingTime` | 流式应用入口、local/YARN 运行 | 新入口；默认读取 `configs/local.yaml`，不修改配置或模型产物格式 | `tests/test_streaming_app.py` 参数、触发、调用顺序、输出、资源清理与密码脱敏用例 |
| `scripts/run_stream.sh` | 无 | 支持 `--help` 与 `configs/local.yaml`/`configs/yarn.yaml` 及 job 参数透传；在任何初始化前完成配置和参数校验，随后依次执行 `init_mysql.sh`、`bootstrap_jdbc.sh`、`package_src.sh` 并提交 Spark | local/YARN 启动脚本 | 新脚本；不删改 topic 或 checkpoint，不输出密码 | `tests/test_s5_scripts.sh` Shell 契约、`bash -n` 与 `--help` 验证 |
| `jobs/streaming_app.resolve_startup_settings()` | 无 | 加载配置并将 `--checkpoint-path` 覆盖值重新交给 `StreamingConfig` 校验，拒绝已存在的普通文件，解析 `starting_offsets`；不触发 Spark | `jobs/streaming_app.py`、`scripts/run_stream.sh` 参数预校验 | 新辅助入口；流式微批仍接收原配置对象，checkpoint/offset 仅影响数据源和写入配置 | `tests/test_streaming_app.py` 非法 checkpoint/offset 用例、Shell 脚本预校验 |

## 验证事实记录

### Task 1：流式配置、模型加载与预测契约（2026-12-15）

- 工作区/版本：`main`，基线 `HEAD=4c93edf`；测试进程固定 `PYSPARK_PYTHON` 与 `PYSPARK_DRIVER_PYTHON` 为项目 `.venv/bin/python`。
- RED 命令：
  `PYSPARK_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python PYSPARK_DRIVER_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python .venv/bin/python -m pytest tests/test_config.py tests/test_prediction.py -q`
  退出码 `2`；收集阶段 2 个错误：缺少 `StreamingConfig` 与 `credit_default.prediction` 模块。
- 首次实现后定向运行同一命令：退出码 `1`，`2 failed, 151 passed`；失败为 `checkpoint_path="."` 未被拦截，以及 null 概率向量传入 `vector_to_array` 触发执行期异常。
- 修复：显式拒绝单点/双点 checkpoint 路径；在任何 `vector_to_array` 前先检查 null 概率并抛出 `ValueError`。
- GREEN 再次运行同一命令：退出码 `0`，`153 passed in 58.93s`。结论：Task 1 配置兼容、模型加载、阈值/风险带及严格预测 schema 契约通过定向验证。

### Task 2：MySQL 预测表与幂等写入（2026-12-15）

- RED 命令一：`.venv/bin/python -m pytest tests/test_mysql_io.py -q`；退出码 `1`，`7 failed, 10 passed`，失败均来自新表 DDL 或 `write_stream_predictions` / JDBC helper 尚未实现。
- RED 命令二：`bash tests/test_mysql_scripts.sh`；退出码 `1`，输出 `[FAIL] init_mysql.sh must verify stream_predictions`。
- 实现：新增两张 MySQL 表；`write_stream_predictions()` 校验 9 列、按 `(application_id, model_version)` 以 `event_time`、`ingest_time`、`prediction_time` 升序去重后覆盖 stage，再通过 Spark JVM 的 MySQL JDBC 驱动执行 `INSERT IGNORE` 并返回更新行数；`init_mysql.sh` 校验 8 张表。
- GREEN 命令一：`.venv/bin/python -m pytest tests/test_mysql_io.py -q`；退出码 `0`，`17 passed in 9.70s`。
- GREEN 命令二：`bash tests/test_mysql_scripts.sh`；退出码 `0`，输出 `[PASS] MySQL schema and bootstrap script contract`。
- 结论：DDL 业务键、9 列校验、同批去重顺序、JDBC 选择与无秘密输出、初始化脚本表清单通过定向验证；真实 MySQL 合并留待 Task 5 集成测试。

### Task 3：Kafka 解码、微批编排与批流一致性（2026-12-15）

- RED 命令：`PYSPARK_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python PYSPARK_DRIVER_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python .venv/bin/python -m pytest tests/test_streaming_io.py -q`；退出码 `2`，收集阶段因缺少 `credit_default.streaming_io` 失败。
- 首次实现后运行同一命令：退出码 `1`，`14 failed, 8 passed`。根因：时间校验 Python UDF 在 worker 无法导入 `credit_default`，以及 PySpark binary 值返回 `bytearray` 而测试仅接受 `bytes`。
- 修复：时间格式与真实日期/闰年/时区范围校验改为纯 Spark SQL 表达式；binary 断言接受 `bytes | bytearray`。
- GREEN 再次运行同一命令：退出码 `0`，`22 passed in 33.15s`。覆盖畸形 JSON、空/null value、错误版本、缺失/空信封字段、合法与非法 ISO-8601 时间、缺失特征仍可预测、空批次、MySQL 失败不发布、发布失败传播、MySQL 先于 Kafka、9 字段顺序、UTF-8 key，以及同批批量/流式预测类别与风险带完全一致、概率误差不超过 `1e-6`。
- 结论：解码、无效记录计数跳过、双写顺序与严格 prediction 消息契约通过定向验证；真实 Kafka+MySQL 链路留待 Task 5。

### Task 4：流式应用入口与运行脚本（2026-12-15）

- RED 命令一：`PYSPARK_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python PYSPARK_DRIVER_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python .venv/bin/python -m pytest tests/test_streaming_app.py -q`；退出码 `2`，收集阶段 `ImportError: cannot import name 'streaming_app' from 'jobs'`。
- RED 命令二：`bash tests/test_s5_scripts.sh`；退出码 `1`，输出 `[FAIL] missing required file: scripts/run_stream.sh`。
- 首次实现后定向运行 Python 测试：退出码 `1`，`5 failed, 4 passed`；失败来自测试夹具：`_FakeSparkBuilder.master` 实例属性遮蔽同名方法、独立 `execution_order` 列表未传入 builder；Shell 测试退出码 `1`，`--help` 检查误用 `grep -F` 匹配 `\|` 字面量。修正夹具与断言为预期的 `grep -E` 后再次运行：Python 测试 `1 failed, 8 passed`（仅剩 `stream_start` 顺序未进入共享列表），修正 builder 共享列表后 GREEN。
- GREEN 命令一：`PYSPARK_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python PYSPARK_DRIVER_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python .venv/bin/python -m pytest tests/test_streaming_app.py -q`；退出码 `0`，`9 passed in 0.46s`。
- GREEN 命令二：`bash tests/test_s5_scripts.sh`；退出码 `0`，输出 `[PASS] S5 shell and README contracts`。
- GREEN 命令三：`bash -n scripts/run_stream.sh` 与 `bash scripts/run_stream.sh --help`；均退出码 `0`，帮助文本包含 S5、`configs/local.yaml`、`configs/yarn.yaml`、`--checkpoint-path`、`--starting-offsets`、`--once`，且不调用 `mysql` 或 `spark-submit`。
- 结论：入口参数/配置/checkpoint 预校验、模型一次性加载、Kafka reader、`foreachBatch`、`--once`/`processingTime` 触发选择、退出码与资源清理、密码脱敏、脚本初始化顺序和固定 Spark 依赖均通过定向验证；README 已补充 S5 前置条件、运行命令、checkpoint 复用和 staging 单写入约束。

### Task 5：真实集成、checkpoint 恢复与阶段文档（2026-12-15）

- 环境复核：`bash scripts/cluster.sh status` → 退出码 `0`，HDFS、YARN、ZooKeeper、Kafka、MySQL 五项均 `[OK]`；当前分支 `main`、`HEAD=4c93edf`（`S4 模拟流与 Kafka`），S5 改动尚未提交；模型元数据为 `model_version=s3-v1`、`decision_threshold=0.67`。
- 默认跳过检查：`PYTHONPATH=src .venv/bin/python -m pytest tests/integration/test_s5_streaming.py -q` → 退出码 `0`，输出 `1 skipped`（未设置 `RUN_S5_INTEGRATION=1`）。
- 真实 Kafka+MySQL+模型集成：`PYTHONPATH=src RUN_S5_INTEGRATION=1 PYSPARK_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python PYSPARK_DRIVER_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python .venv/bin/python -m pytest tests/integration/test_s5_streaming.py -q -s` → 退出码 `0`，`1 passed in 206.97s`（218 条依赖弃用警告，无测试失败）。测试使用独立临时 raw/prediction topic、临时 checkpoint 与合成无标签 `s4-v1` 事件，实际断言：
  - Run A：`input_count=3 valid_count=2 invalid_count=1 mysql_inserted_count=2 kafka_published_count=2`；
  - Run B（同一 checkpoint 重启）：`input_count=1 valid_count=1 invalid_count=0 mysql_inserted_count=1 kafka_published_count=1`，只处理新增 offset；
  - Run C（新 checkpoint 重放全部 raw topic）：`input_count=6 valid_count=5 invalid_count=1 mysql_inserted_count=0 kafka_published_count=5`，MySQL 行数不变而 prediction topic 新增 5 条，验证 MySQL 幂等与 Kafka at-least-once；
  - 8 条 prediction 消息均校验 key=`application_id`、9 字段顺序、`schema_version`、`model_version`、`event_time`、`ingest_time`、批级 `prediction_time`、阈值/风险带与禁止字段；批量/流式比较 `prediction`/`risk_band` 完全一致，`probability_default` 最大绝对误差 `<= 1e-6`；
  - 测试结束后清理临时 topic 与 3 个临时 `application_id` 对应的 MySQL 行。
- 完整测试：`PYSPARK_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python PYSPARK_DRIVER_PYTHON=/home/bieaz/credit-default-prediction/.venv/bin/python .venv/bin/python -m pytest -q` → 退出码 `0`，`401 passed, 4 skipped in 224.43s`。
- YARN S5 单次运行：使用隔离临时 topic 和 checkpoint 执行 `KAFKA_RAW_TOPIC=credit-applications-s5-yarn-395c5c13d6 KAFKA_PREDICTION_TOPIC=credit-predictions-s5-yarn-395c5c13d6 bash scripts/run_stream.sh /home/bieaz/credit-default-prediction/configs/yarn.yaml --checkpoint-path /tmp/s5-yarn-checkpoint-395c5c13d6 --starting-offsets earliest --once` → 退出码 `0`；应用 ID `application_1797342182028_0004`；`yarn application -status application_1797342182028_0004` 退出码 `0`，`State=FINISHED`、`Final-State=SUCCEEDED`；
  - 批摘要：`input_count=3 valid_count=2 invalid_count=1 mysql_inserted_count=2 kafka_published_count=2`；
  - MySQL `stream_predictions` 总行数 `0 -> 2`（增量 `2`）；prediction topic end offset 增量 `2`；2 条预测记录的数量、key、ID 集合与 9 字段顺序校验通过；
  - 运行日志检查未包含 MySQL 密码；临时 topic 与 MySQL 测试行已清理（清理前 `2` 行，清理后 `0` 行）。
- Task 5 首次真实执行均通过，未出现新增失败或修复；此前各 Task 的 RED→GREEN 失败与修复已在上文记录。
- 结论：S5 主链路、重复回放幂等、同一 checkpoint 增量恢复、新 checkpoint 重放、批流一致和 YARN 单次运行均已实际验证；S5 状态更新为“待验收”，等待用户明确验收后再标记完成并冻结日志。跨 MySQL/Kafka 仍不宣称 exactly-once：MySQL 幂等，Kafka at-least-once。

## AI 使用声明

- AI 用于：阅读开发规范与现有实现、按批准的 S5 计划编写测试与代码、执行定向/完整/真实集成与 YARN 验证、定位失败并修复、维护唯一开发日志与实验报告提纲；
- 人工验证：用户已确认 S4 验收并决定启动 S5；S5 当前状态为“待验收”，阶段验收、真实验证复核与 Git 提交授权仍由用户决定；
- AI 不将计划值写成实测值，不在未经验证时声称任务完成。

### 2026-12-16：用户验收与日志冻结

- 用户在当前对话中明确说明“s5已验收，接下来继续开发s6”；
- 依据用户验收与本日志已记录的最终验证结果（完整 pytest `401 passed, 4 skipped`；真实 Kafka+MySQL 集成 `1 passed`；YARN 单次运行 `FINISHED / SUCCEEDED`），S5 阶段状态由“待验收”更新为“已完成”；
- 本日志自本记录起冻结；后续仅允许追加明确标注的更正，不再修改既有开发事实；
- S5 计划、实现、测试与文档已包含在提交 `51585d3`（`S5 在线推理实施计划`）；S6 Watermark 与窗口聚合自本日起启动。
