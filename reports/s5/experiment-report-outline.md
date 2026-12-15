# S5 在线推理实验报告提纲

> 状态：待验收（开发期提纲；正式报告待用户验收并固定最终提交后撰写）  
> 编写日期：2026-12-15  
> 说明：按 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md` 维护；开发中只记录可核实事实，正式报告在用户验收 S5 并固定最终提交后完成。不创建 `reports/s5/evidence/`、编号日志或截图目录。

## 1. 实验目标与范围

- 目标：使用 Spark Structured Streaming 消费 Kafka 原始 `s4-v1` 事件，加载 S3 保存的完整 `PipelineModel` 执行不重训在线推理，将预测幂等写入 MySQL，并发布 prediction topic；验证批量/流式一致性与 checkpoint 恢复。
- 范围内：流式配置、模型与元数据加载、消息解析校验、概率阈值与风险等级、MySQL 预测表与幂等合并、prediction topic 发布、CLI/脚本入口、checkpoint 恢复和真实集成验证。
- 范围外：Watermark 与窗口聚合（S6）、图表/Dashboard（S7）、FastAPI、MLflow、Airflow、Docker 或其他增强。
- 数据边界：输入为无标签 `s4-v1` 事件；占位标签与内部 `row_id` 不进入特征、MySQL 或 prediction topic。

## 2. 实验环境与基线

- 工作区：`/home/bieaz/credit-default-prediction`；分支 `main`；当前基线 `HEAD=4c93edf`（`S4 模拟流与 Kafka`）；无 remote；S5 改动尚未提交，最终提交待用户验收后固定。
- 运行环境（沿用并已核实基线）：Python 3.11.18、PySpark 3.5.1、OpenJDK 11.0.31、Hadoop/YARN 3.4.3、Kafka 3.2.1、MySQL 8.x、MySQL Connector/J 8.4.0、pytest 8.3.5。
- 模型产物：`models/best_pipeline_model`，`model_version=s3-v1`，`decision_threshold=0.67`，输入特征列数与 S3 元数据一致。
- 集群基线：`bash scripts/cluster.sh status` → 退出码 `0`，HDFS、YARN、ZooKeeper、Kafka、MySQL 五项均 `[OK]`。
- 关联输入：`models/best_pipeline_model/{pipeline_model,metadata.json}`、`configs/local.yaml`、`configs/yarn.yaml`、`sql/schema.sql`。

## 3. 方案与关键接口

- 模型加载与推理：只调用 `PipelineModel.load()` 与 `transform()`；不重训、不重新拟合、不读取训练集。
- 流元数据适配：批次内构造唯一内部 `row_id`，添加空标签供训练期清洗 SQL 使用，推理后按 `row_id` 恢复 `application_id`、`event_time`、`ingest_time`；占位标签不落库、不发布。
- 原始消息：严格匹配 `RAW_MESSAGE_SCHEMA`、`schema_version="s4-v1"` 与时间格式；无效消息跳过并计数，特征 null 由已保存的 `ImputerModel` 处理。
- 预测量：`probability_default` 从概率向量第 2 项提取并校验有限且位于 `[0, 1]`；`prediction=1` 当且仅当概率不小于元数据 `decision_threshold`；风险带为 `LOW < 0.20`、`MEDIUM [0.20, threshold)`、`HIGH >= threshold`。
- 输出契约：prediction topic 消息严格为 9 字段 `PREDICTION_MESSAGE_SCHEMA`，key 为 `application_id`；`prediction_time` 为每微批 driver 真实处理时间。
- 存储与双写：MySQL 以 `(application_id, model_version)` 为主键，通过 staging 表与 `INSERT IGNORE` 保证重复回放不重复、不覆盖首次成功结果；微批先完成 MySQL 写入，再发布 prediction topic；跨系统语义为 MySQL 幂等、Kafka at-least-once。
- checkpoint：默认路径、触发间隔和 starting offsets 可配置；已有 checkpoint 恢复已提交 offset，脚本不自动删除或重置 checkpoint；staging 表只允许单个 S5 流查询写入。

## 4. 验证设计

- 配置/模型/预测契约单元测试：旧配置兼容、非法配置、完整 Pipeline 阶段调用、元数据恢复、阈值与风险边界、无效概率处理、9 列输出顺序。
- MySQL 单元与脚本测试：DDL 主键、9 列校验、批次内去重与幂等 SQL 语义、初始化脚本幂等、密码不泄露。
- 流式微批测试：畸形 JSON、空 value、错误版本、缺失信封字段、缺失特征仍可预测、批级 `prediction_time`、MySQL 失败不发布、发布失败传播、批量/流式一致。
- 入口与脚本测试：参数校验、`--once` 触发、退出码、固定依赖、禁止 `set -x` 和脚本不提交 Spark 作业。
- 真实集成（opt-in）：真实 Kafka + MySQL 主链路、重复回放幂等、同一 checkpoint 重启、换 checkpoint 重放幂等、批流一致。
- 一次完整 pytest、一次真实集成、一次 YARN 单次运行；记录实际命令、退出码、计数和可变标识。

## 5. 开发期已核实结果（待验收）

- Task 1 定向测试（`tests/test_config.py tests/test_prediction.py`）：RED 退出码 `2`（缺少新模块/配置），首次实现后 `2 failed, 151 passed`，修复后 `153 passed`、退出码 `0`。
- Task 2 定向测试（`tests/test_mysql_io.py`）：RED `7 failed, 10 passed`；实现后 `17 passed`、退出码 `0`。`tests/test_mysql_scripts.sh` 实现前退出码 `1`，实现后输出 `[PASS]`、退出码 `0`。
- Task 3 定向测试（`tests/test_streaming_io.py`）：RED 退出码 `2`（缺少模块）；首次实现后 `14 failed, 8 passed`（worker 无法导入 UDF 与 `bytearray` 类型断言）；修复后 `22 passed in 33.15s`、退出码 `0`。
- Task 4 定向测试（`tests/test_streaming_app.py`）：RED 退出码 `2`（缺少入口模块）；首次实现后 `5 failed, 4 passed`（测试夹具属性遮蔽、顺序列表未共享及 `grep -F` 误用），修复夹具后 `9 passed in 0.46s`、退出码 `0`。`tests/test_s5_scripts.sh` 实现前退出码 `1`（缺少运行脚本），实现并修正帮助断言后输出 `[PASS] S5 shell and README contracts`、退出码 `0`；`bash -n scripts/run_stream.sh` 与 `--help` 均退出 `0`。
- Task 5 默认跳过检查：`PYTHONPATH=src .venv/bin/python -m pytest tests/integration/test_s5_streaming.py -q` → 退出码 `0`，`1 skipped`（未设置 `RUN_S5_INTEGRATION=1`）。
- Task 5 真实 Kafka+MySQL+模型集成：`RUN_S5_INTEGRATION=1` 下执行 `tests/integration/test_s5_streaming.py -q -s` → 退出码 `0`，`1 passed in 206.97s`。真实断言的计数为：
  - Run A：输入 `3`、有效 `2`、无效 `1`、MySQL 新增 `2`、prediction topic 发布 `2`；
  - Run B（同一 checkpoint 重启）：输入 `1`、有效 `1`、无效 `0`、MySQL 新增 `1`、发布 `1`，只处理新增 offset；
  - Run C（新 checkpoint 重放全部 raw topic）：输入 `6`、有效 `5`、无效 `1`、MySQL 新增 `0`、发布 `5`；
  - 三次运行累计 8 条 prediction 消息通过 key、9 字段顺序、版本、事件时间、批级 `prediction_time`、概率阈值、风险带和禁止字段校验；批量/流式 `prediction` 与 `risk_band` 完全一致，`probability_default` 最大绝对误差 `<= 1e-6`；测试结束清理临时 topic 与 MySQL 行。
- 完整 pytest：`.venv/bin/python -m pytest -q` → 退出码 `0`，`401 passed, 4 skipped in 224.43s`。
- YARN S5 单次运行：使用隔离临时 topic/checkpoint 执行 `scripts/run_stream.sh configs/yarn.yaml --checkpoint-path <临时路径> --starting-offsets earliest --once` → 退出码 `0`；YARN 应用 ID `application_1797342182028_0004`（运行标识，可能随重跑变化），`yarn application -status` → `State=FINISHED`、`Final-State=SUCCEEDED`；批摘要 `input_count=3 valid_count=2 invalid_count=1 mysql_inserted_count=2 kafka_published_count=2`；MySQL `stream_predictions` 总行数 `0 -> 2`（增量 `2`），prediction topic end offset 增量 `2`；2 条预测记录数量、key、ID 集合与 9 字段顺序校验通过；运行日志不含 MySQL 密码，临时 topic 与测试行已清理。
- Task 5 首次真实执行未发生新增失败或修复；此前各 Task 的真实失败、根因与修复已记录在 S5 唯一开发日志中。

## 6. 边界、限制与风险

- 不宣称跨 MySQL 与 Kafka 的 exactly-once：Kafka 发布或 checkpoint 提交失败重试时 prediction topic 可能重复，MySQL 不重复。
- 不宣称标签或原始特征进入预测消息；不把模拟 `event_time` 当作真实业务时间。
- S5 不包含 Watermark、窗口统计与迟到数据策略，这些留待 S6。
- 不提交 `.env`、原始 CSV、JAR、模型、checkpoint、summary 或运行日志。

## 7. AI 使用声明与验收

- AI 使用：阅读规范、按计划以 TDD 编写测试/代码、执行定向/完整/真实集成与 YARN 验证、修复失败、维护开发日志和本提纲。
- 人工验证：S5 当前为“待验收”；用户应结合实际命令输出、真实 Kafka+MySQL 集成和 YARN 记录复核后再决定是否验收。
- 验收后：固定最终提交，按最终配置复验并据实撰写正式实验报告；当前未获授权，不执行 `git commit`。
