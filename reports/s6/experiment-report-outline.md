# S6 Watermark 与窗口聚合实验报告提纲

> 状态：待验收（开发期提纲；正式报告待用户验收并固定最终提交后撰写）
> 编写日期：2026-12-16
> 说明：按 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md` 维护；开发中只记录可核实事实，不创建 `reports/s6/evidence/`、编号日志或截图目录。

## 1. 实验目标与范围

- 目标：消费 S5 发布的 prediction topic 消息，以 `event_time` 声明 Watermark，在 Watermark 状态范围内去重并按窗口聚合，将已完成窗口结果幂等写入 MySQL `stream_window_metrics`。
- 范围内：`WindowConfig`、预测消息严格解码、事件时间解析与固定时区、Watermark 去重、窗口聚合、`append` 输出、MySQL staging + `INSERT IGNORE`、独立窗口入口与脚本、checkpoint 恢复、迟到丢弃记录与改参重跑。
- 范围外：修改 S5 推理链路、DLQ/监控、S7 Dashboard、FastAPI、MLflow、Airflow、Docker。
- 关键边界：窗口只使用 `event_time`；`ingest_time` 与 `prediction_time` 不参与 Watermark 或窗口划分；不宣称端到端 exactly-once。

## 2. 实验环境与基线

- 工作区：`/home/bieaz/credit-default-prediction`；分支 `main`；S6 启动基线 `HEAD=51585d3`（`S5 在线推理实施计划`）；无 remote。
- 运行环境：Python 3.11、PySpark 3.5.1、OpenJDK 11、Hadoop/YARN 3.4.3、Kafka 3.2.1、MySQL 8.x、MySQL Connector/J 8.4.0、pytest 8.3.5。
- 输入契约：prediction topic 消息严格为 `PREDICTION_MESSAGE_SCHEMA` 的 9 字段，`schema_version="s4-v1"`。
- 默认窗口参数：`window_duration="10 seconds"`、`watermark_delay="20 seconds"`；独立 checkpoint 为 `data/checkpoints/stream_windows`。

## 3. 方案与关键接口

- 配置：独立冻结 `WindowConfig`，`AppConfig.window` 使用默认工厂，旧 YAML 向后兼容。
- 解码：显式解析 Kafka key/value，校验版本、字段、时间格式、概率范围、prediction 枚举、risk band 枚举和 key/application_id 一致性；非法记录标记 `is_valid=false` 后过滤。
- 窗口：有效事件解析 `event_time_ts` 后调用 `withWatermark()`，按 `(application_id, model_version, event_time_ts)` 去重，再按 `window()` 与 `model_version` 聚合；输出模式固定 `append`。
- 结果：固定 `WINDOW_METRIC_COLUMNS` 9 列；计数统计去重后的预测事件数，概率均值为事件级均值。
- 持久化：`write_stream_window_metrics()` 严格校验 9 列，空批次不触碰表，非空批次覆盖 stage 后执行 `INSERT IGNORE`，返回实际新增行数。
- 运行：独立 `jobs/window_app.py` 与 `scripts/run_window.sh`；监听并记录 state operator 的 `numRowsDroppedByWatermark`。

## 4. 计划验证项

- Task 1：窗口配置解析/非法值、YAML 向后兼容、`WINDOW_METRIC_COLUMNS` 契约、MySQL 10 表与 stage 无主键。
- Task 2：合法/非法预测消息、事件时间时区、Watermark 内去重、多模型版本、聚合口径、空批次和严格列顺序。
- Task 3：MySQL 批次列校验、空批次、staging 覆写、重复写入幂等和 JDBC 执行。
- Task 4：窗口应用参数、触发模式、append、checkpoint、summary、listener 记录、退出码和脚本安全契约。
- Task 5：真实 Kafka+MySQL 窗口完成与未完成时机、去重、迟到丢弃、checkpoint 恢复、新 checkpoint 幂等、改参隔离重跑和 YARN 单次运行。
- 最终只执行一次完整 pytest，并记录实际命令、退出码、计数与可变运行标识。

## 5. 开发期已核实结果

- Task 1：窗口配置与 Schema 定向测试 RED 退出码 `2`，实现后 `173 passed in 16.27s`、退出码 `0`；MySQL 脚本契约 RED 退出码 `1`（缺少 `stream_window_metrics` DDL），实现后输出 `[PASS]`、退出码 `0`。`WindowConfig` 默认 10s 窗口 / 20s Watermark，旧 YAML 缺少 `window` 节仍可加载；`stream_window_metrics` 使用完成窗口三列主键，stage 无主键，`init_mysql.sh` 校验 10 张表。
- Task 2：定向测试 RED 退出码 `2`（模块不存在）；首次实现后测试 `5 failed, 11 passed`，修复内部 Kafka key 投影后复测 `16 passed in 32.02s`、退出码 `0`。
- Task 3：定向测试 RED 退出码 `1`（`7 failed, 17 passed`，窗口写入接口尚不存在）；实现后 `24 passed in 10.82s`、退出码 `0`，空批次短路与 staging + `INSERT IGNORE` 写入已覆盖。
- Task 4：窗口入口与脚本定向测试首次 `1 failed, 12 passed`（测试执行顺序断言修正后），复测 `13 passed in 0.10s`、退出码 `0`；`test_s6_scripts.sh` 输出 `[PASS] S6 shell and README contracts`，`bash -n scripts/run_window.sh` 退出码 `0`；`test_s5_scripts.sh` 输出 `[PASS] S5 shell and README contracts`。
- Task 5：真实 Kafka+MySQL 集成命令 `PYTHONPATH=src RUN_S6_INTEGRATION=1 PYSPARK_PYTHON="$PWD/.venv/bin/python" PYSPARK_DRIVER_PYTHON="$PWD/.venv/bin/python" .venv/bin/python -m pytest tests/integration/test_s6_windows.py -q` → 退出码 `0`，`1 passed, 218 warnings in 491.94s (0:08:11)`；覆盖未完成窗口不写 MySQL、Watermark 推进后仅输出已完成窗口、Watermark 内去重、迟到丢弃、同 checkpoint 恢复、新 checkpoint 幂等重放、改参新 checkpoint 得到 2 个 5 秒窗口且 MySQL 总数为 4、旧 checkpoint 指纹不变；测试结束清理临时 topic 与测试行。
- YARN 单次运行：使用隔离临时 prediction topic、checkpoint 和唯一 `model_version` 执行 `scripts/run_window.sh configs/yarn.yaml --checkpoint-path <临时 HDFS 路径> --once` 的校验脚本 → 退出码 `0`；应用 ID `application_1797389235374_0002`，最终状态 `FINISHED / SUCCEEDED`；MySQL 计数 `0 → 2`（增量 `2`），`batch_summary_windows=2`、`batch_summary_mysql_inserted=2`，实际查询观察到 `2` 行窗口结果；临时资源已清理。首次 YARN 校验脚本因将 `0.6000000000000001` 与字符串 `"0.6"` 精确比较而退出 `1`，作业本身已成功，改为浮点容差后复测通过。
- 完整 pytest：代码和配置稳定后执行 `.venv/bin/python -m pytest -q` → 退出码 `0`，`483 passed, 5 skipped, 340 warnings in 200.54s (0:03:20)`。

## 6. 边界、限制与风险

- Watermark 状态范围内的重复事件按业务去重键处理；超过 Watermark 的迟到事件由 Spark 丢弃，不进入 DLQ。
- `--once` 的 `availableNow` 只处理启动时已有数据；缺少更晚事件时末尾窗口保持待完成是预期行为。
- 修改 `window_duration` 或 `watermark_delay` 必须使用新 checkpoint，脚本不自动删除或重置 checkpoint。
- `stream_window_metrics_stage` 只允许单个 S6 窗口流查询写入，避免并发批次互相覆盖。
- 不提交 `.env`、原始数据、JAR、模型、checkpoint 或其他大产物。

## 7. AI 使用声明与验收

- AI 使用：阅读规范与现有实现、按已批准计划以 TDD 编写测试与代码、执行定向/完整/真实集成与 YARN 验证、修复失败并维护唯一开发日志与本提纲。
- 人工验证：用户已验收 S5 并指示启动 S6；S6 实现与真实验证已完成，当前为“待验收”，等待用户复核。
- 验收后：固定最终提交，按最终配置复验并据实撰写正式实验报告；当前未获授权，不执行 `git commit`。
