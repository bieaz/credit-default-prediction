# S6 Watermark 与窗口聚合开发日志

> 状态：已完成（2026-12-16 用户验收；日志已冻结）
> 文档状态：已冻结（2026-12-19 统一归档；仅允许带日期的更正）
> 阶段：S6 Watermark 与窗口聚合
> 启动日期：2026-12-16
> 开发基线：`main` 分支 `HEAD=51585d3`（`S5 在线推理实施计划`）
> 计划：`docs/superpowers/plans/2026-12-15-S6-watermark-windows.md`
> 实验报告提纲：`reports/s6/experiment-report-outline.md`

## 启动核对与范围

- 用户于 2026-12-16 明确说明“s5已验收，接下来继续开发s6”；
- 已核对实际 Git 状态：`HEAD=51585d3` 已包含 S5 计划、实现、测试与文档；启动时未提交范围仅为 S6 计划与计划索引；
- 本阶段只实现 S6：消费 S5 prediction topic，以 `event_time` 声明 Watermark、在 Watermark 状态范围内去重、窗口聚合，并将已完成窗口幂等写入 MySQL `stream_window_metrics`；
- 保留 S5 `jobs/streaming_app.py`、`scripts/run_stream.sh` 与 `StreamingConfig`，不修改 S5 推理链路；新增独立窗口入口与 checkpoint；
- 不实现 S7 Dashboard、DLQ、FastAPI、MLflow、Airflow、Docker 或其他范围外增强；
- 采用 TDD：每个任务先写失败测试并观察 RED，再做最小实现至 GREEN，并记录实际命令、退出码、计数与失败修复；
- 工作区决策：继续在当前 `main` 工作区实施，不新建 worktree；不触碰既有 `.worktrees/s1-data-schema` 与 `.worktrees/s2-cleaning-eda`；
- Git 决策：当前未获得用户在本对话中的提交授权，不执行 `git commit`；无 remote，不推送或合并。

## 任务进度

- [x] Task 1：窗口配置、结果契约与 MySQL 表
- [x] Task 2：Prediction 事件解码与窗口聚合核心
- [x] Task 3：MySQL 窗口结果幂等写入
- [x] Task 4：窗口流入口与运行脚本
- [x] Task 5：真实集成、状态恢复与改参重跑

## 接口变更记录

| 接口名称 | Before | After | 影响模块 | 兼容性处理 | 验证方式 |
| --- | --- | --- | --- | --- | --- |
| `WindowConfig` | 无窗口配置 | 冻结配置对象：`checkpoint_path`、`trigger_interval_seconds`、`starting_offsets`、`window_duration`、`watermark_delay`；校验路径、正整数、offset 枚举与 Spark 间隔字符串 | `credit_default.config`、`configs/*.yaml`、窗口入口 | 旧 YAML 缺少 `window` 节时使用默认值；不修改 `StreamingConfig` | `tests/test_config.py`；定向测试 `173 passed` |
| `AppConfig.window` | `AppConfig` 无窗口节 | 带默认工厂的 `WindowConfig` 字段 | `credit_default.config` 及 `AppConfig` 调用方 | 现有构造调用无需传入新字段 | 同上 |
| `WINDOW_METRIC_COLUMNS` | 无窗口指标列契约 | 固定 9 列顺序：窗口起止、模型版本、事件/违约/风险计数与概率均值 | `credit_default.schemas`、窗口聚合、MySQL 写入 | 纯新增常量 | `tests/test_schemas.py` |
| `stream_window_metrics` / `stream_window_metrics_stage` | 无窗口结果表 | 主表 9 列并以 `(window_start, window_end, model_version)` 为主键；stage 同 9 列且无主键 | `sql/schema.sql`、`scripts/init_mysql.sh`、MySQL 集成 | 幂等 `CREATE TABLE IF NOT EXISTS`，既有 8 表不变 | `bash tests/test_mysql_scripts.sh` |
| `decode_prediction_messages` / `build_window_aggregation` | 无预测事件解码与窗口聚合接口 | 输入 Kafka DataFrame 输出严格校验后的解码事件；有效事件按 `event_time_ts` 声明 Watermark、去重、按窗口与 `model_version` 聚合为固定 9 列 | `credit_default.window_aggregation`、Task 4 窗口入口 | 纯新增，不修改 S5 `streaming_io` 或 `streaming_app` | `.venv/bin/python -m pytest tests/test_window_aggregation.py -q`（`16 passed`） |
| `WindowBatchSummary` / `process_window_batch` | 无窗口批次汇总与 MySQL 写入编排 | 冻结汇总字段 `batch_id`、`window_count`、`mysql_inserted_count`；校验列和空批次，调用注入的 MySQL 写入函数并校验新增计数 | `credit_default.window_aggregation`、Task 4 `foreachBatch` | 纯新增；写入函数通过参数注入，便于 Task 3 接入 | 同上 |
| `STREAM_WINDOW_METRICS_TABLE` / `STREAM_WINDOW_METRICS_STAGE_TABLE` / `write_stream_window_metrics` | 无窗口结果 MySQL 写入接口 | 固定主表与 stage 表名；严格校验 9 列，空批次返回 `0` 且不触碰表，非空批次覆盖 stage 后 `INSERT IGNORE` 合并并返回新增行数 | `credit_default.mysql_io`、Task 4 `foreachBatch` | 纯新增；复用 JDBC 配置与公共 SQL 执行辅助函数，保持 S5 `_execute_insert_ignore(spark, config)` 签名和行为 | `.venv/bin/python -m pytest tests/test_mysql_io.py -q`（`24 passed`） |
| `jobs/window_app.py` / `scripts/run_window.sh` | 无独立 S6 窗口入口与启动脚本 | CLI 支持 `--config`、`--checkpoint-path`、`--starting-offsets`、`--window-duration`、`--watermark-delay`、`--once`；启动前校验配置和 checkpoint；Spark 会话固定 `Asia/Shanghai`；只订阅 prediction topic，以 `append` 写入窗口结果；进度监听输出 `batch_id`、`numInputRows`、`numRowsTotal`、`numRowsDroppedByWatermark` | `jobs`、`scripts`、`README.md`、窗口运行与集成测试 | 新增独立入口和独立 checkpoint，不修改 S5 `streaming_app.py`、`run_stream.sh` 与 `StreamingConfig` | `tests/test_window_app.py`；`bash tests/test_s6_scripts.sh`；`bash tests/test_s5_scripts.sh` |

## 开发过程记录

### 2026-12-16：S5 验收记录与 S6 启动

- 依据用户明确验收，更新 S5 日志为“已完成”并写入验收冻结记录；
- 更新 `docs/dev-log/INDEX.md`、`docs/superpowers/plans/INDEX.md` 与 `docs/PROJECT_STATE.md`，将当前阶段切换为 S6“进行中”；
- 创建 S6 唯一开发日志和 `reports/s6/experiment-report-outline.md`；
- 本记录只完成文档启动，尚未运行 S6 代码或测试。

### 2026-12-16：Task 1 窗口配置、结果契约与 MySQL 表

- RED 命令一：`.venv/bin/python -m pytest tests/test_config.py tests/test_schemas.py -q` → 退出码 `2`；`WindowConfig` 与 `WINDOW_METRIC_COLUMNS` 尚不存在，测试在收集阶段按预期失败；
- RED 命令二：`bash tests/test_mysql_scripts.sh` → 退出码 `1`；输出 `[FAIL] missing DDL for stream_window_metrics`；
- GREEN 命令一：`.venv/bin/python -m pytest tests/test_config.py tests/test_schemas.py -q` → 退出码 `0`，`173 passed in 16.27s`；
- GREEN 命令二：`bash tests/test_mysql_scripts.sh` → 退出码 `0`，输出 `[PASS] MySQL schema and bootstrap script contract`；
- 实现结果：新增 `WindowConfig` 与 `AppConfig.window`，`local.yaml`/`yarn.yaml` 使用一致的 10s/20s 窗口默认配置；新增固定 9 列 `WINDOW_METRIC_COLUMNS`、窗口主表/无主键 staging 表，并使 `scripts/init_mysql.sh` 校验全部 10 张表；
- 失败与修复：第一次执行文档更新时环境没有全局 `python`，改用项目 `.venv/bin/python`；Task 1 本身仅出现预期的 RED 失败，无额外实现失败；
- 结论：Task 1 的配置向后兼容、非法参数校验、窗口结果契约和 MySQL 10 表契约均已通过定向验证。

### 2026-12-16：Task 2 Prediction 事件解码与窗口聚合核心（RED）

- RED 命令：`.venv/bin/python -m pytest tests/test_window_aggregation.py -q` → 退出码 `2`；
- 预期失败：测试收集阶段报 `ModuleNotFoundError: No module named 'credit_default.window_aggregation'`，因为目标模块尚未实现；
- 结论：已先通过测试固定解码输出列、严格 JSON 类型与字段校验、事件时间 Watermark 去重、窗口聚合口径、迟到丢弃、空批次和 MySQL 写入计数校验；尚待实现模块达到 GREEN。

### 2026-12-16：Task 2 Prediction 事件解码与窗口聚合核心（GREEN）

- 实现：新增 `window_aggregation.py`，实现严格 JSON 字段类型与 9 字段契约校验、固定格式时间解析、Kafka key 一致性校验、`event_time_ts` 解析、Watermark 内去重、窗口聚合、固定 9 列输出及 `process_window_batch` 批次汇总；
- 首次 GREEN 运行：`.venv/bin/python -m pytest tests/test_window_aggregation.py -q` → 退出码 `1`，`5 failed, 11 passed`；失败原因是 `prepared` 投影丢弃了 `key` 后仍在有效性表达式中引用 `F.col("key")`，流查询分析报 `UNRESOLVED_COLUMN`；
- 修复：在内部投影保留 `key.cast("string")` 为 `_kafka_key_text`，再与解析出的 `application_id` 比较；
- 复测命令：`.venv/bin/python -m pytest tests/test_window_aggregation.py -q` → 退出码 `0`，`16 passed in 32.02s`；
- 结论：合法/非法预测消息、严格字符串值类型、非法 JSON/字段/时间/概率/枚举、key 不一致、Watermark 去重与迟到丢弃、多模型版本、聚合指标口径、空批次和严格列校验均通过。

### 2026-12-16：Task 3 MySQL 窗口结果幂等写入（RED）

- RED 命令：`.venv/bin/python -m pytest tests/test_mysql_io.py -q` → 退出码 `1`，`7 failed, 17 passed`；
- 预期失败：`write_stream_window_metrics`、窗口合并 SQL 常量及窗口 JDBC 执行函数尚不存在；
- 测试已固定：严格 9 列校验、空批次不触碰 staging/merge、非空批次覆盖 stage 后执行 merge、`INSERT IGNORE` SQL 列契约、JDBC 返回值与密码不泄露。

### 2026-12-16：Task 3 MySQL 窗口结果幂等写入（GREEN）

- 实现：在 `mysql_io.py` 新增窗口主表/stage 常量、`_STREAM_WINDOW_METRICS_INSERT_SQL`、`_execute_window_insert_ignore` 与 `write_stream_window_metrics`；抽出共享 `_execute_insert_ignore_sql` 并保持 S5 `_execute_insert_ignore(spark, config)` 的签名和调用路径不变；
- GREEN 命令：`.venv/bin/python -m pytest tests/test_mysql_io.py -q` → 退出码 `0`，`24 passed in 10.82s`；
- 验证结果：窗口批次列缺失/额外/重排均拒绝；空批次返回 `0` 且不写 staging 或执行 merge；非空批次覆盖 `stream_window_metrics_stage` 后执行 `INSERT IGNORE`，返回实际新增计数；JDBC 路径使用固定驱动与同连接配置，测试过程中未输出密码；
- 失败与修复：本任务实现一次通过，无额外失败；S5 原有 17 项 MySQL 测试随同通过，未破坏 `_execute_insert_ignore` monkeypatch 契约；
- 结论：Task 3 的严格列校验、空批次短路、staging 覆写、SQL 幂等契约和 JDBC 执行行为均已通过定向验证。


### 2026-12-16：Task 4 窗口流入口与运行脚本（RED）

- RED 命令一：`.venv/bin/python -m pytest tests/test_window_app.py -q` → 退出码 `2`；测试收集阶段报 `ImportError: cannot import name 'window_app' from 'jobs'`，因为 `jobs/window_app.py` 尚未实现；
- RED 命令二：`bash tests/test_s6_scripts.sh` → 退出码 `1`；输出 `[FAIL] missing required file: scripts/run_window.sh`；
- 测试已固定：CLI 参数与配置覆盖、创建 Spark 后固定 `Asia/Shanghai`、只订阅 prediction topic、`append`/`availableNow`/`processingTime`、batch summary、Watermark progress listener 字段、checkpoint 前置校验、退出码与资源清理、脚本初始化顺序及 README 契约；
- 结论：尚待实现窗口入口、脚本和 README 后达到 GREEN。


### 2026-12-16：Task 4 窗口流入口与运行脚本（GREEN）

- 实现：新增 `jobs/window_app.py`，完成配置/参数/checkpoint 启动前校验、固定 `Asia/Shanghai` 会话时区、仅订阅 prediction topic、解码与窗口聚合查询、`append` 输出、`availableNow`/`processingTime` 触发、`process_window_batch` 批次摘要、Watermark progress listener、错误码与资源清理；新增 `scripts/run_window.sh` 并补充 README S6 运行说明；
- 首次定向测试：`.venv/bin/python -m pytest tests/test_window_app.py -q` → 退出码 `1`，`1 failed, 12 passed`；失败是测试对执行顺序的断言写成了 `stream_start` 早于 `decode`，实际正确生命周期是先构建解码/窗口查询再启动流查询；
- 修复与复测：将断言改为 `decode`、`build_window`、`stream_start`、`process_batch` 后，`.venv/bin/python -m pytest tests/test_window_app.py -q` → 退出码 `0`，`13 passed in 0.10s`；
- Shell 契约：`bash tests/test_s6_scripts.sh` → 退出码 `0`，输出 `[PASS] S6 shell and README contracts`；`bash -n scripts/run_window.sh` → 退出码 `0`；
- 兼容性验证：`bash tests/test_s5_scripts.sh` → 退出码 `0`，输出 `[PASS] S5 shell and README contracts`，未破坏 S5 入口与 README 契约；
- 结论：Task 4 的窗口入口、运行脚本、参数错误前置退出、资源清理、进度字段和 README 说明均已通过定向验证；尚未执行真实 Kafka+MySQL 与 YARN。

### 2026-12-16：Task 5 真实 Kafka+MySQL 集成首次尝试（失败与根因）

- 集群检查：`bash scripts/cluster.sh start` → 退出码 `0`，HDFS、YARN、ZooKeeper、Kafka、MySQL 均正常；
- 集成命令：`PYTHONPATH=src RUN_S6_INTEGRATION=1 PYSPARK_PYTHON="$PWD/.venv/bin/python" PYSPARK_DRIVER_PYTHON="$PWD/.venv/bin/python" .venv/bin/python -m pytest tests/integration/test_s6_windows.py -q -s` → 退出码 `1`，`1 failed, 218 warnings in 445.96s (0:07:25)`；
- 失败位置：`_tree_fingerprint(checkpoint_main)` 中的 `assert root.is_dir()`；
- 失败前已实际通过：Run A 未完成窗口未写 MySQL（计数 `0`）；Run B1 同 checkpoint 仅处理新增 `1` 条重复消息且仍无窗口输出；Run B2 追加更晚事件推进 Watermark 后仅写入 `2` 个已完成窗口，重复事件未重复计数；Run C 迟到事件未进入结果，progress 观察到 `numRowsDroppedByWatermark > 0`，MySQL 仍为 `2` 行且指标与预期一致；
- 根因核实：`hdfs getconf -confKey fs.defaultFS` 输出 `hdfs://localhost:9000`；Spark 日志显示测试传入的绝对路径 `/tmp/.../checkpoint-main` 被解析为 `hdfs://localhost:9000/tmp/...`，而 `_tree_fingerprint()` 只检查本地文件系统，导致误报目录不存在；
- 影响范围：新 checkpoint 重放、改参重跑与旧 checkpoint 不变断言在本次运行中尚未执行；窗口聚合、迟到丢弃与幂等写入的前置断言已实际通过；
- Ruling：集成测试的临时 checkpoint 改用 `file://` URI，并在文件指纹函数中将其解析回本地路径 — 既隔离测试目录又避免受 Spark 默认 HDFS 文件系统影响，不修改 S6 生产入口行为 — 若判断有误，代价是该集成测试只直接覆盖 local `file://` checkpoint，生产默认 checkpoint 的 HDFS 路径由真实 YARN 运行另行验证。

### 2026-12-16：Task 5 `file://` checkpoint 修复与真实 Kafka+MySQL 集成（GREEN）

- 探针命令：使用本地 Spark `rate` 源、`file://` checkpoint 与 Parquet sink 执行一次 `availableNow` 查询 → 退出码 `0`，输出 `checkpoint_local_exists=True`、`commits_exist=True`；
- 根因修复仅改集成测试：三个临时 checkpoint 改为 `tmp_path.as_uri()`，`_tree_fingerprint()` 将 `file://` URI 解析回本地路径；未修改 S6 生产代码或配置；
- 复测命令：`PYTHONPATH=src RUN_S6_INTEGRATION=1 PYSPARK_PYTHON="$PWD/.venv/bin/python" PYSPARK_DRIVER_PYTHON="$PWD/.venv/bin/python" .venv/bin/python -m pytest tests/integration/test_s6_windows.py -q` → 退出码 `0`，`1 passed, 218 warnings in 491.94s (0:08:11)`；
- 实际覆盖并通过：Run A 未完成窗口不写 MySQL；Run B1 同 checkpoint 仅处理新增 1 条重复消息且无输出；Run B2 恢复状态并推进 Watermark 后只写 2 个已完成窗口，重复事件未重复计数；Run C 迟到事件丢弃且 progress 有 `numRowsDroppedByWatermark > 0`；新 checkpoint 重放同批事件窗口再输出但 MySQL 新增为 0；改参使用新 checkpoint 得到 2 个 5 秒窗口且 MySQL 总数 4；旧 checkpoint 文件指纹保持不变；测试结束后清理临时 topic 与测试 `model_version` 的 MySQL 行。

### 2026-12-16：Task 5 YARN 窗口 `--once` 首次运行（YARN 成功，校验脚本比较错误）

- 通过 `scripts/run_window.sh configs/yarn.yaml --checkpoint-path hdfs://localhost:9000/tmp/s6-yarn-checkpoint-<uuid> --once` 运行隔离的 YARN 窗口单次作业；
- YARN 状态：`application_1797389235374_0001`，`FINISHED / SUCCEEDED`（`yarn application -status` 返回退出码 `0`）；
- MySQL 查询实际观察到该唯一 `model_version` 的 2 行窗口结果：`event_count` 均为 2，`default_count` 为 0/1，概率均值为 0.3/0.6000000000000001，风险计数分别为 1/1/0 与 0/1/1，与预期一致；
- 临时校验脚本在汇总断言处退出 `1`：把 MySQL 文本输出 `0.6000000000000001` 与字符串 `"0.6"` 做精确比较，属于校验脚本比较方式错误，不是 S6 代码或 YARN 作业失败；
- 临时资源清理已执行：删除唯一 topic、仅匹配该 `model_version` 的 MySQL 行，并精确删除该 HDFS checkpoint；
- 处理：下一次 YARN 验证改为按浮点容差比较，不修改 S6 代码与配置。

### 2026-12-16：Task 5 YARN 窗口 `--once` 复测（GREEN）

- 使用按浮点容差比较的隔离校验脚本重新执行 YARN 窗口 `--once` 验证 → 退出码 `0`；
- YARN 应用 ID：`application_1797389235374_0002`，最终状态 `FINISHED / SUCCEEDED`；
- MySQL 计数 `0 → 2`（增量 `2`）；批次摘要：`batch_summary_windows=2`、`batch_summary_mysql_inserted=2`；实际查询观察到该 `model_version` 的 `2` 行窗口结果；
- 临时 topic、该 `model_version` 对应的 MySQL 行和精确 HDFS checkpoint 均已清理；未修改 S6 生产代码与配置。

### 2026-12-16：Task 5 完整 pytest（GREEN）

- 命令：`.venv/bin/python -m pytest -q` → 退出码 `0`，`483 passed, 5 skipped, 340 warnings in 200.54s (0:03:20)`；
- 结论：S6 最终代码与配置下完整测试通过；该次运行未发生失败，无需修复。

### 2026-12-16：S6 临时资源清理与阶段收尾

- 已精确删除本次调试留下的 `/tmp/s6-checkpoint-probe-30_eqgvd`、`/tmp/s6-diag-v5iyotfm`、`/tmp/s6-probe-65ptn5e5`、`/tmp/s6-probe-a9yll7cx` 与本地 `/tmp/pytest-of-bieaz/pytest-6/test_real_s6_window_chain_wate0`；
- 清理后确认无 `s6-*` 临时目录及 `test_real_s6*` 目录残留；未触碰 S5 的 `/tmp/s5-yarn-checkpoint-*`；
- 阶段收尾：Task 1—Task 5 均已完成并记录真实验证；S6 状态更新为“待验收”，等待用户明确验收后再冻结日志并进入后续阶段。

## AI 辅助内容及人工验证方式

- 工具：Codex；
- 使用环节：阅读规范与现有实现、维护阶段状态与唯一开发日志、按已批准计划以 TDD 编写和验证 S6 代码；
- 辅助内容：测试、实现、定向验证、真实集成验证、问题定位与文档记录；
- 人工验证方式：用户已确认 S6 实现、开发日志与真实验证结果，并于 2026-12-16 明确验收、指示继续 S7；Git 提交授权仍由用户决定；
- 是否直接采用：用户已明确验收 S6 阶段结果并接受阶段交付。

## 用户验收记录

### 2026-12-16：用户验收与日志冻结

- 用户在当前对话中明确说明“s6已验收，接下来开发s7”；
- 依据本日志记录的实际验证结果（完整 pytest `483 passed, 5 skipped`；真实 Kafka+MySQL 集成 `1 passed`；YARN 单次运行 `FINISHED / SUCCEEDED`），S6 阶段状态由“待验收”更新为“已完成”；
- 本日志自本记录起冻结；后续仅允许追加明确标注的更正，不再修改既有开发事实；
- S6 实现、测试与文档包含在提交 `0140412`（`S6 Watermark 与窗口聚合实施计划`）；S7 图表与端到端联调自同日起启动。
