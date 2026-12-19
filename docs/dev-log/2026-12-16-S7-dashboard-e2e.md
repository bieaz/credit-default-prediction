# S7 图表与端到端联调开发日志

> 状态：待验收
> 阶段：S7 图表与端到端联调
> 启动日期：2026-12-16
> 开发基线：`main` 分支 `HEAD=0140412`（`S6 Watermark 与窗口聚合实施计划`）
> 计划：`docs/superpowers/plans/2026-12-16-S7-dashboard-e2e.md`
> 实验报告提纲：`reports/s7/experiment-report-outline.md`
> 状态核对：当前本地提交 `04e5756` 已包含 S7 实现、测试与文档；S7 仍待用户明确验收。

## 启动核对与范围

- 用户于 2026-12-16 明确说明“s6已验收，接下来开发s7”；
- 启动时实际 Git 状态：分支 `main`，`HEAD=0140412`，`main` 与 `origin/main` 同步；未提交范围为 S6 验收文档更新前的 S7 计划、计划索引与项目状态文档，以及本会话新增的验收/启动文档；
- 本阶段只实现 S7：只读 Dashboard 查询层、Flask JSON API、完全离线 ECharts 页面、Dashboard 与端到端演示脚本，以及真实 Kafka → S5 → prediction topic → S6 → MySQL → Flask 完整链路验证；
- 保留 S5 推理、S6 Watermark/窗口语义、Kafka 契约、既有 topic 与 MySQL 表结构；Dashboard 不启动 Spark/JVM、不读取 staging 表、不写数据库；
- 不实现课程交付材料或 FastAPI、MLflow、Airflow、Docker、监控平台、登录权限、Node 构建链；不采集或保存项目截图；
- 采用 TDD：每个任务先写失败测试并观察 RED，再做最小实现至 GREEN，并在验证当时把实际命令、退出码、计数与失败修复写入本日志；
- 工作区决策：继续在当前 `main` 工作区实施，不触碰既有 `.worktrees/`；
- Git 决策：当前未获得用户在本对话中的提交授权，不执行 `git commit`；不推送或合并。

## 任务进度

- [x] Task 1：Dashboard 依赖、配置与只读查询层
- [x] Task 2：Flask API 与 ECharts 页面
- [x] Task 3：启动脚本、端到端演示脚本与 README
- [x] Task 4：真实端到端联调、恢复与改参验证

## 接口变更记录

| 接口 | 变更前 | 变更后 | 影响模块 | 兼容处理 | 验证方法 |
| --- | --- | --- | --- | --- | --- |
| `DashboardConfig` / `AppConfig.dashboard` | 无 Dashboard 配置 | 冻结配置类，默认 `127.0.0.1:8050`、轮询 `2000ms`、预测/窗口上限 `10/12`；校验 host、端口、轮询和上限 | `credit_default.config`、`configs/local.yaml`、`configs/yarn.yaml`、Dashboard 入口 | 旧 YAML 缺少 `dashboard` 节时使用默认值；既有字段不变 | `.venv/bin/python -m pytest tests/test_config.py -q`（包含于 Task 1 定向测试） |
| `dashboard.queries.check_database` / `fetch_dashboard_snapshot` / `DashboardDatabaseError` | 无 Dashboard 查询层 | 新增短生命周期只读 PyMySQL 连接、固定 SELECT、当前模型过滤、绑定 limit、固定快照结构、通用脱敏数据库错误 | `dashboard.queries`、后续 `dashboard.app`、S7 集成验证 | 纯新增；不导入 PySpark、`mysql_io` 或 `schemas`，不访问 staging 表 | `.venv/bin/python -m pytest tests/test_dashboard_queries.py -q`（包含于 Task 1 定向测试） |
| `dashboard.app.create_app` / `/`、`/healthz`、`/api/dashboard` | 无 HTTP 与页面入口 | 新增 Flask 工厂，三个只读路由；API 返回固定快照并设置 `Cache-Control: no-store`，数据库异常统一返回 `503 {"error":"database_unavailable"}`；CLI 支持 `--config`、`--host`、`--port` | `dashboard.app`、`dashboard/templates`、`dashboard/static`、运行入口 | 纯新增；页面只用本地 ECharts 5.6.0 资源，不依赖 CDN | `.venv/bin/python -m pytest tests/test_dashboard_app.py -q` |
| `scripts/run_dashboard.sh` / `scripts/run_e2e_demo.sh` | 无统一 Dashboard 与本地联调入口 | 新增可执行 Shell 入口：前者只启动 Flask；后者校验本地配置与参数、编排自有 Flask/S5/S6 进程、以独立 checkpoint 和隔离回放时间等待 Dashboard 增量，并在退出时只停止自有子进程 | `scripts`、`README.md`、Dashboard/S5/S6 既有入口 | 纯新增；`run_e2e_demo.sh` 对非 local `spark.master` 返回 `2`；不修改或清理 topic、checkpoint、MySQL | `bash tests/test_s7_scripts.sh`、`bash -n scripts/run_dashboard.sh scripts/run_e2e_demo.sh` |
| `scripts/run_e2e_demo.sh` 启动就绪与 checkpoint URI 契约 | 启动 S5/S6 后固定等待 10 秒即回放；`--startup-timeout` 默认 60 秒；本地路径与 `file://` checkpoint 的处理口径不一致 | 移除固定 `sleep`，等待 Dashboard 健康检查和 S5/S6 流查询就绪（日志出现 `KafkaMicroBatchStream: Initial offsets:` 或 checkpoint 已有 `offsets/0`），并持续检查子进程存活；`--startup-timeout` 默认改为 180 秒；本地路径与 `file://` URI 统一解析为本地检查路径和 Spark URI | `scripts/run_e2e_demo.sh`、`tests/test_s7_scripts.sh`、`README.md` | CLI 参数名和 `--starting-offsets latest` 语义不变；仅延长默认启动等待，可用 `--startup-timeout` 覆盖；增加本地路径/`file://` 兼容 | `bash -n scripts/run_e2e_demo.sh`、`bash tests/test_s7_scripts.sh`、真实 S7 集成测试 |

## 开发过程记录

### 2026-12-16：S7 启动核对与文档准备

- 已阅读 `AGENTS.md`、`docs/PROJECT_STATE.md`、`docs/dev-log/INDEX.md`、S6 唯一开发日志、S7 实施计划、总体设计 S7 相关章节、总路线图 S7 章节与 当时的实验报告写作规范（该规范文件后来已删除）；
- 已核对当前工具环境：`.venv/bin/python` 为 Python `3.11.18`，`pip 26.3.1`，`uv` 位于 `/home/bieaz/.local/bin/uv`；启动时 Flask、PyMySQL 尚未安装；
- 已记录用户对 S6 的明确验收并冻结 S6 开发日志；S7 计划与开发日志状态更新为“进行中”；
- 本阶段唯一开发日志已建立，后续验证事实按任务追加，不创建 `reports/s7/evidence/`、编号日志或截图目录。

### 2026-12-16：Task 1 Dashboard 依赖、配置与只读查询层

- 依赖安装：执行 `UV_DEFAULT_INDEX=https://pypi.tuna.tsinghua.edu.cn/simple uv pip install --python .venv/bin/python Flask==3.1.2 'PyMySQL[rsa]==1.1.2'`，退出码 `0`；随后执行 `.venv/bin/python -m pip freeze | LC_ALL=C sort > requirements.lock.txt`，退出码 `0`，锁定文件已更新；
- RED：执行 `.venv/bin/python -m pytest tests/test_dashboard_queries.py tests/test_config.py -q`，退出码 `2`，收集阶段因 `dashboard.queries` 与 `DashboardConfig` 尚不存在而失败，符合预期；
- 实现：新增 `DashboardConfig`、`AppConfig.dashboard`、`_load_dashboard_config()`，更新两份配置样例；创建 `dashboard/__init__.py` 与 `dashboard/queries.py`，实现只读连接、四类固定查询、空库归一化、窗口升序输出、脱敏错误与输入校验；
- GREEN：执行 `.venv/bin/python -m pytest tests/test_dashboard_queries.py tests/test_config.py -q`，退出码 `0`，结果 `211 passed in 0.64s`；
- 结论：Task 1 完成；查询层不导入 PySpark、`mysql_io` 或 `schemas`，仅访问 `stream_predictions` 与 `stream_window_metrics`，旧配置兼容性测试通过。

### 2026-12-16：Task 2 Flask API 与 ECharts 页面

- RED/修复：补充 CLI 参数契约测试后执行 `.venv/bin/python -m pytest tests/test_dashboard_app.py -q`，退出码 `1`，结果 `2 failed, 8 passed`；两项均因 `dashboard.app.main` 缺失。随后恢复 `_build_parser()` 与 `main(argv=None)`，校验配置、host/port 覆盖及 `debug=False`、`use_reloader=False`；
- 实现：新增 `create_app(config, *, snapshot_loader=None)` 与 `/`、`/healthz`、`/api/dashboard`；新增本地 ECharts 5.6.0 离线页面、CSS 与 JavaScript。页面覆盖模型/刷新时间/数据库状态、五张指标卡、风险分布图、窗口趋势图、最新窗口九项指标和最近预测表；轮询使用 `setTimeout` 与 `inFlight` 防重叠，动态内容使用 `textContent`，数据库错误保留上次快照；
- ECharts 资源：`dashboard/static/vendor/echarts.min.js` 为本地文件，文件头标记 `ECharts 5.6.0` 与 `Apache-2.0`，文件大小 `1034178` 字节，当前 SHA-256 为 `9944f3efe75520f3ffc71da4b7716d9d91bcd6bbe4327afd3272dadd0b8208e2`；
- GREEN：执行 `.venv/bin/python -m pytest tests/test_dashboard_app.py -q`，退出码 `0`，结果 `10 passed in 0.21s`；
- 结论：Task 2 完成；HTML 所需路由与全部本地静态资源由 Flask 测试客户端成功加载，无外链/CDN，API 契约与错误脱敏通过。

### 2026-12-16：Task 3 启动脚本、端到端演示脚本与 README

- RED：执行 `bash tests/test_s7_scripts.sh`，退出码 `1`，输出 `[FAIL] run_e2e_demo.sh must not stop the cluster or delete/reset shared resources`；原因是演示脚本的 topic 缺失提示包含被测试禁止的初始化脚本名，README 也尚未补齐 S7 契约；
- 修复：将 topic 缺失提示改为要求按 README 手动初始化；为 README 增加 S7 当前状态、启动前置条件、`http://127.0.0.1:8050`、单独启动 Dashboard、完整 `run_e2e_demo.sh` 参数、YARN 单次运行路径、Flask 重启、改参新 checkpoint、无增量处理与 opt-in 集成测试命令；
- RED/修复（预检环境）：再次执行契约测试时，退出码 `1`，输出 `[FAIL] demo YARN config must exit 2, got 1`；直接运行 `bash scripts/run_e2e_demo.sh configs/yarn.yaml` 观察 Python 预检因缺少 `PYTHONPATH` 报 `ModuleNotFoundError: No module named 'credit_default'`。将 `CREDIT_DEFAULT_PROJECT_ROOT` 与 `PYTHONPATH` 导出前移到 Python 配置预检之前，并移除后置重复导出；
- GREEN：执行 `bash -n scripts/run_dashboard.sh scripts/run_e2e_demo.sh`，退出码 `0`；执行 `bash tests/test_s7_scripts.sh`，退出码 `0`，输出 `[PASS] S7 shell and README contracts`；
- 结论：Task 3 完成；参数与 YARN 配置错误均在启动任何工具前以退出码 `2` 返回，Dashboard 脚本不调用 Spark，演示脚本不停止集群、不删除或重置共享资源。

### 2026-12-16：Task 4 真实端到端集成、重启与改参验证

- 命令：`RUN_S7_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_s7_e2e.py -q` → 退出码 `0`，结果 `1 passed, 218 warnings in 581.93s (0:09:41)`；
- 链路与数据：真实 Kafka 原始事件经 S5 写入 prediction topic、S6 窗口聚合写入 MySQL，再由真实 Flask 查询；最终该测试隔离 `model_version` 对应 MySQL `11` 条预测、`4` 个已完成窗口，Dashboard API 的计数、风险分布、窗口指标与最近预测和 MySQL 行一致；
- 重启与改参：停止并重新启动 Flask 后，除 `generated_at` 外快照相同；主阶段使用 `10 seconds/20 seconds` 得到两个 10 秒窗口，随后使用新 checkpoint 和 `5 seconds/10 seconds` 得到两个 5 秒窗口，最终合并为 `4` 个窗口且旧窗口保留；
- 浏览器与隔离：无头 Firefox 实际加载页面并确认本地 ECharts 渲染、每 500ms 轮询刷新、无外部资源请求；测试前后默认模型与既有测试外数据计数不变，结束后仅清理本轮唯一 topic、checkpoint 与测试标识对应的 MySQL 行；
- 失败与修复：接入隔离 `file://` checkpoint URI 后，演示脚本对本地路径和 URI 的检查口径不一致；统一 checkpoint 的本地路径解析与 Spark URI 输出后，真实集成测试通过；
- 结论：Task 4 真实链路、Dashboard 重启、浏览器轮询和改参新旧窗口共存均已有实际运行结果。

### 2026-12-16：首次真实演示失败与就绪竞态修复

- 失败现象：独立演示后缀 `d06b5895e6c2` 在固定等待后回放 40 条事件，S5/S6 采用 `--starting-offsets latest`，但 producer 在流查询记录初始 offset 前已完成发送；结果 raw topic offset `40`、prediction topic offset `0`，MySQL `stream_predictions` / `stream_window_metrics` 及对应 stage 表均为 `0`；
- 清理：删除本轮临时 `s7-demo-d06b5895e6c2` topic、`/tmp/s7-demo-d06b5895e6c2` 与探测临时目录；未改动默认 topic、checkpoint 与 MySQL 既有数据；
- RED：先为 `tests/test_s7_scripts.sh` 增加“流查询”就绪契约，执行 `bash tests/test_s7_scripts.sh` → 退出码 `1`，输出 `[FAIL] demo --help must mention: 流查询`；
- 修复：`scripts/run_e2e_demo.sh` 移除固定 `sleep 10`，在回放前等待 Dashboard 健康检查和 S5/S6 流查询就绪，并检查子进程存活；`--startup-timeout` 默认值由 `60` 调整为 `180`，帮助文本与 `README.md` 同步说明；保留 `latest` offset 语义；
- GREEN：执行 `bash -n scripts/run_e2e_demo.sh` → 退出码 `0`；执行 `bash tests/test_s7_scripts.sh` → 退出码 `0`，输出 `[PASS] S7 shell and README contracts`；
- 结论：`latest` 初始化竞态已在演示脚本中通过就绪等待消除，参数和共享资源边界未改变。

### 2026-12-16：修复后真实 S7 本地演示

- 命令（本地环境变量隔离临时 topic）：

```bash
SPARK_MASTER='local[2]' \
KAFKA_RAW_TOPIC='credit-applications-s7-demo-c203242eed28' \
KAFKA_PREDICTION_TOPIC='credit-predictions-s7-demo-c203242eed28' \
KAFKA_SMOKE_TOPIC='credit-applications-smoke-s7-demo-c203242eed28' \
bash scripts/run_e2e_demo.sh /tmp/s7-demo-c203242eed28/local.yaml \
  --stream-checkpoint 'file:///tmp/s7-demo-c203242eed28/stream-checkpoint' \
  --window-checkpoint 'file:///tmp/s7-demo-c203242eed28/window-checkpoint' \
  --window-duration '10 seconds' \
  --watermark-delay '20 seconds' \
  --replay-limit 40 \
  --replay-rate 0 \
  --replay-start-time '2026-12-18T13:35:52+08:00' \
  --port 46495
```

- 结果：退出码 `0`；回放 `succeeded=40`、`failed=0`、`throughput_messages_per_second=91.96`；脚本输出 `observed_predictions=40 observed_windows=0 baseline_predictions=0 baseline_windows=0` 与 `[PASS] S7 本地端到端演示通过；Dashboard URL: http://127.0.0.1:46495/`；
- 落库与 offset 核验：临时 raw topic 最新 offset `40`、prediction/smoke topic offset 均为 `0`；MySQL `stream_predictions=40`、`stream_window_metrics=0`、`stream_predictions_stage=40`、`stream_window_metrics_stage=0`；默认 topic offset 保持 `credit_applications=110`、`credit_predictions=0`、`credit_applications_smoke=5`；
- 边界：脚本的成功条件是预测数或窗口数任一出现增量，本次在 40 条预测可见后结束，因此本轮演示没有窗口结果；完整 S5→S6→窗口落库与新旧窗口共存的证据来自该轮真实集成测试；
- 清理：删除本轮临时 `s7-demo-c203242eed28` topic、`/tmp/s7-demo-c203242eed28`，以及该 `model_version=s7-demo-c203242eed28` 对应的 MySQL 行（预测 `40`、窗口 `0`、stage 预测 `40`、stage 窗口 `0`）；确认无残留 Spark/Flask/geckodriver/Firefox 进程。

### 2026-12-16：最终完整测试与待验收收口

- 命令：`.venv/bin/python -m pytest -q` → 退出码 `0`，结果 `540 passed, 6 skipped, 340 warnings in 234.71s (0:03:54)`；
- 说明：该次完整 pytest 在 S7 代码与配置稳定后执行；其后仅修改计划、开发日志、实验报告提纲、索引与项目状态文档，按项目约定不再重复 pytest；
- 结论：S7 Task 1—Task 4 的实现与验证完成，阶段状态保持“待验收”；等待用户明确验收，不提前开始后续阶段。

## AI 辅助内容及人工验证方式

- 工具：Codex；
- 使用环节：阅读规范与现有实现、维护 S6 验收与 S7 启动文档、按已批准 S7 计划以 TDD 编写和验证代码、定位并修复演示就绪竞态与 checkpoint URI 问题；
- 辅助内容：测试、实现、定向与完整测试、真实集成与本地演示、问题定位和文档记录；
- 人工验证方式：用户已明确验收 S6 并指示启动 S7；S7 的真实验证复核、阶段验收与 Git 提交授权仍由用户决定；
- 是否直接采用：当前交付为“待验收”，待用户复核 S7 结果后决定。
