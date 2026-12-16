# S7 图表与端到端联调实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 提供轻量、可离线运行的实时 Dashboard，只读展示 MySQL 中的在线预测与窗口统计，并通过真实 Kafka → Spark → MySQL → Dashboard 链路验证连续刷新、重启恢复和改参重跑。

**Architecture:** `dashboard/` 提供 Flask 应用、只读 PyMySQL 查询层和本地 ECharts 页面；后端每次请求使用独立只读连接查询当前模型版本，不启动 Spark、不写数据库。`scripts/run_dashboard.sh` 启动服务，`scripts/run_e2e_demo.sh` 编排本地演示并检查数据增量。S5 推理与 S6 窗口语义保持不变，端到端验证使用隔离 topic、checkpoint 和唯一测试标识，不触碰默认运行资源。

**Tech Stack:** Python 3.11、Flask 3.1.2、PyMySQL[rsa] 1.1.2、ECharts 5.6.0 本地静态资源、pytest 8.3.5、MySQL 8.x；真实集成沿用 PySpark 3.5.1、Spark Structured Streaming、Kafka 3.2.1、Hadoop/YARN 3.4.3 与 MySQL Connector/J 8.4.0。

**Spec:** `docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`

**关联接口与输入：** `stream_predictions` 与 `stream_window_metrics` 固定列、`RISK_BANDS=("LOW","MEDIUM","HIGH")`、`KAFKA_TIMESTAMP_FORMAT`、`load_config()`、`MYSQL_*` 环境变量、S4/S5/S6 运行脚本和 checkpoint 规则。

**执行状态：** Task 1—Task 4 已实现并完成定向测试、脚本契约、真实集成、本地演示与最终完整 pytest；S7 当前为“待验收”，等待用户明确验收，未执行 Git 提交，不启动 S8。

## 范围与非目标

- 本计划只推进 S7：只读 Dashboard、查询 API、轮询图表页、启动与端到端演示脚本、真实链路验证、重启与改参记录及演示说明。
- Dashboard 只读取 `stream_predictions` 和 `stream_window_metrics`，不读取 staging 表，不新增或修改 MySQL 表结构，不写入 MySQL。
- 不修改 S5 推理逻辑、S6 Watermark/窗口语义、Kafka 消息契约、topic 或 checkpoint 规则；真实集成若发现阻塞问题，先按单个真实问题定位，不顺手改阶段边界。
- 不实现 FastAPI、MLflow、Airflow、Docker、监控平台、登录权限、Node 构建链或复杂前端框架；不采集或保存项目截图。
- 运行脚本不创建、删除、清空或重置既有 Kafka topic/checkpoint；集成测试只清理本轮自己创建且名称唯一的临时资源。

## 关键接口与决策

### 1. 技术选型与配置

- 选择 **Flask + 服务端 JSON API + 本地 ECharts 静态文件**，不使用 CDN，保证课程演示无需外网且不引入前端构建流程；ECharts 文件记录版本与许可。
- MySQL 访问使用 `PyMySQL[rsa]` 只读连接，不为 Dashboard 启动 PySpark/JVM；`requirements.txt` 新增 `Flask==3.1.2`、`PyMySQL[rsa]==1.1.2` 并重新生成 `requirements.lock.txt`。
- `config.py` 新增冻结 `DashboardConfig`，带默认工厂字段 `AppConfig.dashboard`，默认值：

```yaml
dashboard:
  host: 127.0.0.1
  port: 8050
  poll_interval_ms: 2000
  recent_predictions_limit: 10
  recent_windows_limit: 12
```

- `DashboardConfig` 校验非空主机名、`1..65535` 端口、`500..60000` 毫秒轮询间隔和 `1..100` 的列表上限；旧 YAML 缺少 `dashboard` 节时保持可用。
- `dashboard/app.py` 提供 `create_app(config: AppConfig, *, snapshot_loader=None) -> Flask`；默认入口支持 `--config`、`--host`、`--port`，凭据只经现有 `load_config()` 从 `.env`/进程环境读取。

### 2. 只读查询与展示口径

- `dashboard/queries.py` 提供 `check_database(config: MySQLConfig) -> None` 和 `fetch_dashboard_snapshot(config: MySQLConfig, *, model_version: str, prediction_limit: int, window_limit: int) -> dict[str, object]`；每次请求新建一条只读连接，只执行固定 `SELECT`，不导入 `mysql_io` 或 PySpark，表名不含用户输入，查询参数使用绑定参数。
- 所有统计均按 `config.model.model_version` 过滤，页面明确显示当前模型版本；不混入其他模型或历史验证数据。计数、平均概率、最新预测时间和风险分布来自 `stream_predictions.risk_band` 的当前模型全量统计；窗口总数、最新窗口时间和窗口列表来自 `stream_window_metrics`。
- 顶栏显示当前模型、最后刷新时间与数据库状态；指标卡显示预测总数、当前模型平均违约概率、已完成窗口数、最新预测/窗口时间；图表显示 `LOW/MEDIUM/HIGH` 风险分布和按 `window_end` 升序的最近窗口平均违约概率/事件数；表格显示最新窗口九项指标和最近预测记录。
- `stream_predictions` 按 `prediction_time DESC, application_id DESC` 取最近记录；`stream_window_metrics` 按 `window_end DESC, window_start DESC` 取最近窗口，再按升序交给图表。两个时间列均为固定格式 ISO-8601 字符串，展示时保留原值。
- 空库返回零计数、`null` 平均值/时间、空列表；风险分布始终补齐 `LOW/MEDIUM/HIGH` 三个键。例外和数据库错误转换为不含 SQL、连接串、密码或堆栈的通用错误。

### 3. HTTP 契约与前端刷新

- `GET /` 返回单页图表；`GET /healthz` 检查 MySQL 连接及两张目标表存在，成功 `200`、失败 `503`；`GET /api/dashboard` 返回当前快照并设置 `Cache-Control: no-store`。
- `GET /api/dashboard` 的 200 JSON 固定为以下结构；窗口对象使用 `stream_window_metrics` 九列，预测对象使用 `stream_predictions` 九列：

```json
{
  "model_version": "s3-v1",
  "generated_at": "2026-12-16T12:00:00.000+08:00",
  "summary": {
    "prediction_count": 0,
    "avg_probability_default": null,
    "completed_window_count": 0,
    "latest_prediction_time": null,
    "latest_window_end": null
  },
  "risk_distribution": {"LOW": 0, "MEDIUM": 0, "HIGH": 0},
  "windows": [],
  "latest_window": null,
  "recent_predictions": []
}
```

- 数据库不可用时 API 和健康检查返回 `503`；API 响应体固定为 `{"error":"database_unavailable"}`，前端显示错误横幅并保留上一次成功画面，不让页面崩溃。
- 页面按配置间隔立即请求并轮询 `/api/dashboard`；同一时间只允许一个在途请求，刷新期间不重叠定时器。表格中的动态文本使用 `textContent`，不将数据库内容拼入 `innerHTML`。

### 4. 运行入口、演示与恢复验证

- `scripts/run_dashboard.sh [configs/local.yaml] [--host HOST] [--port PORT]` 校验配置与虚拟环境后启动 Flask；不自动初始化 MySQL、不修改数据库、不输出密码，也不使用 `set -x`。
- `scripts/run_e2e_demo.sh` 仅面向本地 `spark.master`，要求 Kafka/MySQL、三个 topic 和 10 张表已就绪；启动自有 Flask 服务，再使用显式独立的 S5/S6 demo checkpoint 和 `--starting-offsets latest` 启动自有流进程；待 Flask 健康检查通过，且 S5/S6 流查询完成初始化（日志出现 `KafkaMicroBatchStream: Initial offsets:`，或既有 checkpoint 已有 `offsets/0`）后，回放有限事件，并确保事件数量足以推进 Watermark、完成至少一个窗口；随后轮询 `/api/dashboard` 确认新预测或新窗口出现。脚本只停止自己启动的 Flask 与流进程，绝不停止集群或清理 topic/checkpoint；无数据增量时应在超时前明确失败并说明可能是幂等键已存在。
- 演示脚本支持透传 `--replay-limit`、`--replay-rate`、`--replay-start-time`、`--stream-checkpoint`、`--window-checkpoint`、`--window-duration`、`--watermark-delay` 和超时参数；`--replay-start-time` 为本轮提供隔离的 `event_time` 区间，不修改仓库配置。修改窗口参数再次运行时，必须使用新 checkpoint；只改回放速率不改变幂等主键，不能保证新增可见行。
- 真实集成测试使用唯一临时 topic、临时 checkpoint、唯一 `application_id` 与隔离 `event_time` 区间，依次运行真实 S5/S6 应用写入 MySQL，再启动真实 Flask 服务查询；验证 API 数值后重启 Flask，确认无内存状态也能继续读取同一数据；再以新 checkpoint 和不同窗口参数运行 S6，确认 Dashboard 同时看到新旧窗口结果。

## 任务

S7 正式启动后只维护唯一开发日志和实验报告提纲；每个任务经定向验证后追加一条事实记录，不创建 evidence 或截图目录。

### Task 1：Dashboard 依赖、配置与只读查询层

**Outcome:** Dashboard 可在不启动 Spark 的情况下读取当前模型版本的预测和窗口统计，并对空库、多模型和数据库故障给出稳定结果。

**Files:**
- Modify: `requirements.txt`, `requirements.lock.txt`, `src/credit_default/config.py`, `configs/local.yaml`, `configs/yarn.yaml`, `tests/test_config.py`
- Create: `dashboard/__init__.py`, `dashboard/queries.py`, `tests/test_dashboard_queries.py`

**关键行为与接口:** 新增 `DashboardConfig`/`AppConfig.dashboard` 与上述校验范围；实现 `check_database()`、`fetch_dashboard_snapshot()` 及安全异常。查询只访问 `stream_predictions` 和 `stream_window_metrics`，按配置模型版本过滤并严格限制返回条数。

**Targeted verification:** `.venv/bin/python -m pytest tests/test_dashboard_queries.py tests/test_config.py -q`。覆盖空库、零补齐、排序、LIMIT 绑定、仅选当前模型、只读 SQL、错误不泄漏密码。

**Completion condition:** 查询层单测全部通过，旧 YAML 与现有 `AppConfig` 调用保持兼容。

### Task 2：Flask API 与 ECharts 页面

**Outcome:** 用户可在浏览器打开 Dashboard，看到指标卡、风险分布、窗口趋势、最新窗口和最近预测，并按 2 秒节奏自动刷新。

**Files:**
- Create: `dashboard/app.py`, `dashboard/templates/index.html`, `dashboard/static/dashboard.css`, `dashboard/static/dashboard.js`, `dashboard/static/vendor/echarts.min.js`（含版本/许可说明）
- Create: `tests/test_dashboard_app.py`

**关键行为与接口:** `create_app()` 注册 `/`、`/healthz`、`/api/dashboard`；注入 `snapshot_loader` 便于单测。API 严格实现上述 JSON 契约、`no-store` 与通用 `503` 错误；页面完全使用本地静态资源，空数据有明确占位，数据库错误保留上次快照。

**Targeted verification:** `.venv/bin/python -m pytest tests/test_dashboard_app.py -q`。覆盖 HTML 入口、本地资源路径、空/非空快照、状态码、响应字段、禁止缓存、错误脱敏、轮询配置传递和动态表格安全渲染约定。

**Completion condition:** Flask 测试客户端下全部路由与前端契约通过，页面无需外部网络即可加载。

### Task 3：启动脚本、端到端演示脚本与 README

**Outcome:** 课程演示可通过明确命令启动 Dashboard，并用一个受控脚本回放数据、观察页面刷新和改参重跑。

**Files:**
- Create: `scripts/run_dashboard.sh`, `scripts/run_e2e_demo.sh`, `tests/test_s7_scripts.sh`
- Modify: `README.md`

**关键行为与接口:** 两个脚本均提供 `--help`、先在提交/启动前完成参数校验；`run_dashboard.sh` 只启动 Web 服务，`run_e2e_demo.sh` 按第 4 节规则编排本地演示并安全退出。README 增加 S7 启动前置条件、Dashboard 地址、完整演示顺序、现有 S5/S6 YARN 命令的演示路径、重启步骤、改参示例、checkpoint 复用边界和无增量时的处理。

**Targeted verification:** `bash tests/test_s7_scripts.sh` 与 `bash -n scripts/run_dashboard.sh scripts/run_e2e_demo.sh`。覆盖帮助文本、参数错误退出码、禁止密码/`set -x`、禁止清理资源、Dashboard 不调用 Spark、演示脚本仅终止自有子进程与 README 命令一致性。

**Completion condition:** Shell 契约通过，参数错误不会启动服务或修改 MySQL/Kafka/checkpoint。

### Task 4：真实端到端联调、恢复与改参验证

**Outcome:** 在真实 Kafka、Spark S5/S6、MySQL 和 Flask 之间证明连续数据链路、Dashboard 重启和窗口改参均可验证，并形成 S7 过程记录与报告提纲。

**Files:**
- Create: `tests/integration/test_s7_e2e.py`
- Create only after S7 officially starts: `docs/dev-log/YYYY-MM-DD-S7-dashboard-e2e.md`（按实际启动日命名）, `reports/s7/experiment-report-outline.md`（按 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md` 维护）
- Modify: `docs/dev-log/INDEX.md`, `docs/PROJECT_STATE.md`

**关键行为与验证:**
- 新增 `RUN_S7_INTEGRATION=1` opt-in 真实集成测试，复用 S4/S5/S6 的真实运行入口和隔离资源模式；测试结束仅清理本轮唯一 topic、checkpoint 与测试标识对应的 MySQL 行，不触碰默认数据。
- 验证 Kafka 原始事件经真实 S5 预测、S6 窗口聚合写入 MySQL 后，Flask `/api/dashboard` 返回正确模型版本、计数、风险分布、窗口指标和最近预测；数值与 MySQL 实际行一致。
- 停止并重新启动 Flask 服务，确认相同 MySQL 数据仍可显示；使用新 checkpoint 和不同 `window_duration`/`watermark_delay` 重跑隔离事件，确认 Dashboard 能看到新窗口且旧数据未被删除。
- 使用本地浏览器实际打开页面确认图表随轮询刷新且不依赖外网；不保存截图、不创建 `reports/s7/evidence/` 或编号日志。
- 代码和配置稳定后执行一次真实集成测试、一次完整 pytest；若之后仅修改规划或日志，不重复 pytest。开发日志记录实际命令、退出码、行数、失败修复、接口前后变化和 AI 使用声明。

**Completion condition:** 真实链路、Dashboard 重启、改参重跑、被影响的定向测试和最终完整 pytest 均有实际结果；S7 保持“待验收”，等待用户明确验收，不自动开始 S8。

## Acceptance Criteria

- [x] S7 仅在用户明确验收 S6 后启动，未修改 S5 推理、S6 Watermark/窗口语义或既有 MySQL 表结构。
- [x] Dashboard 只读连接 MySQL，无 Spark 依赖、无数据库写入、密码不出现在配置样例、日志、API 或页面中。
- [x] 页面可离线加载，按配置轮询，完整展示当前模型指标、风险分布、窗口趋势、最新窗口和最近预测，并正确处理空库/数据库故障。
- [x] 真实 Kafka → S5 → prediction topic → S6 → MySQL → Flask API 链路通过；Dashboard 重启后仍能展示同一 MySQL 数据。
- [x] 使用新 checkpoint 修改窗口参数后，隔离重跑产生的新窗口可在 Dashboard 观察到，且未清空或重置既有 topic、checkpoint 和 MySQL 数据。
- [x] `run_dashboard.sh`、`run_e2e_demo.sh` 的契约与真实演示可用，README 包含可复现命令和故障恢复说明。
- [x] 定向测试、Shell 契约、真实 S7 集成和最终完整 pytest 的实际命令与结果写入 S7 唯一开发日志；未创建 evidence、编号日志或截图目录。
- [x] 阶段收尾更新必要索引与项目状态，用户验收前不标记 S7 完成，不执行 `git commit`。
