# S7 图表与端到端联调实验报告提纲

> 状态：待验收（开发期提纲；正式报告待用户验收并固定最终提交后撰写）
> 编写日期：2026-12-16
> 说明：按 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md` 维护；开发中只记录可核实事实，不创建 `reports/s7/evidence/`、编号日志或截图目录。

## 1. 实验目标与范围

- 目标：提供轻量、可离线运行的实时 Dashboard，只读展示 MySQL 中当前模型的在线预测与窗口统计，并验证真实 Kafka → S5 → prediction topic → S6 → MySQL → Flask Dashboard 完整链路。
- 范围内：`DashboardConfig`、只读 PyMySQL 查询层、Flask 路由与脱敏错误、本地 ECharts 页面与轮询、Dashboard 启动脚本、受控端到端演示脚本、README、真实集成、Flask 重启和改参重跑验证。
- 范围外：修改 S5 推理逻辑、S6 Watermark/窗口语义、Kafka 契约或 MySQL 表结构；Dashboard 写入 MySQL、启动 Spark/JVM、读取 staging 表；FastAPI、MLflow、Airflow、Docker、监控平台、登录权限、Node 构建链和 S8 交付材料。
- 关键边界：所有查询按 `config.model.model_version` 过滤；演示和集成测试只管理自建资源，不删除或重置既有 topic、checkpoint 与 MySQL 数据；不采集或保留项目截图。

## 2. 实验环境与基线

- 工作区：`/home/bieaz/credit-default-prediction`；分支 `main`；S7 启动基线 `HEAD=0140412`（`S6 Watermark 与窗口聚合实施计划`）；remote `origin`，`main` 与 `origin/main` 同步。
- 启动时已知环境：Python 3.11.18、PySpark 3.5.1、pytest 8.3.5、kafka-python 3.0.13、Spark 3.5.1、Hadoop/YARN 3.4.3、Kafka 3.2.1、MySQL 8.x、MySQL Connector/J 8.4.0。
- 运行依赖：已安装 Flask 3.1.2、PyMySQL[rsa] 1.1.2 并重新生成 `requirements.lock.txt`。
- 数据输入：MySQL 只读表 `stream_predictions` 与 `stream_window_metrics`，不读取 staging 表。
- 默认模型版本：按配置 `config.model.model_version` 读取，不以页面或接口参数指定。

## 3. 方案与接口

以下为已实现接口与口径：

- 配置：冻结 `DashboardConfig` 与向后兼容的 `AppConfig.dashboard`，校验主机、端口、轮询间隔和列表上限。
- 查询：`check_database()` 与 `fetch_dashboard_snapshot()` 使用短生命周期只读连接、固定 `SELECT` 和绑定参数；空库返回稳定结构，异常信息脱敏。
- HTTP：`create_app()` 提供 `/`、`/healthz`、`/api/dashboard`；成功返回固定快照结构，`Cache-Control: no-store`，数据库不可用时返回通用 `503`。
- 页面：本地 ECharts 静态资源；展示当前模型/刷新时间/数据库状态、指标卡、风险分布、最近窗口趋势、最新窗口和最近预测；轮询同一时间只允许一个在途请求，动态文本使用 `textContent`。
- 运行与联调：`scripts/run_dashboard.sh` 只启动 Web 服务；`scripts/run_e2e_demo.sh` 编排本地演示并只终止自有子进程；真实集成使用隔离 topic、checkpoint、`application_id` 与事件时间区间。

## 4. 验收验证项

- Task 1：Dashboard 配置默认值、YAML 兼容和非法值；空库、多模型过滤、排序、LIMIT 绑定、仅读查询、只读连接、错误脱敏。
- Task 2：HTML 与本地资源、空/非空快照、固定 JSON 结构、健康检查、状态码、禁止缓存、轮询配置、错误保留上次快照和动态内容安全渲染约定。
- Task 3：脚本帮助、参数校验、禁止密码与 `set -x`、禁止清理资源、Dashboard 不调用 Spark、演示脚本子进程管理和 README 命令一致性。
- Task 4：真实 Kafka → S5 → prediction topic → S6 → MySQL → Flask API；数值与 MySQL 一致；Flask 重启后可继续读取；新 checkpoint 改参重跑后新旧窗口可见；本地浏览器离线加载与轮询确认（不保留截图）。
- 代码和配置稳定后执行一次真实 S7 集成测试与一次最终完整 pytest，并记录实际命令、退出码和计数。

## 5. 开发期已核实结果

- 2026-12-16 启动核对：S6 已获用户明确验收并冻结日志；S7 计划进入执行；当前 Git 分支 `main`、`HEAD=0140412`；启动时 Flask、PyMySQL 尚未安装；尚未执行 S7 产品代码测试或真实联调。
- 2026-12-16 Task 1：依赖安装退出码 `0`；定向测试 `.venv/bin/python -m pytest tests/test_dashboard_queries.py tests/test_config.py -q` 退出码 `0`，`211 passed in 0.64s`；确认配置默认/兼容/非法值、只读 SQL、模型过滤、LIMIT 绑定、窗口升序、空库补齐和错误脱敏。
- 2026-12-16 Task 2：补充 CLI 测试后首次执行 `tests/test_dashboard_app.py` 为 `2 failed, 8 passed`（`dashboard.app.main` 缺失）；恢复 CLI 后执行 `.venv/bin/python -m pytest tests/test_dashboard_app.py -q`，退出码 `0`，`10 passed in 0.21s`。验证 `/`、`/healthz`、`/api/dashboard`、离线本地 ECharts 5.6.0 资源、空/非空快照、禁止缓存、数据库错误脱敏、CLI 参数覆盖和前端防重叠/安全渲染契约。
- 2026-12-16 Task 3：契约测试首次因演示脚本包含被禁止的初始化脚本名而退出 `1`；随后 YARN 配置预检因缺少 `PYTHONPATH` 返回 `1`，将项目环境导出前移后执行 `bash tests/test_s7_scripts.sh` 退出码 `0`，输出 `[PASS] S7 shell and README contracts`；`bash -n scripts/run_dashboard.sh scripts/run_e2e_demo.sh` 退出码 `0`。验证了两个脚本的帮助、参数退出码、不启动 Spark/不清理共享资源约束，以及 README 的 S7 命令与恢复说明。
- 2026-12-16 Task 4 真实集成：执行 `RUN_S7_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_s7_e2e.py -q`，退出码 `0`，`1 passed, 218 warnings in 581.93s (0:09:41)`。真实 Kafka → S5 → prediction topic → S6 → MySQL → Flask 链路产生 `11` 条预测与 `4` 个已完成窗口，API 与 MySQL 数据一致；Flask 重启后除 `generated_at` 外快照一致；新 checkpoint 与 `5 seconds/10 seconds` 参数产生两个新窗口，旧的两个 10 秒窗口保留；无头 Firefox 验证本地 ECharts 渲染、轮询刷新且无外部资源请求。
- 2026-12-16 演示竞态与修复：首次本地演示（后缀 `d06b5895e6c2`）在固定等待后回放时，producer 早于 S5/S6 流查询记录 `latest` 初始 offset，导致 40 条事件全被跳过（raw offset `40`、prediction offset `0`、MySQL 四表均为 `0`）；清理临时资源后，先写 Shell RED 契约（退出 `1`，`[FAIL] demo --help must mention: 流查询`），再将 `run_e2e_demo.sh` 改为等待 Dashboard 健康检查及 S5/S6 流查询初始化、检查子进程存活，并将 `--startup-timeout` 默认值从 `60` 调为 `180`；修复后 `bash tests/test_s7_scripts.sh` 退出 `0`。
- 2026-12-16 修复后本地演示：隔离后缀 `c203242eed28` 的真实命令退出码 `0`，回放 `40` 条、`failed=0`、`throughput_messages_per_second=91.96`，脚本输出 `observed_predictions=40 observed_windows=0 baseline_predictions=0 baseline_windows=0`；临时 raw offset `40`、prediction/smoke offset `0`，MySQL 预测/窗口/stage 预测/stage 窗口分别为 `40/0/40/0`；默认 topic offset 保持 `110/0/5`。脚本成功条件为预测或窗口任一增量，本轮不以该演示宣称产生窗口；临时 topic、目录与 MySQL 行均已清理。
- 2026-12-16 最终完整测试：代码与配置稳定后执行 `.venv/bin/python -m pytest -q`，退出码 `0`，`540 passed, 6 skipped, 340 warnings in 234.71s (0:03:54)`；此后仅修改文档，未重复 pytest。

## 6. 边界、限制与风险

- Dashboard 只读 MySQL；连接或查询故障返回通用 `503`，不向 API 或日志泄漏 SQL、连接串、密码或堆栈。
- Dashboard 不启动 Spark/JVM，页面不依赖 CDN 或外网；ECharts 静态资源需记录版本与许可。
- `run_e2e_demo.sh` 使用 `latest` offset 时必须等流查询初始化后再回放；脚本通过日志就绪标记或 checkpoint `offsets/0` 检查规避竞态，但仍依赖 Kafka 和 Spark 正常启动。
- 本地演示脚本以预测数或窗口数任一增量作为通过条件；只观察到预测增量时，不能据此声称窗口结果已经出现，完整窗口链路由真实集成测试覆盖。
- 修改 `window_duration` 或 `watermark_delay` 必须使用新 checkpoint 与隔离事件区间；脚本不得自动删除或重置 checkpoint。
- 改回放速率不改变幂等主键，无法保证新增可见行；演示脚本在无增量时须在超时前明确失败并提示可能原因。
- 不提交 `.env`、原始数据、JAR、模型、checkpoint、截图或其他大产物。

## 7. AI 使用声明与验收

- AI 使用：阅读规范与现有实现、按已批准 S7 计划以 TDD 编写测试与代码、执行定向/完整/真实集成验证、修复失败并维护唯一开发日志与本提纲。
- 人工验证：用户已验收 S6 并指示启动 S7；S7 实现与验证已完成并保持“待验收”，等待用户复核与明确验收。
- 验收后：固定最终提交，按最终配置复验并据实撰写正式实验报告；当前未获授权，不执行 `git commit`。
