# 项目文档导航

本文件是项目文档的唯一导航入口。新会话按以下顺序恢复上下文：

1. `docs/PROJECT_STATE.md`：当前阶段、状态、验证基线、阻塞项和下一步的唯一来源；
2. `docs/dev-log/INDEX.md` 与当前阶段的唯一开发日志；
3. `docs/superpowers/plans/INDEX.md` 与当前阶段计划；
4. `docs/BACKLOG.md`：尚未进入阶段实现的事项；
5. `docs/superpowers/specs/` 与 `docs/data/`：已确认的总体设计和数据契约；
6. 当前阶段实验报告提纲：`reports/<stage>/experiment-report-outline.md`。

## 目录结构

```text
docs/
├── README.md
├── PROJECT_STATE.md
├── BACKLOG.md
├── data/
│   └── credit-default-data.md
├── dev-log/
│   ├── README.md
│   ├── INDEX.md
│   ├── TEMPLATE.md
│   └── YYYY-MM-DD-SX-stage-name.md
└── superpowers/
    ├── specs/
    │   └── 2026-12-12-credit-default-spark-framework-design.md
    └── plans/
        ├── INDEX.md
        ├── 2026-12-12-credit-default-master-roadmap.md
        └── YYYY-MM-DD-SX-stage-name.md
```

报告提纲和程序生成的运行产物位于仓库根目录 `reports/`，不放在 `docs/` 下。

## 文档职责

| 文件或目录 | 职责 | 更新方式 |
|---|---|---|
| `PROJECT_STATE.md` | 当前阶段、状态、有效接口、验证基线、风险和下一步 | 仅在阶段状态、范围、验证结果或下一步变化时更新 |
| `BACKLOG.md` | 已明确但尚未进入实现的事项 | 新事项确认后追加；进入阶段或完成后移出 |
| `dev-log/` | 每个阶段一份连续开发记录 | 阶段内修订；验收后冻结，只允许带日期的更正 |
| `dev-log/INDEX.md` | 阶段日志状态与链接 | 与阶段验收状态同步 |
| `superpowers/specs/` | 经确认的总体设计基线 | 重大设计变化时更新，并保留变更说明 |
| `superpowers/plans/` | 阶段实施计划与总路线图 | 计划阶段维护；执行后作为历史方案保留 |
| `superpowers/plans/INDEX.md` | 阶段计划状态与链接 | 与阶段验收状态同步 |
| `data/` | 数据来源、Schema、清洗、划分和回放契约 | 数据契约变化时更新 |
| `reports/<stage>/experiment-report-outline.md` | 阶段实验报告提纲 | 开发中维护，阶段验收后用于正式报告 |

## 文档生命周期

- 活跃文档：描述当前有效规则、设计、数据和入口，不得引用已删除文件或旧证据目录。
- 开发日志：阶段内持续修订；验收后冻结，后续更正必须明确标注日期和原因。
- 历史计划：保留批准时的任务和验收方案；执行结果、最终状态和提交以 `PROJECT_STATE.md` 与索引为准。
- 当前归档状态：S0—S6 开发日志、阶段计划和报告提纲已统一冻结；S7 仍待验收，活动入口保持可更新。

## 状态取值

阶段状态统一使用以下五种取值：

- `未开始`
- `进行中`
- `待验收`
- `已完成`
- `已阻塞`

阶段只有在验证结果已记录、阶段日志和索引已更新，且用户明确验收后，才能标记为 `已完成`。
