# 项目文档导航

本目录用于保存项目设计、开发过程、学习记录和阶段计划。新会话应按以下顺序恢复上下文：

1. `PROJECT_STATE.md`：当前项目状态，唯一“现在进行到哪里”的来源；
2. `dev-log/INDEX.md` 和当前阶段的唯一开发日志；
3. `superpowers/plans/INDEX.md` 和当前阶段详细计划；
4. 当前阶段日志中记录的真实开放问题；
5. `BACKLOG.md` 中已明确但尚未进入当前阶段的事项；
6. `superpowers/specs/` 中的总体设计文档；
7. 关键工程决策记录：`docs/learning/report.md`。

## 目录职责

```text
docs/
├── README.md
├── PROJECT_STATE.md
├── BACKLOG.md
├── dev-log/
│   ├── README.md
│   ├── INDEX.md
│   ├── TEMPLATE.md
│   └── YYYY-MM-DD-SX-stage.md
├── learning/
│   ├── README.md
│   ├── report.md
│   ├── questions/
│   └── notes/
└── superpowers/
    ├── specs/
    └── plans/
        ├── INDEX.md
        ├── YYYY-MM-DD-master-roadmap.md
        └── YYYY-MM-DD-SX-stage.md
```

| 目录或文件 | 职责 | 更新方式 |
|---|---|---|
| `PROJECT_STATE.md` | 当前阶段、接口、阻塞项和下一步 | 每次工作结束更新为最新状态 |
| `BACKLOG.md` | 已明确但不在当前阶段实现的事项 | 新事项确认后追加，完成时更新状态 |
| `learning/report.md` | 课程报告可复用的关键工程决策及理由 | 决策发生时追加 D-XXX 记录，不覆盖历史结论 |
| `dev-log/` | 每个阶段一份连续开发记录 | 阶段内修订；验收后冻结 |
| `learning/questions/` | 只记录开发中实际出现的问题 | 不预生成题库 |
| `learning/notes/` | 本人理解、复盘和概念笔记 | 可追加 |
| `superpowers/specs/` | 经确认的设计文档 | 变更时保留变更说明 |
| `superpowers/plans/` | 总路线图和当前阶段实施计划 | 已完成计划保留 |

## 文档状态标记

统一使用以下状态：

- `未开始`
- `进行中`
- `待验收`
- `已完成`
- `已阻塞`

阶段只有在验收证据存在、阶段日志和项目状态都已更新后，才能标记为 `已完成`。
