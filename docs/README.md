# 项目文档导航

本目录用于保存项目设计、开发过程、学习记录和阶段计划。新会话应先阅读本页，再按以下顺序恢复上下文：

1. `PROJECT_STATE.md`：当前项目状态，唯一“现在进行到哪里”的来源；
2. `dev-log/INDEX.md` 和最近一篇开发日志：了解最近一次会话发生了什么；
3. `superpowers/plans/INDEX.md` 和当前阶段详细计划；
4. `learning/questions/` 中当前阶段的问题文件；
5. `superpowers/specs/` 中的总体设计文档。

---

## 目录职责

```text
docs/
├── README.md
├── PROJECT_STATE.md
├── dev-log/
│   ├── README.md
│   ├── INDEX.md
│   ├── TEMPLATE.md
│   └── YYYY-MM-DD-SX-topic.md
├── learning/
│   ├── README.md
│   ├── questions/
│   └── notes/
└── superpowers/
    ├── specs/
    └── plans/
        ├── INDEX.md
        ├── YYYY-MM-DD-master-roadmap.md
        └── YYYY-MM-DD-SX-stage.md
```

| 目录或文件 | 职责 | 是否覆盖历史 |
|---|---|---|
| `PROJECT_STATE.md` | 当前阶段、接口、阻塞项和下一步 | 每次会话更新为最新状态 |
| `dev-log/` | 每次会话的开发历史 | 只追加，不覆盖历史日志 |
| `learning/questions/` | 每个阶段的引导问题 | 可随阶段推进补充，但保留原始问题 |
| `learning/notes/` | 本人理解、复盘和概念笔记 | 可追加 |
| `superpowers/specs/` | 经确认的设计文档 | 变更时保留变更说明 |
| `superpowers/plans/` | 总路线图和当前阶段实施计划 | 已完成计划保留 |

---

## 文档状态标记

统一使用以下状态：

- `未开始`
- `进行中`
- `待验收`
- `已完成`
- `已阻塞`

阶段只有在验收证据存在、开发日志和项目状态都已更新后，才能标记为 `已完成`。
