# 项目当前状态

> 本文件只记录“现在”的状态。历史变化写入 `docs/dev-log/`，不要在这里堆积过程细节。

## 基本信息

- 项目：基于 Spark 的信用卡违约风险预测与实时推理系统
- 当前阶段：S0 项目基线与环境
- 阶段状态：进行中
- 最后更新：2026-12-12
- 当前开发模式：分阶段开发，阶段可跨会话，单个会话只推进一个阶段
- 技术方案：模块化批流一体方案 B

## 状态取值

- `未开始`：尚未进入该阶段；
- `进行中`：当前阶段正在开发；
- `待验收`：阶段任务完成，等待用户确认；
- `已完成`：已通过验收；
- `已阻塞`：因环境或外部依赖无法继续。

## 本阶段目标

完成项目文档治理基础设施，并建立 S0 环境基线检查方案：

- 建立项目状态、开发日志、学习问题和阶段计划体系；
- 确认 Git、Spark、Hadoop/YARN、Kafka、MySQL、Python 和 Java 环境；
- 在环境检查通过后再进入 S1 数据与 Schema 阶段。

## 已完成

- [x] 总体框架设计文档；
- [x] `docs` 文档导航；
- [x] 项目状态文件；
- [x] 开发日志规范与模板；
- [x] 学习问题库骨架；
- [x] 总路线图；
- [x] S0 阶段实施计划。

## 未完成

- [ ] 执行 S0 环境检查；
- [ ] 确认 Kafka、Spark、MySQL 的实际版本和可用性；
- [ ] 决定并初始化 Git 仓库；
- [ ] 建立代码目录骨架；
- [ ] 完成 S0 验收。

## 当前有效接口

当前尚未实现业务代码，暂无稳定代码接口。

已确认的数据与处理方向：

- 原始数据：Give Me Some Credit；
- 主标签：`SeriousDlqin2yrs`；
- 模型：Logistic Regression 与 GBTClassifier 对比；
- 模型产物：完整 `PipelineModel` + `metadata.json`；
- 流处理：Kafka → Structured Streaming → MySQL；
- 时间语义：事件时间、Watermark、窗口聚合。

## 当前关键路径

- 原始数据：尚未下载或确认；
- 清洗后数据：尚未生成；
- 模型目录：尚未生成；
- MySQL：尚未初始化；
- Kafka topic：尚未创建。

## 当前阻塞项

- 环境信息尚未确认；
- Kafka 是否可用尚未确认；
- Spark/Kafka connector 版本尚未确认。

## 下一步动作

1. 执行 S0 阶段计划中的只读环境检查；
2. 根据检查结果确认 Spark、Kafka 和 MySQL 连接方案；
3. 初始化 Git 和项目目录骨架；
4. 更新本文件并编写第一次 S0 验收日志。

## 相关文档

- 总体设计：`docs/superpowers/specs/2026-12-12-credit-default-spark-framework-design.md`
- 总路线图：`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`
- S0 计划：`docs/superpowers/plans/2026-12-12-S0-foundation.md`
- 最近日志：`docs/dev-log/2026-12-12-S0-docs-infrastructure.md`
- 当前问题：`docs/learning/questions/00-foundation.md`
