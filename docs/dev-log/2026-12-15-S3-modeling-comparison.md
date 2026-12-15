# 2026-12-15 S3 建模与对比

- 阶段：S3
- 状态：已完成
- 阶段开始日期：2026-12-15
- 最后更新：2026-12-15
- 关联计划：`docs/superpowers/plans/2026-12-15-S3-modeling-comparison.md`
- 唯一日志规则：本阶段只维护本文件；不得创建同阶段重复日志

## 1. 阶段目标与范围

本阶段使用 Spark MLlib Pipeline 完成特征工程、类别不平衡对比、逻辑回归与 GBT 公平比较，保存可重载的最佳 `PipelineModel` 与完整元数据，并将评估结果写入和回读 MySQL。

本阶段包含：

- 模型配置、特征派生与共享预处理 Pipeline；
- 训练集类别权重与不平衡策略对比；
- AUC、KS、Accuracy、Precision、Recall、F1 与混淆矩阵；
- LR/GBT 四个候选的验证集比较与测试集单次评估；
- 模型产物、元数据、重载一致性与 MySQL `model_comparison` 回读；
- 本地 `local[2]` 与 Spark on YARN 真实训练、过程记录与报告提纲。

本阶段不包含：

- Kafka、Structured Streaming、Watermark、在线推理或 Dashboard；
- FastAPI、MLflow、Airflow、Docker 或监控增强；
- 使用 `cs-test.csv` 参与训练、调参或评估；
- 重新划分 S2 已持久化的 `dataset_split`。

## 2. 启动核对

- 用户于 2026-12-15 明确确认 S2 已验收；本阶段据此启动 S3，并在会话结束时同步 S2/S3 阶段文档；
- 已阅读 `docs/PROJECT_STATE.md`、S2 开发日志、`docs/dev-log/INDEX.md`、S3 计划、总体设计相关章节与 `docs/reporting/EXPERIMENT_REPORT_GUIDE.md`；
- S2 日志未记录需要阻塞 S3 的真实未决问题；S3 只消费 S2 已持久化清洗 Parquet；
- 基线集群检查：HDFS、YARN、ZooKeeper、Kafka、MySQL 五项 OK；
- 基线测试：`PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q` → `64 passed, 1 skipped, 122 warnings in 97.52s`，退出码 0；
- 基线证据：`reports/s3/evidence/00-baseline.txt`。

## 3. 开发方式与边界规则

- 按计划 Task 1—8 顺序执行，使用 TDD：先写测试并记录 RED，再最小实现并记录 GREEN；
- 不执行未经当前对话明确授权的 `git commit`；计划中的任务级提交请求延迟到阶段结束后统一报告，由用户决定；
- 在用户提供的当前主线工作区执行，不另建工作树，避免遗漏用户尚未提交的 S3 计划文件；
- 任何接口、失败修复、验证命令与结果均持续记录在本日志；`reports/` 不再新建编号证据日志，仅保留实验报告提纲（2026-12-15 约束变更，见文末）。

## 4. AI 声明

- AI 协助：阅读规范、按测试驱动实现代码与测试、执行本地/YARN 验证、定位失败并修复、整理开发记录；
- 人工验证：用户需审阅 S3 开发日志、实验报告提纲、固定测试结果、候选对比、MySQL 回读、模型重载与 YARN 运行状态，再决定是否验收；
- 阶段完成状态由用户验收决定，AI 不自行标记“已完成”。

## 5. 工作记录

### 2026-12-15：S3 启动

- 确认 S2 用户验收；
- 建立唯一 S3 开发日志与 `reports/s3/evidence/`；
- 完成基线与集群健康检查；
- 下一步：Task 1 模型配置与训练参数边界。

### 2026-12-15：Task 1 模型配置与训练参数边界

- TDD RED：`tests/test_config.py` 先新增 `ModelConfig` 默认值、显式 YAML、相对路径和非法参数测试；执行 `PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_config.py -q` → `21 failed, 11 passed`，退出码 1，原因是 `AppConfig` 尚无 `model` 属性且非法配置未校验；证据：`reports/s3/evidence/01-task1-red.log`；
- 一次实现脚本误用不存在的 `python` 命令，未修改生产代码；改用项目 `.venv/bin/python` 重跑编辑与测试，失败记录保留在 `reports/s3/evidence/02-task1-tooling-failure.log`；
- 实现 `ModelConfig`、`AppConfig.model`、YAML `model` 节读取与参数校验；`configs/local.yaml` 与 `configs/yarn.yaml` 写入完全一致的固定模型配置；
- GREEN：`tests/test_config.py` → `32 passed in 0.26s`，退出码 0；证据：`reports/s3/evidence/03-task1-green.log`；
- 完整回归：`PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q` → `85 passed, 1 skipped, 122 warnings in 91.11s`，退出码 0；证据：`reports/s3/evidence/04-task1-full-suite.log`。

#### 接口变更（Task 1）

| 项目 | Before | After |
|---|---|---|
| 配置对象 | `AppConfig` 只有运行、路径、划分和 MySQL 配置 | `AppConfig.model: ModelConfig` |
| 模型参数 | 无集中模型配置，训练参数将由代码硬编码 | `ModelConfig` 固定保存版本、输出目录、截断上限、阈值搜索、LR/GBT 参数与 seed |
| 兼容性 | 旧 YAML 无 `model` 节 | 缺失 `model` 节时沿用固定默认值；非法值在 `load_config()` 抛 `ValueError` |

- Affected modules：`src/credit_default/config.py`、`configs/local.yaml`、`configs/yarn.yaml`、`tests/test_config.py`。
- Compatibility handling：现有 S2 配置键和无 `model` 节的旧测试 YAML 保持可用；相对 `output_dir` 解析为项目根目录下的绝对 `Path`；MySQL 配置不进入 `ModelConfig`。
- Verification：定向 32 项配置测试和完整 85 项测试通过；非法有限性、范围与旧 YAML 默认值均有测试覆盖。


### 2026-12-15：Task 2 特征 SQL 与共享预处理 Pipeline

- TDD RED：先创建 `tests/test_features.py`，覆盖固定 14 个模型特征顺序、五阶段 Pipeline、截断/派生规则、清洗阶段剥离 `dataset_split`/`class_weight`、训练中位数填补及特征向量边界；执行 `.venv/bin/python -m pytest tests/test_features.py -q` → 退出码 2，`ModuleNotFoundError: No module named 'credit_default.features'`；证据：`reports/s3/evidence/05-task2-red.log`；
- 首次 GREEN 尝试中 4 项通过、1 项失败：`test_feature_stages_have_fixed_order_and_boundaries` 未请求 Spark fixture，而 PySpark ML 组件实例化依赖活动 SparkContext；取证保留在 `reports/s3/evidence/06-task2-fixture-failure.log`；
- 修复测试夹具签名（增加 `spark` 参数），未改变生产逻辑；重跑 `tests/test_features.py` → `5 passed in 13.60s`，退出码 0；证据：`reports/s3/evidence/07-task2-green.log`；
- 完整回归：`PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q` → `90 passed, 1 skipped, 122 warnings in 84.50s`，退出码 0；证据：`reports/s3/evidence/08-task2-full-suite.log`。

#### 接口变更（Task 2）

| 项目 | Before | After |
|---|---|---|
| 特征模块 | 无 `credit_default.features` | 新增 `features.py`，固定 `MODEL_FEATURE_COLUMNS`（14 列）与 `IMPUTED_FEATURE_COLUMNS` |
| 特征派生 | S2 清洗只产出原始列与质量标记 | `build_feature_sql(config)` 产出截断利用率/负债率、`log1p` 收入、逾期总数、人均收入及收入/依赖标记 |
| 共享预处理 | 无模型预处理 Pipeline | `build_feature_stages(config)` 固定返回清洗 SQL、特征 SQL、中位数 `Imputer`、`VectorAssembler`、`StandardScaler` 五阶段 |
| 模型输入常量 | 无特征向量列约定 | `FEATURES_COLUMN = "features"`、`SCALED_FEATURES_COLUMN = "scaled_features"` |

- 固定特征列顺序：`revolving_utilization_capped`、`age`、`NumberOfTime30-59DaysPastDueNotWorse`、`debt_ratio_capped`、`monthly_income_log`、`NumberOfOpenCreditLinesAndLoans`、`NumberOfTimes90DaysLate`、`NumberRealEstateLoansOrLines`、`NumberOfTime60-89DaysPastDueNotWorse`、`NumberOfDependents`、`total_past_due`、`income_per_person`、`has_income`、`has_dependents`。
- Affected modules：`src/credit_default/features.py`、`tests/test_features.py`。
- Training-fit boundary：`build_feature_stages()` 仅构造未拟合阶段；后续 Task 5 只在 `train_df` 上拟合一次共享预处理，验证集与测试集只调用 `transform()`。`Imputer` 的中位数与 `StandardScaler` 的均值/标准差均来自训练集。
- Leakage boundary：`VectorAssembler` 仅接收 14 个 `IMPUTED_FEATURE_COLUMNS`，显式排除 `row_id` 与标签；第一阶段清洗 SQL 固定投影会剥离额外输入的 `dataset_split` 和 `class_weight`；第二阶段 `SELECT *` 只能看到清洗后的固定列，再追加派生特征。
- Compatibility handling：无新增 YAML 键；`build_feature_sql()` 只读取 Task 1 已校验的 `ModelConfig` 截断上限；`Imputer`/`VectorAssembler` 对全空验证行使用训练中位数填补并由 `handleInvalid="error"` 拒绝非法向量。
- Verification：`tests/test_features.py` 5 项通过；完整测试套件 90 passed、1 skipped。


### 2026-12-15：Task 3 训练集类别权重

- TDD RED：创建 `tests/test_imbalance.py`，覆盖平衡权重公式、显式 `train` 分片、非训练分片（含 NULL）拒绝、空输入、单类别、非法标签和原 DataFrame 不被修改；执行 `PYTHONPATH=src .venv/bin/python -m pytest tests/test_imbalance.py -q` → 退出码 2，`ModuleNotFoundError: No module named 'credit_default.imbalance'`；证据：`reports/s3/evidence/09-task3-red.log`；
- GREEN：实现 `add_class_weights()`；`tests/test_imbalance.py` → `12 passed in 15.29s`，退出码 0；证据：`reports/s3/evidence/10-task3-green.log`；
- 完整回归：`pytest -q` → `102 passed, 1 skipped, 122 warnings in 89.51s`，退出码 0；证据：`reports/s3/evidence/11-task3-full-suite.log`。

#### 接口变更（Task 3）

| 项目 | Before | After |
|---|---|---|
| 不平衡处理模块 | 无 `credit_default.imbalance` | 新增 `CLASS_WEIGHT_COLUMN = "class_weight"` 与 `add_class_weights(train_df, *, label_col=LABEL_COLUMN)` |
| 类别权重 | 无预处理后的训练权重生成 | 返回新 DataFrame，正类权重 `total_count / (2 * positive_count)`，负类权重 `total_count / (2 * negative_count)` |
| 训练集保护 | 无 | 输入含 `dataset_split` 时，任何非 `"train"`（含 NULL）在聚合前抛 `ValueError`；空输入、单类别或标签空/非 0/1 同样拒绝 |

- Affected modules：`src/credit_default/imbalance.py`、`tests/test_imbalance.py`。
- Training-fit boundary：权重只在训练集聚合计算并附加到新 DataFrame；验证集和测试集不得携带或要求 `class_weight`，仅加权候选分类器通过 `weightCol` 消费该列。
- Leakage boundary：权重仅依赖训练集标签分布与总样本数，不读取验证/测试数据，也不改变特征分布；`dataset_split` 检查防止误把验证或测试行用于权重计算。
- Compatibility handling：未引入公共配置或 MySQL 变更；不修改原 DataFrame（Spark 不可变语义），调用方可安全复用原训练集视图。
- Verification：`tests/test_imbalance.py` 12 项通过；完整测试套件 102 passed、1 skipped。


### 2026-12-15：Task 4 评估指标、阈值选择与候选排序

- TDD RED：创建 `tests/test_evaluation.py`，覆盖固定指标样例、并列分数 AUC/KS、阈值边界、零分母、非法输入、阈值网格与召回下限、候选确定性排序及 Spark 正类概率提取；执行 `PYTHONPATH=src .venv/bin/python -m pytest tests/test_evaluation.py -q` → 退出码 2，`ModuleNotFoundError: No module named 'credit_default.evaluation'`；证据：`reports/s3/evidence/12-task4-red.log`；
- 首次 GREEN 运行出现 4 项测试失败：3 项为测试断言的正则与异常文案不一致（实现为 `both classes`），1 项为无效标签测试误把 `probability` 建成 `DoubleType`；证据保留于 `reports/s3/evidence/13-task4-test-failures.log`；
- 修正测试断言和 `probability` 测试 schema 为 `VectorUDT` 后重跑：`tests/test_evaluation.py` → `36 passed in 12.86s`，退出码 0；证据：`reports/s3/evidence/14-task4-green.log`；
- 完整回归：`pytest -q` → `138 passed, 1 skipped, 122 warnings in 107.95s`，退出码 0；证据：`reports/s3/evidence/15-task4-full-suite.log`。

#### 接口变更（Task 4）

| 项目 | Before | After |
|---|---|---|
| 评估模块 | 无 `credit_default.evaluation` | 新增冻结数据类 `BinaryMetrics` 及 `to_dict()` |
| 指标函数 | 无模型评估能力 | 新增 `compute_auc`、`compute_ks`、`compute_binary_metrics`、`evaluate_binary_model` |
| 阈值与选择 | 无阈值策略 | `select_threshold(labels, scores, min_recall, step)` 在 `[0,1]` 网格内过滤召回下限并按 `(-f1, -precision, -threshold)` 选优；`select_best_candidate` 按 `(-auc, -f1, -precision, name)` 排序 |
| Spark 概率提取 | 无 | `collect_binary_scores` 使用 `vector_to_array(probability)[1]` 提取正类概率并校验标签 |

- 指标定义：AUC 使用平均秩 Mann-Whitney U（并列分数按 0.5 处理，`O(n log n)`）；KS 按分数降序分组累计 TPR/FPR 最大差；分类统一采用 `score >= threshold`；零分母指标返回 `0.0`。
- Affected modules：`src/credit_default/evaluation.py`、`tests/test_evaluation.py`。
- Leakage boundary：`select_best_candidate()` 只接收验证集 `BinaryMetrics` 映射，不接受测试集；阈值选择只使用传入数据（Task 5 传入验证集）；测试集评估在选定最佳候选后单独执行一次。
- Compatibility handling：纯 Python 指标函数不依赖 Spark，便于单测；Spark 入口明确校验标签仅为非空 0/1、概率为正类有限值；`BinaryMetrics.to_dict()` 字段名与 Task 6/7 元数据及 MySQL 列契约一致。
- Verification：`tests/test_evaluation.py` 36 项通过；完整测试套件 138 passed、1 skipped。


### 2026-12-15：Task 5 LR/GBT 候选构建与公平训练

- TDD RED：创建 `tests/test_model_builder.py`，覆盖固定四候选顺序、LR/GBT 超参数、加权列边界、共享预处理阶段、验证集无权重预测、测试标签不影响选择、非训练分片拒绝和 `best_pipeline` 属性；执行 `PYTHONPATH=src .venv/bin/python -m pytest tests/test_model_builder.py -q` → 退出码 2，`ModuleNotFoundError: No module named 'credit_default.model_builder'`；证据：`reports/s3/evidence/16-task5-red.log`；
- GREEN：实现 `model_builder.py` 后 `tests/test_model_builder.py` → `16 passed in 85.64s`，退出码 0；证据：`reports/s3/evidence/17-task5-green.log`；
- 测试效率优化：将只读的训练结果改为模块级 fixture，未改变生产代码和断言覆盖；重跑 `tests/test_model_builder.py` → `16 passed in 40.29s`，退出码 0；证据：`reports/s3/evidence/18-task5-green-optimized.log`；
- 完整回归：`pytest -q` → `154 passed, 1 skipped, 122 warnings in 136.61s`，退出码 0；证据：`reports/s3/evidence/19-task5-full-suite.log`。

#### 接口变更（Task 5）

| 项目 | Before | After |
|---|---|---|
| 候选模型模块 | 无 `credit_default.model_builder` | 新增 `CANDIDATE_NAMES`、`CandidateResult`、`ModelComparisonResult`、`build_classifier()`、`train_and_compare()` |
| 固定候选映射 | 无 | `lr_unweighted → logistic_regression/none`；`lr_weighted → logistic_regression/class_weight`；`gbt_unweighted → gbt_classifier/none`；`gbt_weighted → gbt_classifier/class_weight` |
| 共享预处理 | 尚未拟合 | `train_df` 上仅拟合一次共享特征 `Pipeline`，四候选复用同一组已拟合特征阶段，并以 `PipelineModel` 包装完整流水线 |
| 选择与测试边界 | 无 | 四候选分别只在验证集选阈值；`select_best_candidate` 决定 `best_name` 后，仅对最佳候选在测试集转换一次并按验证阈值计算 `test_metrics` |

- 分类器固定参数：LR 使用 `featuresCol=scaled_features`、`labelCol=SeriousDlqin2yrs`、`family="binomial"`、`elasticNetParam=0.0`、`regParam=config.lr_reg_param`、`maxIter=config.lr_max_iter`、`standardization=False`；GBT 使用相同特征/标签列、`maxDepth`、`maxIter`、`stepSize`、`seed`；仅 `*_weighted` 设置 `weightCol="class_weight"`。
- 训练顺序与泄漏边界：训练前先检查 `train_df.dataset_split` 仅含 `train`（含 NULL 拒绝）；共享预处理只在训练集拟合；`preprocessor_model.transform(train_df)` 经清洗 SQL 后追加 `class_weight`，避免临时权重被清洗投影丢弃；验证集和测试集从不要求 `class_weight`；`best_name` 确定前不读取测试标签，公平比较仅基于验证集指标。
- 类别不平衡说明：类别权重通过 `weightCol` 改变加权损失，不复制样本、不改变原始特征分布；加权候选可能提升少数类召回，但会影响概率校准，因此与验证集阈值一并评估和解释。
- Affected modules：`src/credit_default/model_builder.py`、`tests/test_model_builder.py`。
- Compatibility handling：完整 `PipelineModel` 包含已拟合的清洗、特征、填补、向量化、标准化和分类器阶段，可独立保存/重载；`ModelComparisonResult.best_pipeline` 为只读属性并在候选缺失时抛 `ValueError`。
- Verification：`tests/test_model_builder.py` 16 项通过；完整测试套件 154 passed、1 skipped。

### 2026-12-15：Task 6 模型产物、元数据与重载验证

- TDD RED：先创建 `tests/test_model_artifacts.py`，覆盖元数据字段与敏感信息隔离、训练配置白名单、重复写入、缺少必需键与特征泄漏拒绝、重载预测一致性、5 行对比记录与固定 Schema；执行 `PYTHONPATH=src PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_model_artifacts.py -q` → 退出码 2，`ModuleNotFoundError: No module named 'credit_default.model_artifacts'`；证据：`reports/s3/evidence/20-task6-red.log`；
- 首次 GREEN 失败：`pipeline_dir.is_dir()` 为假，定位到 Spark 默认文件系统为 HDFS，`PipelineModel.save()` 对无 scheme 的本地 `Path` 写到了 HDFS；同时 `verify_reloaded_pipeline()` 的无效概率计数缺少 `F.sum` 聚合，触发 `MISSING_GROUP_BY`；失败输出保留在 `reports/s3/evidence/21-task6-green-failure.log`；
- 修复：保存与重载统一将本地 `Path` 转成 `file://` URI，确保模型落在项目本地产物目录；无效概率计数改为 `F.sum(...)` 聚合；
- GREEN：重跑 `tests/test_model_artifacts.py` → `9 passed in 47.01s`，退出码 0；证据：`reports/s3/evidence/22-task6-green.log`；
- 完整回归：`PYTHONPATH=src PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q` → `163 passed, 1 skipped, 122 warnings in 148.23s`，退出码 0；证据：`reports/s3/evidence/23-task6-full-suite.log`。

#### 接口变更（Task 6）

| 项目 | Before | After |
|---|---|---|
| 模型产物模块 | 无 `credit_default.model_artifacts` | 新增固定常量 `PIPELINE_DIRNAME`、`METADATA_FILENAME`、`MODEL_COMPARISON_TABLE`、`REQUIRED_METADATA_KEYS` |
| 元数据构建 | 训练结果仅存在内存 | `build_model_metadata()` 生成模型版本/名称/类型/不平衡策略、14 个固定特征、标签列、阈值、截断上限、Spark 版本、UTC 训练时间、三区计数、训练正类率、验证/测试指标与候选验证对比 |
| 产物保存 | 无持久化接口 | `write_model_artifacts()` 校验必需键与泄漏，清理旧 Pipeline 目录后保存完整 `PipelineModel`，并以 `sort_keys=True`、UTF-8 稳定写出 `metadata.json` |
| 重载核对 | 无 | `verify_reloaded_pipeline()` 重新加载 Pipeline，按 `row_id` 连接原/重载预测并核对正类概率、默认分类和阈值分类 |
| MySQL 对比行 | 无 Schema/记录结构 | `MODEL_COMPARISON_COLUMNS` 固定 19 列；`MODEL_COMPARISON_SCHEMA` 对齐 DDL 类型；`comparison_records()` 固定返回 4 条验证候选 + 1 条最佳测试记录 |

- 元数据安全边界：`training_config` 只包含 `app_env`、`spark_master`、`split` 与白名单化的 `ModelConfig`；不序列化 `AppConfig`/`MySQLConfig`，不包含 MySQL 密码；`feature_columns` 固定为 `MODEL_FEATURE_COLUMNS`，写入时拒绝包含 `row_id` 或 `SeriousDlqin2yrs` 的特征列表。
- 重载与选择边界：重载验证只核对预测一致性，不重新计算验证指标、不重新选择最佳模型，也不参与参数调整；任何预测数量不一致、概率最大误差超过 `1e-6`、默认或阈值分类不一致均抛 `RuntimeError`。
- Affected modules：`src/credit_default/model_artifacts.py`、`tests/test_model_artifacts.py`。
- Compatibility handling：本地 `Path` 显式转为 `file://` URI，避免 Spark 默认 HDFS 导致本地产物路径不可见；重复写入会删除旧 `pipeline_model/` 目录，避免残留文件污染模型；JSON 采用稳定键序和缩进。
- Verification：`tests/test_model_artifacts.py` 9 项通过；完整测试套件 163 passed、1 skipped。

### 2026-12-15：Task 7 训练入口与 MySQL 模型对比表

- TDD RED：先创建 `tests/test_train_model.py` 与 `tests/integration/test_s3_model.py`，并把 `model_comparison` 加入 MySQL 契约；运行 `PYTHONPATH=src PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/test_train_model.py -q` 因 `jobs.train_model` 尚不存在而在收集阶段失败，证据：`reports/s3/evidence/24-task7-red-train-model.log`；`bash tests/test_mysql_scripts.sh` 报 `[FAIL] missing DDL for model_comparison`，证据：`reports/s3/evidence/25-task7-red-mysql-script.log`；
- 实现 `jobs/train_model.py`：`load_cleaned_splits()` 只读取 S2 已持久化 Parquet，校验必需列、`dataset_split` 非空且仅含 `train/validation/test`、`row_id` 非空且全局唯一、三个分区均非空；`run_training()` 串联训练、验证集选择、测试集单次评估、模型产物、重载核对、MySQL 覆盖写入与 5 行回读；
- 首次 GREEN 失败：`test_load_cleaned_splits_rejects_empty_partition` 的测试正则期望 `test.*empty`，生产异常为 `persisted cleaned split partition is empty: test`；生产行为正确，修正测试匹配后继续，证据：`reports/s3/evidence/26-task7-green-failure.log`；
- GREEN：`tests/test_train_model.py` → `11 passed in 61.66s`，证据：`reports/s3/evidence/28-task7-green.log`；修正空分区测试正则后的复跑 → `11 passed in 51.96s`，证据：`reports/s3/evidence/33-task7-green.log`；
- MySQL 变更：`sql/schema.sql` 新增 `model_comparison`（19 列，主键 `(model_name, evaluation_split)`）；`scripts/init_mysql.sh` 增加表校验并输出“6 张表”；`tests/test_mysql_scripts.sh` 更新为 6 表契约；
- 真实初始化发现失败：首次执行 `bash scripts/init_mysql.sh` 报 MySQL 1064，原因是 `precision` 是保留字；保留失败与复现证据：`reports/s3/evidence/29-task7-init-mysql.log`、`reports/s3/evidence/30-task7-init-mysql-repro.log`；
- 修复：DDL 中的 `precision` 改为反引号 `` `precision` ``，并增加 DDL 契约测试；修复前契约测试 RED：`reports/s3/evidence/31-task7-precision-ddl-red.log`；修复后 `bash scripts/init_mysql.sh` 输出 `MySQL 数据库 credit_default 和 6 张表已就绪`，证据：`reports/s3/evidence/32-task7-init-mysql-after-fix.log`；MySQL 契约 GREEN：`reports/s3/evidence/34-task7-mysql-green-after-fix.log`；
- JDBC 集成验证：`RUN_MYSQL_INTEGRATION=1 PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest tests/integration/test_s3_model.py -q` → `1 passed in 156.43s`，证据：`reports/s3/evidence/35-task7-integration.log`。

#### 接口变更（Task 7）

| 项目 | Before | After |
|---|---|---|
| 训练入口 | 无 | `jobs/train_model.py:load_cleaned_splits()` 与 `run_training()` |
| 清洗输入校验 | 无 | 仅接收 S2 持久化 `dataset_split`；拒绝缺列、非法/空分区、空或重复 `row_id` |
| MySQL 表 | 仅 S2 的 5 张 `eda_*` 表 | 新增 `model_comparison`，共 6 张表；19 列，`precision` 以反引号转义，主键 `(model_name, evaluation_split)` |
| 回读核对 | 无 | 回读必须恰好 5 行；最佳测试行必须 `is_best=1`，浮点指标与内存结果误差 `<= 1e-12`，整数混淆矩阵严格相等 |
| 训练摘要 | 无 | `reports/s3/model_summary.json` 固定包含模型、阈值、三区计数、正类率、候选验证、验证/测试指标、重载结果和 MySQL 回读数 |

- Affected modules：`jobs/train_model.py`、`sql/schema.sql`、`scripts/init_mysql.sh`、`tests/test_mysql_scripts.sh`、`tests/test_train_model.py`、`tests/integration/test_s3_model.py`。
- Compatibility handling：保留 S2 的 5 张 EDA 表与既有接口；`CREATE TABLE IF NOT EXISTS` 保持幂等；训练只消费 S2 已持久化清洗结果，不读取原始 CSV、`cs-test.csv` 或重新划分；摘要和元数据不序列化 MySQL 配置或密码。
- Verification：训练入口 11 项测试、MySQL 契约、真实建表、JDBC 集成 1 项测试均通过。

### 2026-12-15：Task 8 运行脚本、真实训练、证据与报告交接

- TDD RED：创建 `tests/test_train_script.sh` 并运行 `bash tests/test_train_script.sh`，因 `scripts/run_train.sh` 不存在而失败，证据：`reports/s3/evidence/36-task8-train-script-red.log`；
- 实现 `scripts/run_train.sh`：加载 `.env`、校验参数、调用 `init_mysql.sh`/`bootstrap_jdbc.sh`/`package_src.sh`、解析配置中的 `spark_master`，以 `--name s3-model-training` 和固定 JDBC JAR 提交 `jobs/train_model.py`；显式设置 `PYSPARK_PYTHON`、`PYSPARK_DRIVER_PYTHON`、`CREDIT_DEFAULT_PROJECT_ROOT` 和 `PYTHONPATH`，不输出密码、不使用 `set -x`；
- GREEN：`bash tests/test_train_script.sh` → `[PASS] run_train.sh contract and argument validation`，证据：`reports/s3/evidence/37-task8-train-script-green.log`；`bash -n scripts/*.sh` 无输出，证据：`reports/s3/evidence/38-task8-shell-syntax.log`；
- 完整回归：`PYTHONPATH=src PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q` → `174 passed, 2 skipped, 122 warnings in 164.70s`，证据：`reports/s3/evidence/39-task8-full-suite.log`；集群状态五项 OK，证据：`reports/s3/evidence/40-task8-cluster-status.log`；
- 本地训练暂停与恢复：首次本地训练在会话暂停时被中断，日志保留了 Spark 关闭时的 `RejectedExecutionException`，未把中断产物作为最终结果，证据：`reports/s3/evidence/41-task8-local-training-interrupted.log`；恢复后重新执行真实训练，证据：`reports/s3/evidence/42-task8-local-training.log`；
- 本地真实训练结果：固定输入 `train=104610`、`validation=22454`、`test=22327`，正类率 `0.06674314119109072`；四候选在验证集完成比较，最佳模型 `gbt_weighted`，验证阈值 `0.68`；内部测试集 AUC `0.8590629252009072`、KS `0.5691782728520087`、Accuracy `0.8822054015317776`、Precision `0.30952380952380953`、Recall `0.6026490066225165`、F1 `0.40898876404494383`，TP/FP/TN/FN=`910/2030/18787/600`；模型摘要见 `reports/s3/evidence/42-local-model-summary.json`；
- 本地产物与回读：`models/best_pipeline_model/pipeline_model/` 共 44 个文件、185290 字节，`metadata.json` 3503 字节；MySQL `model_comparison` 回读 5 行；重载测试对 22327 行核对 `max_probability_diff=0.0`、默认分类与阈值分类不一致数均为 0；证据：`43-task8-local-artifacts-and-metadata.log`、`45-task8-local-mysql-readback.log`、`46-task8-local-artifact-verification.log`；
- 集群启动：`bash scripts/cluster.sh start` 中 Kafka 第 1 次等待超时、第 2 次重试成功，最终五项状态 OK；证据：`reports/s3/evidence/44-task8-cluster-start.log`、`47-task8-cluster-status-before-yarn.log`；
- YARN 真实训练：`bash scripts/run_train.sh configs/yarn.yaml` 从 HDFS 清洗 Parquet 读取相同固定分区，最佳模型仍为 `gbt_weighted`，验证阈值 `0.67`；内部测试集 AUC `0.8584926927081693`、KS `0.5667247572427909`、Accuracy `0.8798763828548394`、Precision `0.306345009914078`、Recall `0.6139072847682119`、F1 `0.4087301587301587`，TP/FP/TN/FN=`927/2099/18718/583`；证据：`reports/s3/evidence/48-task8-yarn-training.log`；
- YARN 运行与回读：Application `application_1797335332296_0001` 的 `State=FINISHED`、`Final-State=SUCCEEDED`（`49-task8-yarn-application-status.log`）；MySQL 回读 5 行（`50-task8-yarn-mysql-readback.log`）；模型目录 44 个文件、184326 字节，元数据 3505 字节，重载核对 22327 行、最大概率差 0.0、分类不一致 0（`51-task8-yarn-artifact-verification.log`）；
- 本地与 YARN 对比：输入计数完全相同；LR 候选验证指标一致；GBT 候选存在轻微数值差异（本地 `gbt_weighted` 验证 AUC `0.8616038654935835`，YARN `0.8612743305724689`），两者均选择 `gbt_weighted`，如实记录为 GBT 执行环境导致的非逐位一致，不声称完全一致；证据：`reports/s3/evidence/52-task8-local-vs-yarn.log`；当前 `models/best_pipeline_model/` 与 `reports/s3/model_summary.json` 为最后一次 YARN 运行结果，本地结果保留在 `42-local-model-summary.json`；
- HDFS 清洗输入核对：`/data/give-me-some-credit/cleaned/applications` 有 200 个 Parquet part 文件和 1 个 `_SUCCESS`，证据：`reports/s3/evidence/53-task8-hdfs-cleaned-input.log`；
- 文档交接：新增 `reports/s3/evidence/README.md` 与 `reports/s3/experiment-report-outline.md`；正式报告留待用户验收后按最终提交重跑并撰写。
- 最终完整回归：`PYTHONPATH=src PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python .venv/bin/python -m pytest -q` → `174 passed, 2 skipped, 122 warnings in 149.28s`，退出码 0，证据：`reports/s3/evidence/54-task8-final-pytest.log`；
- 最终检查：`tests/test_train_script.sh`、`tests/test_mysql_scripts.sh`、`tests/test_cluster_script.sh`、`bash -n scripts/*.sh`、`bash scripts/cluster.sh status`、MySQL `model_comparison` 只读核对（5 行，4 validation + 1 test）、模型摘要/元数据一致性检查、`git diff --check`、JDBC JAR 与 `.env` 忽略检查全部退出码 0；集群五项 OK；证据：`reports/s3/evidence/55-task8-final-checks.log`；
- 安全与忽略边界扫描：从 `.env`/进程环境内部读取密码并扫描 `docs/`、`reports/s3/`、`.superpowers/sdd/2026-12-15-S3-modeling-comparison/`、`configs/`、`src/`、`jobs/`、`scripts/`、`sql/`、`tests/` 及 `models/best_pipeline_model/metadata.json` 共 189 个文件，仅输出布尔值和路径，`secret_leak_detected=false`；`.env`、JDBC JAR、`models/`、原始 CSV 和 `.venv` 均被 Git 忽略，除白名单占位文件 `data/raw/.gitkeep`、`models/.gitkeep` 外无受跟踪文件。首次检查脚本把两个占位文件误判为异常，修正检查逻辑后复跑通过，最终 `Overall exit code: 0`；证据：`reports/s3/evidence/56-task8-secret-and-ignore-check.log`。

#### 接口变更（Task 8）

| 项目 | Before | After |
|---|---|---|
| 运行入口 | 无统一 S3 训练脚本 | `scripts/run_train.sh [configs/local.yaml|configs/yarn.yaml]`，复用 S2 初始化、JDBC 和打包流程 |
| 训练摘要 | 仅 Task 7 的内存返回 | 运行后写出 `reports/s3/model_summary.json`，当前内容为最后一次 YARN 运行 |
| 证据体系 | 仅任务级日志 | 增加 00—56 证据、`reports/s3/evidence/README.md` 和实验报告提纲 |
| 模型产物 | 无 | 完整 `PipelineModel` 与 `metadata.json` 写入被忽略的 `models/` 目录，不提交 Git |

- Affected modules：`scripts/run_train.sh`、`tests/test_train_script.sh`、`reports/s3/evidence/README.md`、`reports/s3/experiment-report-outline.md`。
- Compatibility handling：本地与 YARN 配置仅切换 `spark.master` 与数据路径，模型参数完全一致；脚本加载 `.env` 仅用于进程环境，不写入日志；模型输出始终在本地项目 `models/`，不以 HDFS 模型目录冒充本地可重载产物。
- Verification：脚本契约、Shell 语法、完整 pytest、本地/YARN 真实训练、MySQL 回读、模型重载、HDFS 输入核对、最终差异检查和安全/忽略扫描均有证据。

### 2026-12-15：恢复会话后的最终自审与复核

- 用户恢复会话后要求继续 S3；核对工作区已有本地/YARN 真实训练、模型产物、MySQL 回读与证据，本轮不重复训练，避免覆盖现有模型和制造重复集群运行；
- 作者最终自审（当前环境无 subagent tool，采用作者自审而非独立子代理审查）：复核 `config.py`、`features.py`、`imbalance.py`、`evaluation.py`、`model_builder.py`、`model_artifacts.py`、`jobs/train_model.py`、`scripts/run_train.sh`、`sql/schema.sql`、相关测试与证据，对照 S3 计划检查训练集拟合边界、验证集阈值/候选选择、测试集单次评估、模型重载、MySQL 5 行回读、GBT 本地/YARN 差异及安全/忽略边界；未发现 Critical/Important 问题；
- S3 状态继续保持“待验收”；未修改 S2 日志或用户提供的 S3 计划，未执行 `git commit`；
- 本轮最终复核结果覆盖更新 `reports/s3/evidence/54-task8-final-pytest.log`（`174 passed, 2 skipped, 122 warnings in 149.28s`）、`reports/s3/evidence/55-task8-final-checks.log`（Shell/集群/MySQL 只读 5 行/摘要一致性/diff/忽略全部通过）和 `reports/s3/evidence/56-task8-secret-and-ignore-check.log`（189 个文件扫描，`secret_leak_detected=false`）。

### 2026-12-15：项目约束变更——停止在 reports/ 下生成编号证据日志

- 触发原因：用户确认 `reports/s3/evidence/` 下的编号文件属于开发过程日志而非课程项目运行所必需，要求今后 `reports/` 不再生成这些日志，只保留实验报告提纲；
- 约束变更：

| 项目 | Before | After |
|---|---|---|
| 开发过程记录位置 | 同时写入唯一开发日志与 `reports/<stage>/evidence/` | 统一写入唯一阶段开发日志 `docs/dev-log/YYYY-MM-DD-SX-stage-name.md` |
| `reports/<stage>/` | 要求 `evidence/README.md`、编号 `.log`/`.txt` 日志和截图目录 | 人工维护的报告文件只保留 `experiment-report-outline.md`，不再新建 `evidence/`、编号日志或截图目录 |
| 报告期复核 | 必须保留全部原始证据日志与截图索引 | 验收后按最终 commit 重跑，依据开发日志与真实重跑结果撰写正式报告；如课程要求现场截图，从真实运行人工采集，不伪造 |
| 历史文件 | 无历史兼容说明 | S2/S3 既有 `reports/*/evidence/` 保留为旧约束历史，不删除，也不作为新阶段要求 |

- 修改文件：`AGENTS.md`、`docs/reporting/EXPERIMENT_REPORT_GUIDE.md`、`docs/PROJECT_STATE.md`、`docs/dev-log/INDEX.md`、`reports/s3/experiment-report-outline.md`；
- 兼容性说明：不删除现有 S2/S3 历史 evidence、模型、MySQL 或 HDFS 产物；不改变运行代码、模型、训练结果或 S3 “待验收”状态；S2 已验收日志保持冻结；历史 S3 计划保留原文，如与本约束冲突，以 `AGENTS.md` 和本约束变更为准；
- 验证：`git diff --check` 退出码 0；对 `AGENTS.md`、实验报告写作指南、`docs/PROJECT_STATE.md` 与 S3 提纲检查，未再出现要求新阶段保存 `evidence/`、编号日志或截图的旧条款；Markdown 代码围栏检查通过；S2 冻结开发日志未修改；既有 S2/S3 历史 evidence 文件保留（当前 117 个文件）；本次仅修改文档与报告提纲，未修改运行代码或重跑训练。

### 2026-12-15：删除旧证据目录并停止保留截图

- 用户要求删除旧约束下生成的 `reports/s2/evidence/` 与 `reports/s3/evidence/`，并明确后续不再保留截图；
- 删除前计数：`find ... -type f | wc -l` → S2 57 个、S3 60 个，合计 117 个；`du -sb` → S2 10548123 bytes、S3 25442943 bytes，合计 35991066 bytes（约 36 MB）；`git ls-files` → S2 57 个受跟踪文件、S3 0 个受跟踪文件；
- 删除结果：两个目录已不存在（`test ! -e ...` 通过）；保留 `reports/s2/experiment-report-outline.md`、`reports/s3/experiment-report-outline.md`、`reports/s2/eda_summary.json`、`reports/s3/model_summary.json`、`reports/figures/s2/*.png`，未删除模型、MySQL 或 HDFS 数据；
- 文档同步：`AGENTS.md`、`docs/reporting/EXPERIMENT_REPORT_GUIDE.md`、`docs/learning/report.md`（D-007 修订记录）、`docs/PROJECT_STATE.md`、`docs/dev-log/INDEX.md`、`README.md`、`reports/s2/experiment-report-outline.md`、`reports/s3/experiment-report-outline.md`、`docs/superpowers/plans/2026-12-12-credit-default-master-roadmap.md`；清理已删除目录的活跃入口，并把截图要求改为“不采集或保留截图”；
- 兼容边界：本条取代上一节“既有 S2/S3 evidence 保留为历史”的说明；S2 冻结开发日志 `docs/dev-log/2026-12-14-S2-cleaning-eda.md` 与历史计划 `docs/superpowers/plans/2026-12-14-S2-cleaning-eda.md`、`docs/superpowers/plans/2026-12-15-S3-modeling-comparison.md` 未修改；其中旧路径仅作为历史过程记录保留；
- 验证：`git diff --check` 退出码 0；`git diff --quiet -- docs/dev-log/2026-12-14-S2-cleaning-eda.md` 退出码 0；活跃文档检索后，未再发现把旧目录作为当前入口或要求保留截图的条款，剩余命中均为禁止/已删除说明或 D-007 原文加修订记录；`find reports -maxdepth 4 -type f` 仅列出 S1/S2/S3 运行产物与两阶段报告提纲；S3 状态仍为“待验收”，未执行 `git commit`。

### 2026-12-15：用户验收与日志冻结

- 用户于 2026-12-15 在本会话中明确确认“S3 已明确验收”；
- 验收依据：S3 开发日志记录了最终 pytest `174 passed, 2 skipped`、本地和 YARN 真实训练、MySQL `model_comparison` 5 行回读、模型重载 22327 行且最大概率差 `0.0`、YARN Application `application_1797335332296_0001` 为 `FINISHED / SUCCEEDED`，以及 Shell、集群、差异和安全/忽略检查通过；
- 状态更新：S3 由“待验收”改为“已完成”；本日志自此冻结，仅允许明确标注的更正；
- S3 实现改动仍未在本次对话获得 Git 提交授权，未执行 `git commit`；
- 下一步按已批准计划启动 S4 模拟流与 Kafka。
