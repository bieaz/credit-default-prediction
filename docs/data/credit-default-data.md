# Give Me Some Credit 数据说明

> 本文记录 S1—S4 的数据来源、Schema、清洗、EDA、内部划分和 S4 回放契约。S3 特征工程与模型训练规则以 S3 开发日志、模型元数据和报告提纲为准。

## 1. 数据来源与文件校验

- 数据集：Kaggle Give Me Some Credit
- 原始文件：
  - `data/raw/give-me-some-credit/cs-training.csv`
  - `data/raw/give-me-some-credit/cs-test.csv`
- 原始 CSV 未提交 Git，由本地数据目录提供。
- 两个文件的首列没有表头；读取时按显式 Schema 将该列命名为 `row_id`。
- 校验值：

```text
1bd46da486a5708c58c7b01a034fae2a13b327f6f7b62ea7ba4fe3b5824b24ac  cs-training.csv
bab363a2a807218d32a51f5fc9668b8be7977795065edd386abc8546abaa5b78  cs-test.csv
```

## 2. 显式 Schema

`src/credit_default/schemas.py` 定义且唯一使用以下 12 个字段。显式 StructField 均声明为 nullable；其中 `SeriousDlqin2yrs` 在 `cs-test.csv` 中必须允许为空。读取器不使用 Spark 类型推断。

| 顺序 | 字段 | Spark 类型 | 业务含义 |
|---|---|---|---|
| 1 | `row_id` | `int` | 原始 CSV 的无名首列，用作本数据集的行标识；不进入模型特征。 |
| 2 | `SeriousDlqin2yrs` | `int` | 标签：未来两年是否出现 90 天以上严重逾期；训练集为 0/1，测试集为空。 |
| 3 | `RevolvingUtilizationOfUnsecuredLines` | `double` | 无担保循环授信额度的使用比例。 |
| 4 | `age` | `int` | 借款人年龄。 |
| 5 | `NumberOfTime30-59DaysPastDueNotWorse` | `int` | 30—59 天逾期次数。 |
| 6 | `DebtRatio` | `double` | 债务与收入等所构成的比率字段，具体口径以原始数据为准。 |
| 7 | `MonthlyIncome` | `double` | 月收入。 |
| 8 | `NumberOfOpenCreditLinesAndLoans` | `int` | 未结清的信用额度和贷款数量。 |
| 9 | `NumberOfTimes90DaysLate` | `int` | 90 天及以上逾期次数。 |
| 10 | `NumberRealEstateLoansOrLines` | `int` | 房地产贷款或信用额度数量。 |
| 11 | `NumberOfTime60-89DaysPastDueNotWorse` | `int` | 60—89 天逾期次数。 |
| 12 | `NumberOfDependents` | `int` | 受抚养人数。 |

`row_id` 和 `SeriousDlqin2yrs` 都不在 `FEATURE_COLUMNS` 中。当前 10 个特征列是第 3—12 个字段。

## 3. 缺失值与异常编码

原始文件同时使用空字段和字面量 `NA` 表示缺失。读取契约是：

```python
.option("nullValue", "NA")
.option("emptyValue", "")
.option("mode", "FAILFAST")
```

因此：

- 空字段和字面量 `NA` 都读为 SQL `NULL`；
- 其他无法按显式 Schema 解析的值仍会快速失败，不会被静默当成空值；
- S1 只统计，不填补、不删除、不截断异常值；S2 清洗规则见下一节。

真实数据质量画像：

| 指标 | 训练集 | 测试集 |
|---|---:|---:|
| 行数 | 150000 | 101503 |
| `row_id` 唯一数 | 150000 | 101503 |
| 排除 `row_id` 后的重复业务行额外副本 | 609 | 328 |
| `MonthlyIncome` 空值 | 29731 | 20103 |
| `NumberOfDependents` 空值 | 3924 | 2626 |
| 标签 0 | 139974 | 不适用 |
| 标签 1 | 10026 | 不适用 |
| 标签空值 | 0 | 101503 |
| 非法标签（非空且非 0/1） | 0 | 0 |
| 年龄 `<18` 或 `>100` | 14 | 3 |
| `MonthlyIncome <= 0` | 1634 | 1020 |
| 循环授信使用比例 `<0` | 0 | 0 |
| 任一逾期字段为 96/98 的行数 | 269 | 214 |

96/98 是逾期次数字段中的特殊编码。S1 只统计包含这些编码的行；S2 的映射规则见下一节。

## 4. S2 清洗规则与真实结果

批处理清洗先校验标签，再按“排除 `row_id` 的全部原始业务字段”识别重复记录，并确定性保留最小 `row_id`。之后通过 `build_cleaning_sql()` 执行逐行规则；该 SQL 可由 Spark `SQLTransformer` 执行，后续流式阶段可复用逐行规则，但不能直接复用需要全局窗口的批处理去重。

| 规则 | 处理方式 | 输出标记 |
|---|---|---|
| 年龄 `<18` 或 `>100` | 保留原值，不自行修正 | `age_out_of_range=true` |
| `MonthlyIncome <= 0` | 原值转为 NULL | `invalid_monthly_income=true` |
| 循环授信利用率 `<0` | 原值转为 NULL | `invalid_revolving_utilization=true` |
| 任一逾期次数为 `96` 或 `98` | 三个逾期字段中的 96/98 转为 NULL | `has_special_past_due_code=true` |
| `DebtRatio` 或循环授信利用率为大正值 | 保留，不在 S2 硬截断 | 由分桶和列画像观察 |
| 缺失值 | 保留 NULL，不用固定值或统计量填补 | S3 在共享 Pipeline 中统一由 `Imputer` 处理 |

真实训练集清洗结果：

| 指标 | 数量 |
|---|---:|
| 原始行数 | 150000 |
| 清洗后行数 | 149391 |
| 移除的重复业务行副本 | 609 |
| 年龄越界标记行 | 14 |
| 非正收入标记行 | 1616 |
| 负循环授信利用率标记行 | 0 |
| 包含 96/98 特殊逾期编码的标记行 | 225 |

清洗后 Parquet 固定包含原始 12 列、4 个清洗标记列和 `dataset_split`。标签为空的无标签测试集不能用于这些监督式统计或参数选择。

## 5. S2 EDA 业务问题与固定分桶

EDA 只消费 `dataset_split == "train"` 的清洗数据。S2 生成 5 张小型聚合表：

1. `column_profile`：12 个原始字段的类型、空值数、空值率、唯一数和最小/最大值；
2. `default_rate_by_utilization`：循环授信利用率分桶后的样本数和违约率；
3. `default_rate_by_age`：年龄分桶后的样本数和违约率；
4. `default_rate_by_delinquency`：逾期严重程度与违约率的关系；
5. `missing_income_analysis`：收入缺失/非正/有效三类的样本数和违约率。

固定分桶如下，空分桶仍保留，违约率记为 NULL：

- 循环授信利用率：`negative_invalid`、`missing`、`zero`、`(0, 0.3)`、`[0.3, 0.6)`、`[0.6, 0.9)`、`[0.9, 1.0]`、`> 1.0`；
- 年龄：`<18`、`18-25`、`26-35`、`36-45`、`46-55`、`56-65`、`66-100`、`>100`、`missing`；
- 逾期：`special_code`、`all_missing`、`none`、`1`、`2-3`、`4+`；
- 收入：`nonpositive`、`missing`、`valid`。

真实清洗后 train 分区为 104610 行。EDA 的程序化结果写入 `reports/s2/eda_summary.json`，图表写入 `reports/figures/s2/`：

- `default_rate_by_utilization.png`：更高循环授信利用率是否伴随更高违约率；
- `default_rate_by_age.png`：不同年龄段的违约率差异；
- `default_rate_by_delinquency.png`：历史逾期越严重时违约率如何变化；
- `missing_income_analysis.png`：收入缺失或非正是否呈现不同的违约率。

这些图表用于发现关联和准备建模决策，不能单独证明因果关系，也不能用于调参后声称样本外性能。

## 6. 标签限制与内部划分

`cs-test.csv` 的 `SeriousDlqin2yrs` 全部为空，是 Kaggle 提供的无标签测试集，不能用于监督评估。监督评估只使用 `cs-training.csv` 内部的稳定划分：

- 哈希：`pmod(xxhash64(row_id, seed), 10000)`
- 随机种子：`42`
- 比例：`70% / 15% / 15%`
- 桶边界：`[0, 7000)` 为 `train`，`[7000, 8500)` 为 `validation`，`[8500, 10000)` 为 `test`
- 划分不读取标签，三个划分互斥并覆盖全部训练行；
- 这里的 `test` 是训练集内部 holdout，不等于 `cs-test.csv`。

S1 在原始 150000 行上按固定哈希完成划分（清洗前）：

| 划分 | 行数 | 正例数 | 正例率 |
|---|---:|---:|---:|
| train | 105040 | 6994 | 0.06658416 |
| validation | 22550 | 1519 | 0.06736142 |
| test | 22410 | 1513 | 0.06751450 |

S2 清洗并移除 609 条重复业务副本后，划分标签保持不变；清洗后 149391 行的实际计数为：

| 划分 | 行数 |
|---|---:|
| train | 104610 |
| validation | 22454 |
| test | 22327 |

S1 原始画像见 `reports/s1/data_profile.json`；S3 模型输入计数见 `reports/s3/model_summary.json`。

## 7. 路径契约

- 本地相对路径解析为项目根目录下的绝对 `file://` URI；
- 显式 `hdfs://` URI 原样保留；
- `configs/local.yaml` 使用 `file://` 语义解析本地资源；
- `configs/yarn.yaml` 使用 HDFS URI；
- 业务代码不得硬编码当前机器的绝对路径。

当前资源路径：

```text
file:///home/bieaz/credit-default-prediction/data/raw/give-me-some-credit/cs-training.csv
file:///home/bieaz/credit-default-prediction/data/raw/give-me-some-credit/cs-test.csv
hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv
hdfs://localhost:9000/data/give-me-some-credit/raw/cs-test.csv
```

## 8. S4 回放契约

原始数据没有事件时间。S4 回放 `cs-test.csv` 时必须区分模拟时间与真实接收时间：

- `application_id = cs-test-{row_id}`；
- `event_time` 由回放程序按虚拟时钟生成，只表示模拟事件顺序；
- `ingest_time` 由生产者在实际发送或接收时记录；
- 不得把 `event_time` 声称为原始业务发生时间；
- `cs-test.csv` 没有标签，回放消息不得伪造监督标签；
- `row_id` 和标签不进入模型特征。

S2 的清洗规则不修改原始字段含义、校验值或标签限制。
