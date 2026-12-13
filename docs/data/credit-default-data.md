# Give Me Some Credit 数据说明

> 本文记录 S1 数据契约。S1 只读取、校验和描述原始数据，不执行清洗、特征工程或模型训练。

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
- 本阶段不填补、不删除、不截断异常值，清洗策略留给 S2。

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

96/98 是逾期次数字段中的特殊编码，S1 只统计包含这些编码的行，不擅自映射或删除；映射规则必须在 S2 明确记录。

## 4. 标签限制与内部划分

`cs-test.csv` 的 `SeriousDlqin2yrs` 全部为空，是 Kaggle 提供的无标签测试集，不能用于监督评估。监督评估只使用 `cs-training.csv` 内部的稳定划分：

- 哈希：`pmod(xxhash64(row_id, seed), 10000)`
- 随机种子：`42`
- 比例：`70% / 15% / 15%`
- 桶边界：`[0, 7000)` 为 `train`，`[7000, 8500)` 为 `validation`，`[8500, 10000)` 为 `test`
- 划分不读取标签，三个划分互斥并覆盖全部训练行；
- 这里的 `test` 是训练集内部 holdout，不等于 `cs-test.csv`。

真实训练集的划分结果：

| 划分 | 行数 | 正例数 | 正例率 |
|---|---:|---:|---:|
| train | 105040 | 6994 | 0.06658416 |
| validation | 22550 | 1519 | 0.06736142 |
| test | 22410 | 1513 | 0.06751450 |

完整机器可读画像见 `reports/s1/data_profile.json`。

## 5. 路径契约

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

## 6. S4 回放契约

原始数据没有事件时间。S4 回放 `cs-test.csv` 时必须区分模拟时间与真实接收时间：

- `application_id = cs-test-{row_id}`；
- `event_time` 由回放程序按虚拟时钟生成，只表示模拟事件顺序；
- `ingest_time` 由生产者在实际发送或接收时记录；
- 不得把 `event_time` 声称为原始业务发生时间；
- `cs-test.csv` 没有标签，回放消息不得伪造监督标签；
- `row_id` 和标签不进入模型特征。

S2 可以提出清洗规则，但不得修改本文已记录的原始字段含义、校验值或标签限制。
