# 配置目录说明

配置分为两层：

1. `configs/local.yaml` 和 `configs/yarn.yaml` 保存可提交的非秘密运行配置；
2. 本地 `.env` 或进程环境变量保存连接地址覆盖值和 MySQL 密码，不提交版本库。

## YAML 配置节

当前稳定主线（S0—S7）使用的 YAML 配置节：

- `app_env`：环境名称；
- `spark.master`：Spark master，本地为 `local[2]`，YARN 为 `yarn`；
- `paths.raw_training`、`paths.raw_test`：原始训练/无标签测试数据路径；
- `paths.cleaned_data`：清洗后 Parquet 输出路径；
- `paths.replay_data`：S4 回放摘要和临时输出路径；
- `split`：固定随机种子和 70/15/15 划分比例；
- `mysql`：非秘密的 MySQL 连接默认值；
- `model`：模型版本、输出目录、特征截断上限、阈值搜索和 LR/GBT 训练参数；
- `kafka`：bootstrap servers、raw/prediction/smoke topic、分区数与副本数；
- `replay`：模拟事件起点、事件间隔、迟到概率、随机种子和发送速率；
- `streaming`：S5 在线推理 checkpoint、触发间隔和起始 offset；
- `window`：S6 独立 checkpoint、触发间隔、起始 offset、窗口时长和 Watermark 延迟；
- `dashboard`：S7 Dashboard 监听地址、端口、轮询间隔、最近预测数上限和最近窗口数上限。

配置文件中的连接地址是默认值；本地 `.env` 或进程环境可以覆盖非秘密配置。当前实现支持的主要环境变量包括：

- `APP_ENV`、`SPARK_MASTER`；
- `RAW_TRAINING_PATH`、`RAW_TEST_PATH`、`CLEAN_DATA_PATH`、`REPLAY_DATA_PATH`；
- `SPLIT_SEED`、`TRAIN_RATIO`、`VALIDATION_RATIO`、`TEST_RATIO`；
- `MYSQL_HOST`、`MYSQL_PORT`、`MYSQL_DATABASE`、`MYSQL_USER`；
- `KAFKA_BOOTSTRAP_SERVERS`、`KAFKA_RAW_TOPIC`、`KAFKA_PREDICTION_TOPIC`、`KAFKA_SMOKE_TOPIC`。

`mysql_environ()` 只提取 MySQL 相关变量，避免 shell 中的其他环境变量意外覆盖所选配置。

## 密码与本地环境

MySQL 密码只从 `MYSQL_PASSWORD` 读取，不得写入 YAML、脚本、测试、日志或 Git。`.env.example` 只包含占位值和变量说明。

## 路径约定

- 本地相对路径由 `load_config()` 解析为项目根目录下的绝对 `file://` URI；
- 显式 `hdfs://` URI 原样保留；
- 原始训练数据：`data/raw/give-me-some-credit/cs-training.csv`；
- 原始无标签测试数据：`data/raw/give-me-some-credit/cs-test.csv`；
- 本地清洗后 Parquet：`data/cleaned/applications/`；
- HDFS 训练数据：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv`；
- HDFS 清洗后 Parquet：`hdfs://localhost:9000/data/give-me-some-credit/cleaned/applications`。

不要在任何 YAML、脚本、测试或 Git 文件中写入真实密码。
