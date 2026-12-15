# 配置目录说明

配置分为两层：

1. `configs/local.yaml` 和 `configs/yarn.yaml` 保存可提交的非秘密运行配置；
2. 本地 `.env` 或进程环境变量保存连接地址覆盖值和 MySQL 密码，不提交版本库。

当前 `load_config()` 支持的 YAML 配置：

- `app_env`：环境名称；
- `spark.master`：Spark master，本地为 `local[2]`，YARN 为 `yarn`；
- `paths.raw_training`、`paths.raw_test`：原始训练/无标签测试数据路径；
- `paths.cleaned_data`：清洗后 Parquet 输出路径；
- `paths.replay_data`：后续 S4 回放路径；
- `split`：固定随机种子和 70/15/15 划分比例；
- `mysql.host`、`mysql.port`、`mysql.database`、`mysql.user`：非秘密的 MySQL 连接默认值。

MySQL 密码只从 `MYSQL_PASSWORD` 读取。`MYSQL_HOST`、`MYSQL_PORT`、`MYSQL_DATABASE`、`MYSQL_USER` 也可在本地环境中覆盖 YAML，便于切换测试环境。`mysql_environ()` 只提取这五个变量，避免 shell 中的 `SPARK_MASTER` 等无关值覆盖所选配置文件。

路径约定：

- 本地相对路径由 `load_config()` 解析为项目根目录下的绝对 `file://` URI；
- 显式 `hdfs://` URI 原样保留；
- 原始训练数据：`data/raw/give-me-some-credit/cs-training.csv`；
- 原始无标签测试数据：`data/raw/give-me-some-credit/cs-test.csv`；
- 本地清洗后 Parquet：`data/cleaned/applications/`；
- HDFS 训练数据：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv`；
- HDFS 清洗后 Parquet：`hdfs://localhost:9000/data/give-me-some-credit/cleaned/applications`。

不要在任何 YAML、脚本、测试或 Git 文件中写入真实密码。`.env.example` 只包含占位值和变量说明。
