# 配置目录说明

配置分为两层：

1. `.env` 保存本机连接信息和密码，不提交版本库；
2. `configs/local.yaml` 和 `configs/yarn.yaml` 保存可提交的运行配置，分别对应本地模式与 YARN 模式。

当前 S0 只建立配置目录和样例，不提前实现 S1/S2 的配置加载代码。

路径约定：

- 原始训练数据：`data/raw/give-me-some-credit/cs-training.csv`
- 原始测试数据：`data/raw/give-me-some-credit/cs-test.csv`
- 清洗后 Parquet：`data/cleaned/applications/`
- HDFS 训练数据：`hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv`

不要在配置文件中写入真实密码。
