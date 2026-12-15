CREATE TABLE IF NOT EXISTS eda_column_profile (
  column_name VARCHAR(128) PRIMARY KEY,
  data_type VARCHAR(64) NOT NULL,
  null_count BIGINT NOT NULL,
  null_rate DOUBLE,
  distinct_count BIGINT NOT NULL,
  min_value VARCHAR(128),
  max_value VARCHAR(128)
);

CREATE TABLE IF NOT EXISTS eda_default_rate_by_utilization (
  bucket_order INT NOT NULL,
  bucket VARCHAR(64) NOT NULL,
  row_count BIGINT NOT NULL,
  default_count BIGINT NOT NULL,
  default_rate DOUBLE,
  PRIMARY KEY (bucket_order, bucket)
);

CREATE TABLE IF NOT EXISTS eda_default_rate_by_age (
  bucket_order INT NOT NULL,
  bucket VARCHAR(64) NOT NULL,
  row_count BIGINT NOT NULL,
  default_count BIGINT NOT NULL,
  default_rate DOUBLE,
  PRIMARY KEY (bucket_order, bucket)
);

CREATE TABLE IF NOT EXISTS eda_default_rate_by_delinquency (
  bucket_order INT NOT NULL,
  bucket VARCHAR(64) NOT NULL,
  row_count BIGINT NOT NULL,
  default_count BIGINT NOT NULL,
  default_rate DOUBLE,
  PRIMARY KEY (bucket_order, bucket)
);

CREATE TABLE IF NOT EXISTS eda_missing_income_analysis (
  bucket_order INT NOT NULL,
  bucket VARCHAR(64) NOT NULL,
  row_count BIGINT NOT NULL,
  default_count BIGINT NOT NULL,
  default_rate DOUBLE,
  PRIMARY KEY (bucket_order, bucket)
);
