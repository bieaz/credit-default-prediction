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

CREATE TABLE IF NOT EXISTS model_comparison (
  model_version VARCHAR(64) NOT NULL,
  model_name VARCHAR(64) NOT NULL,
  evaluation_split VARCHAR(16) NOT NULL,
  model_type VARCHAR(32) NOT NULL,
  imbalance_strategy VARCHAR(32) NOT NULL,
  decision_threshold DOUBLE NOT NULL,
  auc DOUBLE NOT NULL,
  ks DOUBLE NOT NULL,
  accuracy DOUBLE NOT NULL,
  `precision` DOUBLE NOT NULL,
  recall DOUBLE NOT NULL,
  f1 DOUBLE NOT NULL,
  tp BIGINT NOT NULL,
  fp BIGINT NOT NULL,
  tn BIGINT NOT NULL,
  fn BIGINT NOT NULL,
  is_best TINYINT NOT NULL,
  spark_version VARCHAR(32) NOT NULL,
  trained_at VARCHAR(40) NOT NULL,
  PRIMARY KEY (model_name, evaluation_split)
);


CREATE TABLE IF NOT EXISTS stream_predictions (
  schema_version VARCHAR(32) NOT NULL,
  application_id VARCHAR(128) NOT NULL,
  event_time VARCHAR(40) NOT NULL,
  ingest_time VARCHAR(40) NOT NULL,
  prediction_time VARCHAR(40) NOT NULL,
  probability_default DOUBLE NOT NULL,
  prediction TINYINT NOT NULL,
  risk_band VARCHAR(16) NOT NULL,
  model_version VARCHAR(64) NOT NULL,
  PRIMARY KEY (application_id, model_version)
);

CREATE TABLE IF NOT EXISTS stream_predictions_stage (
  schema_version VARCHAR(32) NOT NULL,
  application_id VARCHAR(128) NOT NULL,
  event_time VARCHAR(40) NOT NULL,
  ingest_time VARCHAR(40) NOT NULL,
  prediction_time VARCHAR(40) NOT NULL,
  probability_default DOUBLE NOT NULL,
  prediction TINYINT NOT NULL,
  risk_band VARCHAR(16) NOT NULL,
  model_version VARCHAR(64) NOT NULL
);

CREATE TABLE IF NOT EXISTS stream_window_metrics (
  window_start VARCHAR(40) NOT NULL,
  window_end VARCHAR(40) NOT NULL,
  model_version VARCHAR(64) NOT NULL,
  event_count BIGINT NOT NULL,
  default_count BIGINT NOT NULL,
  avg_probability_default DOUBLE NOT NULL,
  low_risk_count BIGINT NOT NULL,
  medium_risk_count BIGINT NOT NULL,
  high_risk_count BIGINT NOT NULL,
  PRIMARY KEY (window_start, window_end, model_version)
);

CREATE TABLE IF NOT EXISTS stream_window_metrics_stage (
  window_start VARCHAR(40) NOT NULL,
  window_end VARCHAR(40) NOT NULL,
  model_version VARCHAR(64) NOT NULL,
  event_count BIGINT NOT NULL,
  default_count BIGINT NOT NULL,
  avg_probability_default DOUBLE NOT NULL,
  low_risk_count BIGINT NOT NULL,
  medium_risk_count BIGINT NOT NULL,
  high_risk_count BIGINT NOT NULL
);
