-- =========================================================
-- STAR SCHEMA DATA WAREHOUSE (HISTORIS - AIRFLOW ETL PANDAS)
-- =========================================================

CREATE TABLE IF NOT EXISTS dim_building (
  building_key SERIAL PRIMARY KEY,
  building_id VARCHAR(20) UNIQUE NOT NULL,
  building_name VARCHAR(100) NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_device (
  device_key SERIAL PRIMARY KEY,
  device_id VARCHAR(30) UNIQUE NOT NULL,
  device_type VARCHAR(30) NOT NULL,
  building_id VARCHAR(20) NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_time (
  time_key SERIAL PRIMARY KEY,
  full_timestamp TIMESTAMP UNIQUE NOT NULL,
  date_value DATE NOT NULL,
  hour_value SMALLINT NOT NULL,
  day_name VARCHAR(20) NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_alert_type (
  alert_type_key SERIAL PRIMARY KEY,
  alert_code VARCHAR(50) UNIQUE NOT NULL,
  alert_name VARCHAR(100) NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_device_metric_hourly (
  metric_id BIGSERIAL PRIMARY KEY,
  time_key INT REFERENCES dim_time(time_key),
  building_key INT REFERENCES dim_building(building_key),
  device_key INT REFERENCES dim_device(device_key),
  avg_traffic_mbps NUMERIC(12,3),
  max_traffic_mbps NUMERIC(12,3),
  avg_clients NUMERIC(12,3),
  avg_latency_ms NUMERIC(12,3),
  avg_packet_loss_pct NUMERIC(8,3),
  quality_rejected_count INT DEFAULT 0
);

CREATE TABLE IF NOT EXISTS fact_sla_window (
  sla_id BIGSERIAL PRIMARY KEY,
  time_key INT REFERENCES dim_time(time_key),
  building_key INT REFERENCES dim_building(building_key),
  latency_p95_ms NUMERIC(12,3),
  packet_loss_pct NUMERIC(8,3),
  sla_compliance_pct NUMERIC(8,3),
  compliant BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_alert (
  alert_id BIGSERIAL PRIMARY KEY,
  time_key INT REFERENCES dim_time(time_key),
  building_key INT REFERENCES dim_building(building_key),
  device_key INT REFERENCES dim_device(device_key),
  alert_type_key INT REFERENCES dim_alert_type(alert_type_key),
  severity VARCHAR(20) NOT NULL,
  message TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_data_quality (
  quality_id BIGSERIAL PRIMARY KEY,
  time_key INT REFERENCES dim_time(time_key),
  issue_type VARCHAR(50) NOT NULL,
  inserted_count INT NOT NULL,
  caught_count INT NOT NULL
);

-- =========================================================
-- REAL-TIME STREAMING SINK TABLES (SPARK STRUCTURED STREAMING)
-- Tidak di-truncate oleh ETL historis; dipakai langsung oleh Grafana & Flask.
-- =========================================================

CREATE TABLE IF NOT EXISTS rt_metrics_1m (
  window_start TIMESTAMP NOT NULL,
  window_end TIMESTAMP NOT NULL,
  building_id VARCHAR(20) NOT NULL,
  building_name VARCHAR(100) NOT NULL,
  avg_port_in_mbps NUMERIC(12,3),
  max_port_in_mbps NUMERIC(12,3),
  avg_port_out_mbps NUMERIC(12,3),
  total_traffic_mbps NUMERIC(12,3),
  total_wifi_clients NUMERIC(12,2),
  avg_latency_ms NUMERIC(12,3),
  max_latency_ms NUMERIC(12,3),
  avg_packet_loss_pct NUMERIC(8,3),
  message_count INT DEFAULT 0,
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (window_start, building_id)
);

CREATE TABLE IF NOT EXISTS rt_sla_5m (
  window_start TIMESTAMP NOT NULL,
  window_end TIMESTAMP NOT NULL,
  building_id VARCHAR(20) NOT NULL,
  building_name VARCHAR(100) NOT NULL,
  latency_p95_ms NUMERIC(12,3),
  packet_loss_pct NUMERIC(8,3),
  sample_count INT DEFAULT 0,
  compliant BOOLEAN NOT NULL,
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (window_start, building_id)
);

CREATE TABLE IF NOT EXISTS rt_device_status (
  device_id VARCHAR(30) PRIMARY KEY,
  device_type VARCHAR(30) NOT NULL,
  building_id VARCHAR(20) NOT NULL,
  building_name VARCHAR(100) NOT NULL,
  status VARCHAR(20) NOT NULL,
  last_seen TIMESTAMP NOT NULL,
  seconds_since_seen NUMERIC(12,1) DEFAULT 0,
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS rt_alerts (
  alert_id BIGSERIAL PRIMARY KEY,
  event_timestamp TIMESTAMP NOT NULL,
  building_id VARCHAR(20) NOT NULL,
  building_name VARCHAR(100) NOT NULL,
  device_id VARCHAR(30),
  alert_code VARCHAR(50) NOT NULL,
  severity VARCHAR(20) NOT NULL,
  metric_value NUMERIC(12,3),
  threshold_value NUMERIC(12,3),
  window_label VARCHAR(30),
  message TEXT NOT NULL,
  dedup_key VARCHAR(160) UNIQUE,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS rt_traffic_anomalies (
  anomaly_id BIGSERIAL PRIMARY KEY,
  event_timestamp TIMESTAMP NOT NULL,
  building_id VARCHAR(20) NOT NULL,
  building_name VARCHAR(100) NOT NULL,
  device_id VARCHAR(30) NOT NULL,
  actual_mbps NUMERIC(12,3) NOT NULL,
  mean_mbps NUMERIC(12,3) NOT NULL,
  lower_bound_mbps NUMERIC(12,3) NOT NULL,
  upper_bound_mbps NUMERIC(12,3) NOT NULL,
  direction VARCHAR(20) NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_rt_metrics_1m_time ON rt_metrics_1m (window_start DESC);
CREATE INDEX IF NOT EXISTS idx_rt_sla_5m_time ON rt_sla_5m (window_start DESC);
CREATE INDEX IF NOT EXISTS idx_rt_alerts_time ON rt_alerts (event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_rt_anomalies_time ON rt_traffic_anomalies (event_timestamp DESC);
