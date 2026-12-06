CREATE DATABASE IF NOT EXISTS network_master;
USE network_master;

CREATE TABLE IF NOT EXISTS dim_building (
  building_id VARCHAR(20) PRIMARY KEY,
  building_name VARCHAR(100) NOT NULL,
  campus_zone VARCHAR(50) NOT NULL DEFAULT 'Kampus Utama',
  sla_latency_ms INT NOT NULL DEFAULT 100,
  sla_loss_pct DECIMAL(5,2) NOT NULL DEFAULT 2.00
);

CREATE TABLE IF NOT EXISTS dim_device (
  device_id VARCHAR(30) PRIMARY KEY,
  device_type VARCHAR(30) NOT NULL,
  building_id VARCHAR(20) NOT NULL,
  status VARCHAR(20) NOT NULL DEFAULT 'active',
  installed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (building_id) REFERENCES dim_building(building_id)
);

CREATE TABLE IF NOT EXISTS dim_threshold (
  threshold_name VARCHAR(50) PRIMARY KEY,
  threshold_value DECIMAL(10,3) NOT NULL,
  unit VARCHAR(20) NOT NULL
);

INSERT INTO dim_building (building_id, building_name, campus_zone, sla_latency_ms, sla_loss_pct) VALUES
('B-01', 'Gedung A', 'Zona Akademik Utara', 100, 2.00),
('B-02', 'Gedung B', 'Zona Akademik Selatan', 100, 2.00)
ON DUPLICATE KEY UPDATE
  building_name = VALUES(building_name),
  campus_zone = VALUES(campus_zone),
  sla_latency_ms = VALUES(sla_latency_ms),
  sla_loss_pct = VALUES(sla_loss_pct);

INSERT INTO dim_threshold (threshold_name, threshold_value, unit) VALUES
('latency_p95_ms', 100.000, 'ms'),
('packet_loss_pct', 2.000, 'pct'),
('heartbeat_seconds', 120.000, 'seconds'),
('moving_average_window_seconds', 3600.000, 'seconds'),
('moving_average_sigma', 3.000, 'sigma')
ON DUPLICATE KEY UPDATE
  threshold_value = VALUES(threshold_value),
  unit = VALUES(unit);

INSERT INTO dim_device (device_id, device_type, building_id, status) VALUES
-- 8 Switches (4 per gedung, selaras dengan config/campus.json)
('SW-B01-01', 'switch', 'B-01', 'active'),
('SW-B01-02', 'switch', 'B-01', 'active'),
('SW-B01-03', 'switch', 'B-01', 'active'),
('SW-B01-04', 'switch', 'B-01', 'active'),
('SW-B02-01', 'switch', 'B-02', 'active'),
('SW-B02-02', 'switch', 'B-02', 'active'),
('SW-B02-03', 'switch', 'B-02', 'active'),
('SW-B02-04', 'switch', 'B-02', 'active'),
-- 12 Access Points (6 per gedung)
('AP-B01-01', 'access_point', 'B-01', 'active'),
('AP-B01-02', 'access_point', 'B-01', 'active'),
('AP-B01-03', 'access_point', 'B-01', 'active'),
('AP-B01-04', 'access_point', 'B-01', 'active'),
('AP-B01-05', 'access_point', 'B-01', 'active'),
('AP-B01-06', 'access_point', 'B-01', 'active'),
('AP-B02-01', 'access_point', 'B-02', 'active'),
('AP-B02-02', 'access_point', 'B-02', 'active'),
('AP-B02-03', 'access_point', 'B-02', 'active'),
('AP-B02-04', 'access_point', 'B-02', 'active'),
('AP-B02-05', 'access_point', 'B-02', 'active'),
('AP-B02-06', 'access_point', 'B-02', 'active'),
-- 4 Latency Probes (2 per gedung)
('LP-B01-01', 'latency_probe', 'B-01', 'active'),
('LP-B01-02', 'latency_probe', 'B-01', 'active'),
('LP-B02-01', 'latency_probe', 'B-02', 'active'),
('LP-B02-02', 'latency_probe', 'B-02', 'active')
ON DUPLICATE KEY UPDATE
  device_type = VALUES(device_type),
  building_id = VALUES(building_id),
  status = VALUES(status);
