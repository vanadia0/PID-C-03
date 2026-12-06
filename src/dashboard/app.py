import os
import subprocess
from datetime import datetime, timezone

import psycopg2
from flask import Flask, jsonify, render_template, request
from pymongo import MongoClient

try:
    import pymysql
except ImportError:
    pymysql = None


app = Flask(__name__)
POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://pid:pidpassword@localhost:5432/network_warehouse")
MONGODB_URI = os.getenv("MONGODB_URI", "mongodb://pid:pidpassword@localhost:27018/network_telemetry?authSource=admin")
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "network_telemetry")

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "network_master")
MYSQL_USER = os.getenv("MYSQL_USER", "pid")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "pidpassword")


def query(sql, params=None):
    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            columns = [desc[0] for desc in cur.description]
            rows = []
            for row in cur.fetchall():
                item = {}
                for col, val in zip(columns, row):
                    if isinstance(val, datetime):
                        item[col] = val.isoformat()
                    elif hasattr(val, "isoformat"):
                        item[col] = val.isoformat()
                    elif hasattr(val, "__float__") and not isinstance(val, (int, float, bool)):
                        item[col] = float(val)
                    else:
                        item[col] = val
                rows.append(item)
            return rows


def get_mongo_db():
    client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=2000)
    return client, client[MONGO_DATABASE]


def query_mysql(sql):
    if pymysql is None:
        return []
    conn = pymysql.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        connect_timeout=2,
        cursorclass=pymysql.cursors.DictCursor,
    )
    with conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = []
            for row in cur.fetchall():
                item = {}
                for k, v in row.items():
                    if hasattr(v, "isoformat"):
                        item[k] = v.isoformat()
                    elif hasattr(v, "__float__") and not isinstance(v, (int, float, bool)):
                        item[k] = float(v)
                    else:
                        item[k] = v
                rows.append(item)
            return rows


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/status")
def status():
    checks = {
        "mysql": False,
        "mongo": False,
        "warehouse": False,
        "streaming_active": False,
    }
    try:
        query_mysql("SELECT 1 AS ok")
        checks["mysql"] = True
    except Exception:
        pass
    try:
        client, db = get_mongo_db()
        with client:
            client.admin.command("ping")
            checks["mongo"] = True
            latest = db.raw_network_metrics.find_one({"source": "streaming"}, sort=[("received_at", -1)])
            if latest:
                checks["streaming_active"] = True
    except Exception:
        pass
    try:
        query("SELECT 1")
        checks["warehouse"] = True
    except Exception:
        pass
    core_ok = checks["mysql"] and checks["mongo"] and checks["warehouse"]
    return jsonify({"status": "online" if core_ok else "degraded", "checks": checks})


@app.get("/api/master")
def master_data():
    try:
        return jsonify({
            "buildings": query_mysql("SELECT building_id, building_name, campus_zone, sla_latency_ms, sla_loss_pct FROM dim_building ORDER BY building_id"),
            "thresholds": query_mysql("SELECT threshold_name, threshold_value, unit FROM dim_threshold ORDER BY threshold_name"),
            "device_summary": query_mysql("SELECT device_type, COUNT(*) AS total FROM dim_device GROUP BY device_type ORDER BY device_type"),
        })
    except Exception as exc:
        return jsonify({"error": str(exc), "buildings": [], "thresholds": [], "device_summary": []}), 500


@app.post("/api/ingest")
def ingest():
    payload = request.get_json(silent=True)
    if not payload:
        return jsonify({"error": "JSON payload wajib"}), 400
    required = {"device_id", "device_type", "building_id", "timestamp", "data"}
    missing = required - payload.keys()
    if missing:
        return jsonify({"error": f"Field wajib hilang: {', '.join(sorted(missing))}"}), 400
    payload["received_at"] = datetime.now(timezone.utc)
    payload.setdefault("quality_status", "valid")
    payload.setdefault("source", "api")
    client, db = get_mongo_db()
    with client:
        result = db.raw_network_metrics.insert_one(payload)
    return jsonify({"inserted_id": str(result.inserted_id)})


@app.post("/api/stream/alerts")
def ingest_stream_alert():
    payload = request.get_json(silent=True)
    if not payload:
        return jsonify({"error": "JSON payload wajib"}), 400
    required = {"timestamp", "building_id", "alert_code", "message"}
    missing = required - payload.keys()
    if missing:
        return jsonify({"error": f"Field wajib hilang: {', '.join(sorted(missing))}"}), 400
    try:
        timestamp = datetime.fromisoformat(str(payload["timestamp"]).replace("Z", "+00:00"))
    except ValueError:
        return jsonify({"error": "timestamp harus berupa ISO-8601"}), 400

    payload["timestamp"] = timestamp
    payload["received_at"] = datetime.now(timezone.utc)
    payload.setdefault("source", "streaming")
    client, db = get_mongo_db()
    with client:
        result = db.streaming_alerts.insert_one(payload)
    return jsonify({"inserted_id": str(result.inserted_id)}), 201


# =========================================================
# REAL-TIME STREAMING ENDPOINTS (SPARK -> MONGODB / RT TABLES)
# =========================================================

@app.get("/api/realtime/metrics")
def realtime_metrics():
    try:
        rows = query("""
            SELECT window_start, window_end, building_id, building_name,
                   ROUND(avg_port_in_mbps::numeric, 2) AS avg_port_in_mbps,
                   ROUND(max_port_in_mbps::numeric, 2) AS max_port_in_mbps,
                   ROUND(avg_port_out_mbps::numeric, 2) AS avg_port_out_mbps,
                   ROUND(total_traffic_mbps::numeric, 2) AS total_traffic_mbps,
                   ROUND(total_wifi_clients::numeric, 0) AS total_wifi_clients,
                   ROUND(avg_latency_ms::numeric, 2) AS avg_latency_ms,
                   ROUND(avg_packet_loss_pct::numeric, 3) AS avg_packet_loss_pct,
                   message_count
            FROM rt_metrics_1m
            ORDER BY window_start DESC, building_id
            LIMIT 20
        """)
        return jsonify(rows)
    except Exception:
        return jsonify([])


@app.get("/api/realtime/sla")
def realtime_sla():
    try:
        rows = query("""
            SELECT window_start, window_end, building_id, building_name,
                   ROUND(latency_p95_ms::numeric, 2) AS latency_p95_ms,
                   ROUND(packet_loss_pct::numeric, 3) AS packet_loss_pct,
                   sample_count, compliant
            FROM rt_sla_5m
            ORDER BY window_start DESC, building_id
            LIMIT 20
        """)
        return jsonify(rows)
    except Exception:
        return jsonify([])


@app.get("/api/realtime/devices")
def realtime_devices():
    try:
        rows = query("""
            SELECT device_id, device_type, building_id, building_name,
                   status, last_seen, ROUND(seconds_since_seen::numeric, 1) AS seconds_since_seen
            FROM rt_device_status
            ORDER BY CASE WHEN status = 'offline' THEN 0 ELSE 1 END, building_id, device_id
        """)
        return jsonify(rows)
    except Exception:
        return jsonify([])


@app.get("/api/realtime/alerts")
def realtime_alerts():
    try:
        rows = query("""
            SELECT event_timestamp, building_id, building_name, device_id,
                   alert_code, severity, metric_value, threshold_value, window_label, message
            FROM rt_alerts
            ORDER BY event_timestamp DESC
            LIMIT 50
        """)
        return jsonify(rows)
    except Exception:
        return jsonify([])


@app.get("/api/realtime/quality")
def realtime_quality():
    try:
        client, db = get_mongo_db()
        with client:
            docs = list(db.quality_reports.find({"source": "streaming"}))
        injected = {}
        captured = {}
        for doc in docs:
            for k, v in (doc.get("injected") or {}).items():
                injected[k] = injected.get(k, 0) + int(v)
            for k, v in (doc.get("captured") or {}).items():
                captured[k] = captured.get(k, 0) + int(v)
        keys = sorted(set(injected.keys()) | set(captured.keys()))
        return jsonify([
            {"issue_type": k, "inserted_count": injected.get(k, 0), "caught_count": captured.get(k, 0)}
            for k in keys
        ])
    except Exception:
        return jsonify([])


# =========================================================
# HISTORICAL WAREHOUSE ENDPOINTS (STAR SCHEMA)
# =========================================================

@app.get("/api/sla")
def sla():
    return jsonify(query("""
        SELECT b.building_name, t.date_value,
               ROUND(AVG(f.sla_compliance_pct)::numeric, 2) AS compliance_pct,
               ROUND(MAX(f.latency_p95_ms)::numeric, 2) AS latency_p95_ms,
               ROUND(MAX(f.packet_loss_pct)::numeric, 3) AS packet_loss_pct
        FROM fact_sla_window f
        JOIN dim_building b ON b.building_key = f.building_key
        JOIN dim_time t ON t.time_key = f.time_key
        GROUP BY b.building_name, t.date_value
        ORDER BY t.date_value DESC, b.building_name
    """))


@app.get("/api/buildings")
def buildings():
    return jsonify(query("""
        SELECT b.building_name,
               ROUND(AVG(f.latency_p95_ms)::numeric, 2) AS avg_latency_p95_ms,
               ROUND(AVG(f.packet_loss_pct)::numeric, 3) AS avg_packet_loss_pct,
               ROUND(AVG(f.sla_compliance_pct)::numeric, 2) AS avg_compliance_pct,
               COALESCE((SELECT COUNT(*) FROM fact_alert a WHERE a.building_key = b.building_key), 0) AS alert_count
        FROM dim_building b
        LEFT JOIN fact_sla_window f ON f.building_key = b.building_key
        GROUP BY b.building_key, b.building_name
        ORDER BY alert_count DESC, avg_compliance_pct ASC
    """))


@app.get("/api/alerts")
def alerts():
    return jsonify(query("""
        SELECT f.alert_id, b.building_name, d.alert_name, f.severity,
               f.message, t.full_timestamp
        FROM fact_alert f
        JOIN dim_building b ON b.building_key = f.building_key
        JOIN dim_alert_type d ON d.alert_type_key = f.alert_type_key
        JOIN dim_time t ON t.time_key = f.time_key
        ORDER BY t.full_timestamp DESC
        LIMIT 100
    """))


@app.get("/api/quality")
def quality():
    return jsonify(query("""
        SELECT issue_type, SUM(inserted_count) AS inserted_count,
               SUM(caught_count) AS caught_count
        FROM fact_data_quality
        GROUP BY issue_type
        ORDER BY issue_type
    """))


@app.get("/api/metrics")
def metrics():
    return jsonify(query("""
        SELECT b.building_name, t.full_timestamp,
               ROUND(AVG(f.avg_traffic_mbps)::numeric, 2) AS avg_traffic_mbps,
               ROUND(SUM(COALESCE(f.avg_clients, 0))::numeric, 0) AS total_clients
        FROM fact_device_metric_hourly f
        JOIN dim_building b ON b.building_key = f.building_key
        JOIN dim_time t ON t.time_key = f.time_key
        GROUP BY b.building_name, t.full_timestamp
        ORDER BY t.full_timestamp DESC
        LIMIT 200
    """))


@app.post("/api/run-etl")
def run_etl():
    result = subprocess.run(
        ["python", "/app/etl/etl_network.py"],
        capture_output=True,
        text=True,
        env=os.environ.copy(),
    )
    if result.returncode != 0:
        return jsonify({"error": result.stderr}), 500
    return jsonify({"output": result.stdout})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
