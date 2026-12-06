from __future__ import annotations
import json
import math
import os
import re
import statistics
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

try:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        ArrayType,
        MapType,
        StringType,
        StructField,
        StructType,
    )
except ImportError:
    DataFrame = Any
    SparkSession = None
    F = None
    ArrayType = MapType = StringType = StructField = StructType = None

try:
    from pymongo import MongoClient, UpdateOne
except ImportError:
    MongoClient = None
    UpdateOne = None

try:
    import psycopg2
except ImportError:
    psycopg2 = None

try:
    import pymysql
except ImportError:
    pymysql = None


QUALITY_TYPES = (
    "counter_reset",
    "inconsistent_unit",
    "ambiguous_unit",
    "missing_heartbeat",
)

DEFAULT_THRESHOLDS = {
    "latency_p95_ms": 100.0,
    "packet_loss_pct": 2.0,
    "heartbeat_seconds": 120.0,
    "moving_average_window_seconds": 3600.0,
    "moving_average_sigma": 3.0,
}

# Stateful tracking across micro-batches
_HEARTBEATS: dict[str, datetime] = {}
_DEVICE_META: dict[str, dict[str, str]] = {}
_BUILDING_NAMES: dict[str, str] = {"B-01": "Gedung A", "B-02": "Gedung B"}
_OFFLINE_ACTIVE: set[str] = set()
_PREV_SWITCH_COUNTERS: dict[str, tuple[int | None, int | None]] = {}
_WINDOW_1M_AP_CLIENTS: dict[tuple[datetime, str], dict[str, float]] = defaultdict(dict)
_TRAFFIC_HISTORY: dict[tuple[str, str], deque[tuple[datetime, float]]] = defaultdict(
    lambda: deque(maxlen=3600)
)
_THRESHOLDS: dict[str, float] = dict(DEFAULT_THRESHOLDS)


def load_mysql_config() -> dict[str, Any]:
    """Load buildings, devices, and thresholds from MySQL master DB (with campus.json fallback)."""
    buildings = dict(_BUILDING_NAMES)
    devices: dict[str, dict[str, str]] = {}
    thresholds = dict(DEFAULT_THRESHOLDS)

    inv_path = Path(os.getenv("INVENTORY_PATH", "/app/config/campus.json"))
    if inv_path.is_file():
        raw = json.loads(inv_path.read_text(encoding="utf-8"))
        for b in raw.get("buildings", []):
            buildings[b["building_id"]] = b.get("name", b["building_id"])
        for d in raw.get("devices", []):
            devices[d["device_id"]] = {
                "device_type": d["device_type"],
                "building_id": d["building_id"],
            }

    if pymysql is not None and os.getenv("MYSQL_HOST"):
        try:
            conn = pymysql.connect(
                host=os.getenv("MYSQL_HOST", "mysql"),
                port=int(os.getenv("MYSQL_PORT", "3306")),
                user=os.getenv("MYSQL_USER", "pid"),
                password=os.getenv("MYSQL_PASSWORD", "pidpassword"),
                database=os.getenv("MYSQL_DATABASE", "network_master"),
                connect_timeout=3,
                cursorclass=pymysql.cursors.DictCursor,
            )
            with conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT building_id, building_name FROM dim_building")
                    for row in cur.fetchall():
                        buildings[row["building_id"]] = row["building_name"]
                    cur.execute("SELECT device_id, device_type, building_id FROM dim_device")
                    for row in cur.fetchall():
                        devices[row["device_id"]] = {
                            "device_type": row["device_type"],
                            "building_id": row["building_id"],
                        }
                    cur.execute("SELECT threshold_name, threshold_value FROM dim_threshold")
                    for row in cur.fetchall():
                        thresholds[row["threshold_name"]] = float(row["threshold_value"])
        except Exception:
            pass

    _BUILDING_NAMES.update(buildings)
    _DEVICE_META.update(devices)
    _THRESHOLDS.update(thresholds)
    return {"buildings": buildings, "devices": devices, "thresholds": thresholds}


def normalize_throughput_mbps(value: Any) -> tuple[float | None, str]:
    """Normalize supported throughput units (bps, kbps, Mbps, gbps) and reject ambiguous values."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number = float(value)
        return (number if math.isfinite(number) and number >= 0 else None, "known")

    if isinstance(value, str):
        text = value.strip().lower()
        match = re.fullmatch(
            r"([+-]?(?:\d+(?:\.\d*)?|\.\d+))\s*(mbps|mb/s|mbit/s|kbps|kb/s|kbit/s|bps|b/s|bit/s|gbps|gb/s|gbit/s)?",
            text,
        )
        if not match:
            return None, "ambiguous"
        number = float(match.group(1))
        unit = match.group(2) or "mbps"
        if unit.startswith("k"):
            number /= 1000.0
            status = "normalized"
        elif unit.startswith("b"):
            number /= 1_000_000.0
            status = "normalized"
        elif unit.startswith("g"):
            number *= 1000.0
            status = "normalized"
        else:
            status = "known"
        if math.isfinite(number) and number >= 0:
            return number, status
    return None, "ambiguous"


def _normalize_numeric_with_unit(value: Any, suffixes: tuple[str, ...]) -> tuple[float | None, str]:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number = float(value)
        return (number if math.isfinite(number) else None, "known")
    if isinstance(value, str):
        text = value.strip().lower()
        for suffix in suffixes:
            if text.endswith(suffix):
                try:
                    number = float(text[: -len(suffix)].strip())
                    return (number if math.isfinite(number) else None, "normalized")
                except ValueError:
                    return None, "ambiguous"
        try:
            number = float(text)
            return (number if math.isfinite(number) else None, "known")
        except ValueError:
            return None, "ambiguous"
    return None, "ambiguous"


def normalize_payload(
    payload: dict[str, Any],
    *,
    prev_counters: dict[str, tuple[int | None, int | None]] | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Return a quality-safe copy and quality events detected in the payload."""
    normalized = json.loads(json.dumps(payload))
    events: list[dict[str, Any]] = []
    quality_events = normalized.get("quality_events") or []
    data = normalized.get("data") or {}
    device_id = normalized.get("device_id")
    device_type = normalized.get("device_type")
    building_id = normalized.get("building_id")
    timestamp = normalized.get("timestamp")

    # 1. Counter reset detection (algorithmic stateful check + backward-compatible fallback)
    if device_type == "switch":
        errors_raw = data.get("errors")
        uptime_raw = data.get("uptime_s")
        errors_val = int(float(errors_raw)) if errors_raw is not None else None
        uptime_val = int(float(uptime_raw)) if uptime_raw is not None else None
        if errors_val is not None:
            data["errors"] = errors_val
        if uptime_val is not None:
            data["uptime_s"] = uptime_val

        reset_detected = False
        if prev_counters is not None and device_id:
            prev = prev_counters.get(device_id)
            if prev is not None:
                prev_errors, prev_uptime = prev
                if (errors_val is not None and prev_errors is not None and errors_val < prev_errors) or (
                    uptime_val is not None and prev_uptime is not None and uptime_val < prev_uptime
                ):
                    reset_detected = True
            prev_counters[device_id] = (errors_val, uptime_val)
        elif "counter_reset" in quality_events or (errors_val == 0 and uptime_val == 0):
            reset_detected = True

        if reset_detected:
            events.append({
                "event_type": "counter_reset",
                "device_id": device_id,
                "building_id": building_id,
                "timestamp": timestamp,
                "status": "captured",
                "detail": "cumulative counter dropped (reboot/reset)",
            })
            data["counter_reset_excluded"] = True
    elif "counter_reset" in quality_events:
        events.append({
            "event_type": "counter_reset",
            "device_id": device_id,
            "building_id": building_id,
            "timestamp": timestamp,
            "status": "captured",
        })

    if "missing_heartbeat" in quality_events:
        events.append({
            "event_type": "missing_heartbeat",
            "device_id": device_id,
            "building_id": building_id,
            "timestamp": timestamp,
            "status": "captured",
        })

    # 2. Unit normalization & ambiguous rejection
    if device_type == "switch":
        for field in ("port_in_mbps", "port_out_mbps"):
            if field in data:
                value, unit_status = normalize_throughput_mbps(data[field])
                if unit_status == "known":
                    data[field] = value
                elif unit_status == "normalized":
                    data[field] = value
                    events.append({
                        "event_type": "inconsistent_unit",
                        "device_id": device_id,
                        "building_id": building_id,
                        "timestamp": timestamp,
                        "status": "captured",
                        "detail": f"normalized throughput unit in {field}",
                    })
                else:
                    data[field] = None
                    events.append({
                        "event_type": "ambiguous_unit",
                        "device_id": device_id,
                        "building_id": building_id,
                        "timestamp": timestamp,
                        "status": "captured",
                        "detail": f"rejected ambiguous unit in {field}",
                    })
    elif device_type == "access_point":
        if "clients" in data and data["clients"] is not None:
            try:
                data["clients"] = int(float(data["clients"]))
            except (TypeError, ValueError):
                data["clients"] = None
        if "rssi_avg_dbm" in data and data["rssi_avg_dbm"] is not None:
            val, st = _normalize_numeric_with_unit(data["rssi_avg_dbm"], ("dbm",))
            data["rssi_avg_dbm"] = val
            if st == "normalized":
                events.append({
                    "event_type": "inconsistent_unit",
                    "device_id": device_id,
                    "building_id": building_id,
                    "timestamp": timestamp,
                    "status": "captured",
                    "detail": "normalized rssi_avg_dbm unit",
                })
        if "channel_util_pct" in data and data["channel_util_pct"] is not None:
            val, st = _normalize_numeric_with_unit(data["channel_util_pct"], ("percent", "%"))
            data["channel_util_pct"] = val if (val is not None and 0 <= val <= 100) else None
            if st == "normalized":
                events.append({
                    "event_type": "inconsistent_unit",
                    "device_id": device_id,
                    "building_id": building_id,
                    "timestamp": timestamp,
                    "status": "captured",
                    "detail": "normalized channel_util_pct unit",
                })
    elif device_type == "latency_probe":
        if "latency_ms" in data and data["latency_ms"] is not None:
            val, st = _normalize_numeric_with_unit(data["latency_ms"], ("ms",))
            data["latency_ms"] = val if (val is not None and val >= 0) else None
            if st == "normalized":
                events.append({
                    "event_type": "inconsistent_unit",
                    "device_id": device_id,
                    "building_id": building_id,
                    "timestamp": timestamp,
                    "status": "captured",
                    "detail": "normalized latency_ms unit",
                })
        if "packet_loss_pct" in data and data["packet_loss_pct"] is not None:
            val, st = _normalize_numeric_with_unit(data["packet_loss_pct"], ("percent", "%"))
            data["packet_loss_pct"] = val if (val is not None and 0 <= val <= 100) else None
            if st == "normalized":
                events.append({
                    "event_type": "inconsistent_unit",
                    "device_id": device_id,
                    "building_id": building_id,
                    "timestamp": timestamp,
                    "status": "captured",
                    "detail": "normalized packet_loss_pct unit",
                })

    if "inconsistent_unit" in quality_events and not any(
        event["event_type"] in {"inconsistent_unit", "ambiguous_unit"} for event in events
    ):
        events.append({
            "event_type": "inconsistent_unit",
            "device_id": device_id,
            "building_id": building_id,
            "timestamp": timestamp,
            "status": "captured",
            "detail": "inconsistent throughput unit",
        })

    normalized["quality_status"] = "needs_review" if events else "valid"
    normalized["quality_events"] = sorted({event["event_type"] for event in events})
    normalized["data"] = data
    return normalized, events


def calculate_moving_average_band(
    values: Iterable[float],
    *,
    sigma: float = 3.0,
) -> tuple[float, float, float]:
    """Calculate mean +/- sigma * standard deviation over a one-hour sample."""
    samples = [float(value) for value in values]
    if not samples:
        return 0.0, 0.0, 0.0
    mean = statistics.fmean(samples)
    deviation = statistics.stdev(samples) if len(samples) > 1 else 0.0
    lower = mean - sigma * deviation
    upper = mean + sigma * deviation
    return mean, lower, upper


def find_traffic_anomalies(
    traffic_samples: dict[tuple[str, str], Iterable[float]],
    current_values: dict[tuple[str, str], float],
    *,
    min_samples: int = 5,
    sigma: float = 3.0,
) -> list[dict[str, Any]]:
    anomalies: list[dict[str, Any]] = []
    for key, current in current_values.items():
        history = [float(v) for v in traffic_samples.get(key, [])]
        if len(history) < min_samples:
            continue
        mean, lower, upper = calculate_moving_average_band(history, sigma=sigma)
        if current < lower or current > upper:
            anomalies.append({
                "building_id": key[0],
                "device_id": key[1],
                "actual_value": current,
                "mean_value": mean,
                "lower_bound": lower,
                "upper_bound": upper,
                "direction": "above_upper" if current > upper else "below_lower",
            })
    return anomalies


def offline_devices(
    heartbeats: dict[str, datetime],
    now: datetime,
    threshold_seconds: float = 120.0,
) -> list[str]:
    return [
        device_id
        for device_id, last_seen in heartbeats.items()
        if (now - last_seen).total_seconds() > threshold_seconds
    ]


def percentile(values: Iterable[float], percentile_value: float) -> float:
    samples = sorted(float(value) for value in values)
    if not samples:
        return 0.0
    if len(samples) == 1:
        return samples[0]
    rank = max(0, min(len(samples) - 1, math.ceil(percentile_value * len(samples)) - 1))
    return samples[rank]


def evaluate_sla_alerts(
    building_id: str,
    latency_p95_ms: float,
    packet_loss_pct: float,
    *,
    latency_threshold: float = 100.0,
    loss_threshold: float = 2.0,
) -> list[dict[str, Any]]:
    alerts: list[dict[str, Any]] = []
    b_name = _BUILDING_NAMES.get(building_id, building_id)
    if latency_p95_ms > latency_threshold:
        alerts.append({
            "alert_type": "latency_p95",
            "alert_code": "LATENCY_P95",
            "building_id": building_id,
            "severity": "high",
            "metric_value": round(latency_p95_ms, 2),
            "threshold_value": latency_threshold,
            "condition": f"latency_p95_ms > {latency_threshold:g}",
            "latency_p95_ms": latency_p95_ms,
            "message": f"SLA breach {b_name}: Latensi P95 5m {latency_p95_ms:.1f} ms > {latency_threshold:g} ms",
        })
    if packet_loss_pct > loss_threshold:
        alerts.append({
            "alert_type": "packet_loss",
            "alert_code": "PACKET_LOSS",
            "building_id": building_id,
            "severity": "high",
            "metric_value": round(packet_loss_pct, 3),
            "threshold_value": loss_threshold,
            "condition": f"packet_loss_pct > {loss_threshold:g}",
            "packet_loss_pct": packet_loss_pct,
            "message": f"SLA breach {b_name}: Packet loss 5m {packet_loss_pct:.2f}% > {loss_threshold:g}%",
        })
    return alerts


if StructType is not None:
    # Keep all metric fields StringType so dirty unit strings never corrupt from_json()
    PAYLOAD_SCHEMA = StructType(
        [
            StructField("device_id", StringType(), True),
            StructField("device_type", StringType(), True),
            StructField("building_id", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField(
                "data",
                StructType(
                    [
                        StructField("port_in_mbps", StringType(), True),
                        StructField("port_out_mbps", StringType(), True),
                        StructField("errors", StringType(), True),
                        StructField("uptime_s", StringType(), True),
                        StructField("clients", StringType(), True),
                        StructField("rssi_avg_dbm", StringType(), True),
                        StructField("channel_util_pct", StringType(), True),
                        StructField("latency_ms", StringType(), True),
                        StructField("packet_loss_pct", StringType(), True),
                        StructField("target", StringType(), True),
                    ]
                ),
                True,
            ),
            StructField("quality_events", ArrayType(StringType()), True),
            StructField("run_metadata", MapType(StringType(), StringType()), True),
            StructField("message_type", StringType(), True),
        ]
    )
else:
    PAYLOAD_SCHEMA = None


def _mongo_connection():
    uri = os.getenv(
        "MONGODB_URI",
        os.getenv("MONGO_URI", "mongodb://pid:pidpassword@mongodb:27017/network_telemetry?authSource=admin"),
    )
    db_name = os.getenv("MONGO_DATABASE", os.getenv("MONGO_DB", "network_telemetry"))
    return MongoClient(uri), db_name


def _pg_connection():
    dsn = os.getenv("POSTGRES_DSN")
    if psycopg2 is None or not dsn:
        return None
    try:
        return psycopg2.connect(dsn)
    except Exception:
        return None


def _upsert_rt_alerts(pg_conn, alerts: list[dict[str, Any]]) -> None:
    if pg_conn is None or not alerts:
        return
    with pg_conn.cursor() as cur:
        for alert in alerts:
            ts = alert["timestamp"]
            if isinstance(ts, str):
                ts = datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)
            elif ts.tzinfo is not None:
                ts = ts.astimezone(timezone.utc).replace(tzinfo=None)
            bid = alert["building_id"]
            bname = _BUILDING_NAMES.get(bid, bid)
            cur.execute(
                """
                INSERT INTO rt_alerts
                  (event_timestamp, building_id, building_name, device_id, alert_code,
                   severity, metric_value, threshold_value, window_label, message, dedup_key)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (dedup_key) DO UPDATE SET
                  event_timestamp = EXCLUDED.event_timestamp,
                  metric_value = EXCLUDED.metric_value,
                  message = EXCLUDED.message
                """,
                (
                    ts,
                    bid,
                    bname,
                    alert.get("device_id"),
                    alert["alert_code"],
                    alert.get("severity", "warning"),
                    alert.get("metric_value"),
                    alert.get("threshold_value"),
                    alert.get("window", "realtime"),
                    alert["message"],
                    alert.get("dedup_key"),
                ),
            )


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Process raw telemetry & audit events: raw MongoDB storage, quality, heartbeat, & traffic anomalies."""
    del batch_id
    rows = batch_df.collect()
    if not rows:
        return

    now = datetime.now(timezone.utc)
    received_at = now.isoformat(timespec="seconds").replace("+00:00", "Z")
    heartbeat_limit = float(_THRESHOLDS.get("heartbeat_seconds", 120.0))
    ma_window_s = float(_THRESHOLDS.get("moving_average_window_seconds", 3600.0))
    ma_sigma = float(_THRESHOLDS.get("moving_average_sigma", 3.0))

    raw_docs = []
    quality_events: list[dict[str, Any]] = []
    injected_counts = {q: 0 for q in QUALITY_TYPES}
    captured_counts = {q: 0 for q in QUALITY_TYPES}
    traffic_points: dict[tuple[str, str], float] = {}
    traffic_events: dict[tuple[str, str], tuple[datetime, float]] = {}

    for row in rows:
        topic = getattr(row, "topic", None) or os.getenv("KAFKA_TOPIC", "campus.telemetry")
        raw_text = row.raw_payload
        if not raw_text:
            continue
        try:
            payload = json.loads(raw_text)
        except json.JSONDecodeError:
            continue

        # Handle ground-truth injection audit events separately (never used for detection!)
        if topic == os.getenv("KAFKA_AUDIT_TOPIC", "campus.audit"):
            event_type = payload.get("event_type")
            if event_type in injected_counts:
                injected_counts[event_type] += 1
            continue

        if not payload.get("device_id") or not payload.get("building_id") or not payload.get("device_type"):
            continue

        normalized, row_events = normalize_payload(payload, prev_counters=_PREV_SWITCH_COUNTERS)
        quality_events.extend(row_events)
        for event in row_events:
            et = event["event_type"]
            if et in captured_counts:
                captured_counts[et] += 1

        data = normalized.get("data") or {}
        event_timestamp = normalized.get("timestamp")
        try:
            event_time = datetime.fromisoformat(str(event_timestamp).replace("Z", "+00:00"))
            if event_time.tzinfo is None:
                event_time = event_time.replace(tzinfo=timezone.utc)
        except (AttributeError, TypeError, ValueError):
            event_time = now

        device_id = normalized["device_id"]
        device_type = normalized["device_type"]
        building_id = normalized["building_id"]
        _DEVICE_META[device_id] = {"device_type": device_type, "building_id": building_id}

        missing_hb = (
            normalized.get("message_type") == "missing_heartbeat"
            or "missing_heartbeat" in normalized.get("quality_events", [])
        )
        if not missing_hb:
            _HEARTBEATS[device_id] = max(_HEARTBEATS.get(device_id, event_time), event_time)
            _OFFLINE_ACTIVE.discard(device_id)

        if device_type == "switch":
            port_in = data.get("port_in_mbps")
            if isinstance(port_in, (int, float)):
                key = (building_id, device_id)
                traffic_points[key] = float(port_in)
                traffic_events[key] = (event_time, float(port_in))

        raw_docs.append({
            "device_id": device_id,
            "device_type": device_type,
            "building_id": building_id,
            "timestamp": event_time,
            "data": payload.get("data") or {},
            "payload": payload,
            "normalized_data": data,
            "received_at": now,
            "quality_status": normalized["quality_status"],
            "quality_events": normalized["quality_events"],
            "run_metadata": payload.get("run_metadata"),
            "source": "streaming",
        })

    # Moving-average band traffic anomaly detection (1-hour rolling window, warm-up >= 15 samples)
    traffic_samples = {
        key: [val for _ts, val in history]
        for key, history in _TRAFFIC_HISTORY.items()
    }
    anomalies = find_traffic_anomalies(
        traffic_samples,
        traffic_points,
        min_samples=15,
        sigma=ma_sigma,
    )
    for key, (event_time, val) in traffic_events.items():
        cutoff = event_time.timestamp() - ma_window_s
        history = _TRAFFIC_HISTORY[key]
        while history and history[0][0].timestamp() < cutoff:
            history.popleft()
        history.append((event_time, val))

    # Heartbeat offline monitoring (> heartbeat_limit seconds)
    currently_offline = set(offline_devices(_HEARTBEATS, now, threshold_seconds=heartbeat_limit))
    newly_offline = sorted(currently_offline - _OFFLINE_ACTIVE)
    _OFFLINE_ACTIVE.update(newly_offline)
    captured_counts["missing_heartbeat"] += len(newly_offline)

    new_alerts: list[dict[str, Any]] = []
    for anomaly in anomalies:
        bid = anomaly["building_id"]
        did = anomaly["device_id"]
        bname = _BUILDING_NAMES.get(bid, bid)
        minute_bucket = now.strftime("%Y%m%d%H%M")
        new_alerts.append({
            "timestamp": now,
            "building_id": bid,
            "device_id": did,
            "device_type": "switch",
            "alert_code": "TRAFFIC_ANOMALY",
            "severity": "high",
            "metric_value": round(anomaly["actual_value"], 2),
            "threshold_value": round(anomaly["upper_bound"], 2),
            "window": "1-hour-band",
            "message": (
                f"Anomali trafik {did} ({bname}): {anomaly['actual_value']:.1f} Mbps "
                f"di luar band [{anomaly['lower_bound']:.1f}, {anomaly['upper_bound']:.1f}] Mbps"
            ),
            "dedup_key": f"TRAFFIC_ANOMALY:{did}:{minute_bucket}",
            "source": "streaming",
        })

    for device_id in newly_offline:
        meta = _DEVICE_META.get(device_id, {"building_id": "B-01", "device_type": "unknown"})
        bid = meta["building_id"]
        bname = _BUILDING_NAMES.get(bid, bid)
        silent_s = round((now - _HEARTBEATS[device_id]).total_seconds(), 1)
        outage_key = _HEARTBEATS[device_id].strftime("%Y%m%d%H%M%S")
        new_alerts.append({
            "timestamp": now,
            "building_id": bid,
            "device_id": device_id,
            "device_type": meta["device_type"],
            "alert_code": "HEARTBEAT_OFFLINE",
            "severity": "warning",
            "metric_value": silent_s,
            "threshold_value": heartbeat_limit,
            "window": "heartbeat",
            "message": f"Perangkat {device_id} ({bname}) offline: tanpa heartbeat selama {silent_s:.0f} detik",
            "dedup_key": f"HEARTBEAT_OFFLINE:{device_id}:{outage_key}",
            "source": "streaming",
        })
        quality_events.append({
            "event_type": "missing_heartbeat",
            "device_id": device_id,
            "building_id": bid,
            "timestamp": received_at,
            "status": "captured",
            "detail": f"no heartbeat for {silent_s:.0f}s",
        })

    client, db_name = _mongo_connection()
    with client:
        db = client[db_name]
        if raw_docs:
            db.raw_network_metrics.insert_many(raw_docs)
        if quality_events:
            for ev in quality_events:
                ev["captured_at"] = received_at
            db.quality_events.insert_many(quality_events)
        if any(injected_counts.values()) or any(captured_counts.values()):
            db.quality_reports.insert_one({
                "timestamp": now,
                "source": "streaming",
                "injected": injected_counts,
                "captured": captured_counts,
            })
        if anomalies:
            db.traffic_anomalies.insert_many([
                {**a, "timestamp": now, "event_type": "traffic_anomaly"}
                for a in anomalies
            ])
        if new_alerts:
            if UpdateOne is not None:
                alert_ops = [
                    UpdateOne(
                        {"dedup_key": alert["dedup_key"]},
                        {"$set": alert},
                        upsert=True,
                    )
                    for alert in new_alerts
                    if alert.get("dedup_key")
                ]
                if alert_ops:
                    db.streaming_alerts.bulk_write(alert_ops, ordered=False)
            else:
                db.streaming_alerts.insert_many(new_alerts)
        if _HEARTBEATS and UpdateOne is not None:
            ops = []
            for did, last_seen in _HEARTBEATS.items():
                meta = _DEVICE_META.get(did, {"building_id": "B-01", "device_type": "unknown"})
                silent = round((now - last_seen).total_seconds(), 1)
                status = "offline" if silent > heartbeat_limit else "online"
                ops.append(
                    UpdateOne(
                        {"device_id": did},
                        {
                            "$set": {
                                "device_id": did,
                                "device_type": meta["device_type"],
                                "building_id": meta["building_id"],
                                "status": status,
                                "last_seen": last_seen,
                                "seconds_since_seen": silent,
                                "updated_at": now,
                            }
                        },
                        upsert=True,
                    )
                )
            if ops:
                db.device_status.bulk_write(ops, ordered=False)

    pg_conn = _pg_connection()
    if pg_conn is not None:
        try:
            with pg_conn:
                _upsert_rt_alerts(pg_conn, new_alerts)
                with pg_conn.cursor() as cur:
                    for a in anomalies:
                        bid = a["building_id"]
                        cur.execute(
                            """
                            INSERT INTO rt_traffic_anomalies
                              (event_timestamp, building_id, building_name, device_id,
                               actual_mbps, mean_mbps, lower_bound_mbps, upper_bound_mbps, direction)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                            """,
                            (
                                now.replace(tzinfo=None),
                                bid,
                                _BUILDING_NAMES.get(bid, bid),
                                a["device_id"],
                                a["actual_value"],
                                a["mean_value"],
                                a["lower_bound"],
                                a["upper_bound"],
                                a["direction"],
                            ),
                        )
                    for did, last_seen in _HEARTBEATS.items():
                        meta = _DEVICE_META.get(did, {"building_id": "B-01", "device_type": "unknown"})
                        bid = meta["building_id"]
                        silent = round((now - last_seen).total_seconds(), 1)
                        status = "offline" if silent > heartbeat_limit else "online"
                        cur.execute(
                            """
                            INSERT INTO rt_device_status
                              (device_id, device_type, building_id, building_name, status, last_seen, seconds_since_seen, updated_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                            ON CONFLICT (device_id) DO UPDATE SET
                              status = EXCLUDED.status,
                              last_seen = EXCLUDED.last_seen,
                              seconds_since_seen = EXCLUDED.seconds_since_seen,
                              updated_at = CURRENT_TIMESTAMP
                            """,
                            (
                                did,
                                meta["device_type"],
                                bid,
                                _BUILDING_NAMES.get(bid, bid),
                                status,
                                last_seen.replace(tzinfo=None),
                                silent,
                            ),
                        )
        finally:
            pg_conn.close()


def write_window_1m_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Persist true Spark 1-minute windowed aggregates per building (including TOTAL WiFi clients)."""
    del batch_id
    rows = batch_df.collect()
    if not rows:
        return

    grouped: dict[tuple[datetime, datetime, str], dict[str, Any]] = {}
    for row in rows:
        w_start = row["window"]["start"]
        w_end = row["window"]["end"]
        bid = row["building_id"]
        dtype = row["device_type"]
        bucket = grouped.setdefault(
            (w_start, w_end, bid),
            {
                "port_in": [],
                "port_in_max": [],
                "port_out": [],
                "clients_sum": 0.0,
                "latency": [],
                "latency_max": [],
                "loss": [],
                "msg_count": 0,
            },
        )
        bucket["msg_count"] += int(row["msg_count"] or 0)
        if dtype == "switch":
            if row["avg_port_in"] is not None:
                bucket["port_in"].append(float(row["avg_port_in"]))
            if row["max_port_in"] is not None:
                bucket["port_in_max"].append(float(row["max_port_in"]))
            if row["avg_port_out"] is not None:
                bucket["port_out"].append(float(row["avg_port_out"]))
        elif dtype == "access_point":
            if row["avg_clients"] is not None:
                _WINDOW_1M_AP_CLIENTS[(w_start, bid)][row["device_id"]] = float(row["avg_clients"])
                bucket["clients_sum"] = sum(_WINDOW_1M_AP_CLIENTS[(w_start, bid)].values())
        elif dtype == "latency_probe":
            if row["avg_latency"] is not None:
                bucket["latency"].append(float(row["avg_latency"]))
            if row["max_latency"] is not None:
                bucket["latency_max"].append(float(row["max_latency"]))
            if row["avg_loss"] is not None:
                bucket["loss"].append(float(row["avg_loss"]))

    mongo_ops = []
    pg_rows = []
    for (w_start, w_end, bid), vals in grouped.items():
        if (w_start, bid) in _WINDOW_1M_AP_CLIENTS:
            vals["clients_sum"] = sum(_WINDOW_1M_AP_CLIENTS[(w_start, bid)].values())
        avg_in = statistics.fmean(vals["port_in"]) if vals["port_in"] else None
        max_in = max(vals["port_in_max"]) if vals["port_in_max"] else None
        avg_out = statistics.fmean(vals["port_out"]) if vals["port_out"] else None
        total_traffic = (
            (avg_in or 0.0) + (avg_out or 0.0)
            if (avg_in is not None or avg_out is not None)
            else None
        )
        avg_lat = statistics.fmean(vals["latency"]) if vals["latency"] else None
        max_lat = max(vals["latency_max"]) if vals["latency_max"] else None
        avg_loss = statistics.fmean(vals["loss"]) if vals["loss"] else None
        bname = _BUILDING_NAMES.get(bid, bid)

        doc = {
            "window_start": w_start,
            "window_end": w_end,
            "building_id": bid,
            "building_name": bname,
            "window": "1-minute",
            "avg_port_in_mbps": avg_in,
            "max_port_in_mbps": max_in,
            "avg_port_out_mbps": avg_out,
            "total_traffic_mbps": total_traffic,
            "total_wifi_clients": round(vals["clients_sum"], 2),
            "avg_latency_ms": avg_lat,
            "max_latency_ms": max_lat,
            "avg_packet_loss_pct": avg_loss,
            "message_count": vals["msg_count"],
        }
        if UpdateOne is not None:
            mongo_ops.append(
                UpdateOne(
                    {"window_start": w_start, "building_id": bid},
                    {"$set": doc},
                    upsert=True,
                )
            )
        pg_rows.append((
            w_start,
            w_end,
            bid,
            bname,
            avg_in,
            max_in,
            avg_out,
            total_traffic,
            round(vals["clients_sum"], 2),
            avg_lat,
            max_lat,
            avg_loss,
            vals["msg_count"],
        ))

    # Prune stale 1-minute AP client cache entries older than 10 minutes
    if _WINDOW_1M_AP_CLIENTS:
        latest_w = max(k[0] for k in _WINDOW_1M_AP_CLIENTS)
        stale_keys = [k for k in _WINDOW_1M_AP_CLIENTS if (latest_w - k[0]).total_seconds() > 600]
        for k in stale_keys:
            _WINDOW_1M_AP_CLIENTS.pop(k, None)

    if mongo_ops:
        client, db_name = _mongo_connection()
        with client:
            client[db_name].realtime_metrics.bulk_write(mongo_ops, ordered=False)

    pg_conn = _pg_connection()
    if pg_conn is not None and pg_rows:
        try:
            with pg_conn:
                with pg_conn.cursor() as cur:
                    for item in pg_rows:
                        cur.execute(
                            """
                            INSERT INTO rt_metrics_1m
                              (window_start, window_end, building_id, building_name,
                               avg_port_in_mbps, max_port_in_mbps, avg_port_out_mbps,
                               total_traffic_mbps, total_wifi_clients, avg_latency_ms,
                               max_latency_ms, avg_packet_loss_pct, message_count, updated_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                            ON CONFLICT (window_start, building_id) DO UPDATE SET
                              avg_port_in_mbps = COALESCE(EXCLUDED.avg_port_in_mbps, rt_metrics_1m.avg_port_in_mbps),
                              max_port_in_mbps = COALESCE(EXCLUDED.max_port_in_mbps, rt_metrics_1m.max_port_in_mbps),
                              avg_port_out_mbps = COALESCE(EXCLUDED.avg_port_out_mbps, rt_metrics_1m.avg_port_out_mbps),
                              total_traffic_mbps = COALESCE(EXCLUDED.total_traffic_mbps, rt_metrics_1m.total_traffic_mbps),
                              total_wifi_clients = GREATEST(EXCLUDED.total_wifi_clients, rt_metrics_1m.total_wifi_clients),
                              avg_latency_ms = COALESCE(EXCLUDED.avg_latency_ms, rt_metrics_1m.avg_latency_ms),
                              max_latency_ms = COALESCE(EXCLUDED.max_latency_ms, rt_metrics_1m.max_latency_ms),
                              avg_packet_loss_pct = COALESCE(EXCLUDED.avg_packet_loss_pct, rt_metrics_1m.avg_packet_loss_pct),
                              message_count = EXCLUDED.message_count,
                              updated_at = CURRENT_TIMESTAMP
                            """,
                            item,
                        )
        finally:
            pg_conn.close()


def write_window_5m_sla_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Persist true Spark 5-minute SLA window (P95 latency & packet loss) and emit SLA alerts."""
    del batch_id
    rows = batch_df.collect()
    if not rows:
        return

    lat_limit = float(_THRESHOLDS.get("latency_p95_ms", 100.0))
    loss_limit = float(_THRESHOLDS.get("packet_loss_pct", 2.0))
    mongo_sla_ops = []
    mongo_alert_ops = []
    pg_sla_rows = []
    alerts_for_pg = []

    for row in rows:
        w_start = row["window"]["start"]
        w_end = row["window"]["end"]
        bid = row["building_id"]
        bname = _BUILDING_NAMES.get(bid, bid)
        p95 = float(row["latency_p95_ms"]) if row["latency_p95_ms"] is not None else 0.0
        loss = float(row["packet_loss_pct"]) if row["packet_loss_pct"] is not None else 0.0
        samples = int(row["sample_count"] or 0)
        compliant = p95 <= lat_limit and loss <= loss_limit

        if UpdateOne is not None:
            mongo_sla_ops.append(
                UpdateOne(
                    {"window_start": w_start, "building_id": bid},
                    {
                        "$set": {
                            "window_start": w_start,
                            "window_end": w_end,
                            "building_id": bid,
                            "building_name": bname,
                            "window": "5-minute",
                            "latency_p95_ms": round(p95, 2),
                            "packet_loss_pct": round(loss, 3),
                            "sample_count": samples,
                            "compliant": compliant,
                        }
                    },
                    upsert=True,
                )
            )
        pg_sla_rows.append((w_start, w_end, bid, bname, round(p95, 2), round(loss, 3), samples, compliant))

        for alert in evaluate_sla_alerts(
            bid,
            p95,
            loss,
            latency_threshold=lat_limit,
            loss_threshold=loss_limit,
        ):
            dedup_key = f"{alert['alert_code']}:{bid}:{w_start.strftime('%Y%m%d%H%M')}"
            alert_doc = {
                "timestamp": w_end,
                "building_id": bid,
                "device_id": None,
                "device_type": "latency_probe",
                "alert_code": alert["alert_code"],
                "severity": alert["severity"],
                "metric_value": alert["metric_value"],
                "threshold_value": alert["threshold_value"],
                "window": "5-minute",
                "message": alert["message"],
                "dedup_key": dedup_key,
                "source": "streaming",
            }
            alerts_for_pg.append(alert_doc)
            if UpdateOne is not None:
                mongo_alert_ops.append(
                    UpdateOne({"dedup_key": dedup_key}, {"$set": alert_doc}, upsert=True)
                )

    client, db_name = _mongo_connection()
    with client:
        if mongo_sla_ops:
            client[db_name].sla_windows.bulk_write(mongo_sla_ops, ordered=False)
        if mongo_alert_ops:
            client[db_name].streaming_alerts.bulk_write(mongo_alert_ops, ordered=False)

    pg_conn = _pg_connection()
    if pg_conn is not None:
        try:
            with pg_conn:
                with pg_conn.cursor() as cur:
                    for item in pg_sla_rows:
                        cur.execute(
                            """
                            INSERT INTO rt_sla_5m
                              (window_start, window_end, building_id, building_name,
                               latency_p95_ms, packet_loss_pct, sample_count, compliant, updated_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                            ON CONFLICT (window_start, building_id) DO UPDATE SET
                              latency_p95_ms = EXCLUDED.latency_p95_ms,
                              packet_loss_pct = EXCLUDED.packet_loss_pct,
                              sample_count = EXCLUDED.sample_count,
                              compliant = EXCLUDED.compliant,
                              updated_at = CURRENT_TIMESTAMP
                            """,
                            item,
                        )
                _upsert_rt_alerts(pg_conn, alerts_for_pg)
        finally:
            pg_conn.close()


def _spark_parse_throughput_mbps(col_expr):
    """Pure Spark SQL expression normalizing numeric/kbps/bps/Mbps/gbps throughput to Mbps."""
    lower = F.lower(F.trim(col_expr))
    num = F.regexp_extract(lower, r"^([+-]?(?:\d+(?:\.\d*)?|\.\d+))", 1).cast("double")
    unit = F.regexp_extract(
        lower,
        r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)\s*(mbps|mb/s|mbit/s|kbps|kb/s|kbit/s|bps|b/s|bit/s|gbps|gb/s|gbit/s)?$",
        1,
    )
    valid_fmt = lower.rlike(
        r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)\s*(mbps|mb/s|mbit/s|kbps|kb/s|kbit/s|bps|b/s|bit/s|gbps|gb/s|gbit/s)?$"
    )
    return F.when(
        valid_fmt & (num >= 0),
        F.when(unit.startswith("k"), num / F.lit(1000.0))
        .when(unit.startswith("b"), num / F.lit(1_000_000.0))
        .when(unit.startswith("g"), num * F.lit(1000.0))
        .otherwise(num),
    )


def _spark_parse_number(col_expr):
    lower = F.lower(F.trim(col_expr))
    return F.regexp_extract(lower, r"^([+-]?(?:\d+(?:\.\d*)?|\.\d+))", 1).cast("double")


def main() -> None:
    if SparkSession is None:
        raise SystemExit("PySpark is required to start campus streaming")

    load_mysql_config()
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "campus.telemetry")
    kafka_audit_topic = os.getenv("KAFKA_AUDIT_TOPIC", "campus.audit")

    spark = (
        SparkSession.builder.appName("pid-c-03-campus-streaming")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Stream 1: Raw telemetry + audit events -> MongoDB raw + quality + heartbeat + moving-average anomalies
    combined_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", f"{kafka_topic},{kafka_audit_topic}")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("topic"),
            F.col("value").cast("string").alias("raw_payload"),
        )
    )

    raw_query = (
        combined_stream.writeStream.foreachBatch(write_batch)
        .outputMode("append")
        .trigger(processingTime="5 seconds")
        .start()
    )

    # Stream 2 & 3: True Spark Structured Streaming windowed aggregates (1-minute & 5-minute SLA)
    telemetry_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), PAYLOAD_SCHEMA).alias("p"))
        .select("p.*")
        .filter(
            F.col("device_id").isNotNull()
            & F.col("device_type").isNotNull()
            & F.col("building_id").isNotNull()
        )
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .filter(F.col("event_time").isNotNull())
        .withColumn("port_in_num", _spark_parse_throughput_mbps(F.col("data.port_in_mbps")))
        .withColumn("port_out_num", _spark_parse_throughput_mbps(F.col("data.port_out_mbps")))
        .withColumn("clients_num", _spark_parse_number(F.col("data.clients")))
        .withColumn("latency_ms_num", _spark_parse_number(F.col("data.latency_ms")))
        .withColumn("packet_loss_num", _spark_parse_number(F.col("data.packet_loss_pct")))
    )

    agg_1m = (
        telemetry_stream.withWatermark("event_time", "2 minutes")
        .groupBy(
            F.window("event_time", "1 minute"),
            "building_id",
            "device_id",
            "device_type",
        )
        .agg(
            F.avg("port_in_num").alias("avg_port_in"),
            F.max("port_in_num").alias("max_port_in"),
            F.avg("port_out_num").alias("avg_port_out"),
            F.avg("clients_num").alias("avg_clients"),
            F.avg("latency_ms_num").alias("avg_latency"),
            F.max("latency_ms_num").alias("max_latency"),
            F.avg("packet_loss_num").alias("avg_loss"),
            F.count("*").alias("msg_count"),
        )
    )

    window_1m_query = (
        agg_1m.writeStream.foreachBatch(write_window_1m_batch)
        .outputMode("update")
        .trigger(processingTime="10 seconds")
        .start()
    )

    agg_5m_sla = (
        telemetry_stream.filter(F.col("device_type") == "latency_probe")
        .withWatermark("event_time", "2 minutes")
        .groupBy(
            F.window("event_time", "5 minutes"),
            "building_id",
        )
        .agg(
            F.expr("percentile_approx(latency_ms_num, 0.95)").alias("latency_p95_ms"),
            F.avg("packet_loss_num").alias("packet_loss_pct"),
            F.count("*").alias("sample_count"),
        )
    )

    window_5m_query = (
        agg_5m_sla.writeStream.foreachBatch(write_window_5m_sla_batch)
        .outputMode("update")
        .trigger(processingTime="15 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
