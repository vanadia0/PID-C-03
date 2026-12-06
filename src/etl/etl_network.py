import json
import math
import os
import random
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    import pandas as pd
except ImportError:
    pd = None

try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError:
    psycopg2 = None
    execute_values = None

try:
    from pymongo import MongoClient
except ImportError:
    MongoClient = None

try:
    import pymysql
except ImportError:
    pymysql = None


POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://pid:pidpassword@localhost:5432/network_warehouse")
MONGODB_URI = os.getenv("MONGODB_URI", "mongodb://pid:pidpassword@localhost:27018/network_telemetry?authSource=admin")
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "network_telemetry")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "raw_network_metrics")
MONGO_ALERT_COLLECTION = os.getenv("MONGO_ALERT_COLLECTION", "streaming_alerts")
MONGO_QUALITY_REPORT_COLLECTION = os.getenv("MONGO_QUALITY_REPORT_COLLECTION", "quality_reports")

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "network_master")
MYSQL_USER = os.getenv("MYSQL_USER", "pid")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "pidpassword")

DEFAULT_THRESHOLDS = {
    "latency_p95_ms": 100.0,
    "packet_loss_pct": 2.0,
    "heartbeat_seconds": 120.0,
    "moving_average_window_seconds": 3600.0,
    "moving_average_sigma": 3.0,
}

THROUGHPUT_PATTERN = re.compile(
    r"^\s*([+-]?(?:\d+(?:\.\d*)?|\.\d+))\s*(mbps|mb/s|mbit/s|kbps|kb/s|kbit/s|bps|b/s|bit/s|gbps|gb/s|gbit/s)?\s*$"
)


def _fallback_inventory():
    candidates = [
        Path(os.getenv("INVENTORY_PATH", "")),
        Path(__file__).resolve().parents[2] / "config" / "campus.json",
        Path("/app/config/campus.json"),
    ]
    for path in candidates:
        if path and path.is_file():
            with path.open("r", encoding="utf-8") as handle:
                raw = json.load(handle)
            buildings = {
                b["building_id"]: {
                    "building_id": b["building_id"],
                    "building_name": b.get("name", b["building_id"]),
                    "sla_latency_ms": 100.0,
                    "sla_loss_pct": 2.0,
                }
                for b in raw.get("buildings", [])
            }
            devices = {
                d["device_id"]: {
                    "device_id": d["device_id"],
                    "device_type": d["device_type"],
                    "building_id": d["building_id"],
                    "status": "active",
                }
                for d in raw.get("devices", [])
            }
            return buildings, devices
    return (
        {
            "B-01": {"building_id": "B-01", "building_name": "Gedung A", "sla_latency_ms": 100.0, "sla_loss_pct": 2.0},
            "B-02": {"building_id": "B-02", "building_name": "Gedung B", "sla_latency_ms": 100.0, "sla_loss_pct": 2.0},
        },
        {},
    )


def load_master_data():
    """Load buildings, devices, and thresholds from MySQL master DB (with safe fallback)."""
    buildings, devices = _fallback_inventory()
    thresholds = dict(DEFAULT_THRESHOLDS)
    source = "fallback"

    if pymysql is None:
        return {"buildings": buildings, "devices": devices, "thresholds": thresholds, "source": source}

    try:
        conn = pymysql.connect(
            host=os.getenv("MYSQL_HOST", MYSQL_HOST),
            port=int(os.getenv("MYSQL_PORT", str(MYSQL_PORT))),
            user=os.getenv("MYSQL_USER", MYSQL_USER),
            password=os.getenv("MYSQL_PASSWORD", MYSQL_PASSWORD),
            database=os.getenv("MYSQL_DATABASE", MYSQL_DATABASE),
            connect_timeout=3,
            cursorclass=pymysql.cursors.DictCursor,
        )
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT building_id, building_name, sla_latency_ms, sla_loss_pct FROM dim_building")
                db_buildings = cur.fetchall()
                if db_buildings:
                    buildings = {
                        row["building_id"]: {
                            "building_id": row["building_id"],
                            "building_name": row["building_name"],
                            "sla_latency_ms": float(row["sla_latency_ms"]),
                            "sla_loss_pct": float(row["sla_loss_pct"]),
                        }
                        for row in db_buildings
                    }

                cur.execute("SELECT device_id, device_type, building_id, status FROM dim_device")
                db_devices = cur.fetchall()
                if db_devices:
                    devices = {
                        row["device_id"]: {
                            "device_id": row["device_id"],
                            "device_type": row["device_type"],
                            "building_id": row["building_id"],
                            "status": row["status"],
                        }
                        for row in db_devices
                    }

                cur.execute("SELECT threshold_name, threshold_value FROM dim_threshold")
                for row in cur.fetchall():
                    thresholds[row["threshold_name"]] = float(row["threshold_value"])
        source = "mysql"
    except Exception:
        pass

    return {"buildings": buildings, "devices": devices, "thresholds": thresholds, "source": source}


def _extract_envelope(row):
    """Support both top-level MongoDB docs and nested Spark raw docs ({payload: {...}})."""
    if isinstance(row.get("payload"), dict) and "data" not in row:
        envelope = dict(row["payload"])
        envelope.setdefault("device_id", row.get("device_id"))
        envelope.setdefault("device_type", row.get("device_type"))
        envelope.setdefault("building_id", row.get("building_id"))
        envelope.setdefault("quality_status", row.get("quality_status"))
        envelope.setdefault("injected_events", row.get("injected_events"))
        return envelope
    return row


def _parse_throughput_mbps(value):
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number = float(value)
        if not math.isfinite(number):
            return None, "ambiguous_unit"
        return number, None

    if isinstance(value, str):
        text = value.strip().lower()
        match = THROUGHPUT_PATTERN.match(text)
        if not match:
            return None, "ambiguous_unit"
        number = float(match.group(1))
        unit = match.group(2) or "mbps"
        if unit in {"mbps", "mb/s", "mbit/s"}:
            return number, None if match.group(2) is None else None
        if unit in {"kbps", "kb/s", "kbit/s"}:
            return number / 1000.0, "unit_normalized"
        if unit in {"bps", "b/s", "bit/s"}:
            return number / 1_000_000.0, "unit_normalized"
        if unit in {"gbps", "gb/s", "gbit/s"}:
            return number * 1000.0, "unit_normalized"
    return None, "ambiguous_unit"


def clean_payload(payload):
    payload = _extract_envelope(payload)
    issues = []
    data = payload.get("data") or {}
    timestamp = payload.get("timestamp")

    if not payload.get("device_id") or not payload.get("building_id"):
        issues.append("missing")
        return None, issues

    try:
        if not isinstance(timestamp, datetime):
            timestamp = datetime.fromisoformat(str(timestamp).replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        issues.append("format")
        return None, issues

    normalized = {}
    for key, value in data.items():
        if value is None or key == "target":
            continue
        if key in {"traffic_mbps", "port_in_mbps", "port_out_mbps"}:
            parsed, issue = _parse_throughput_mbps(value)
            if issue:
                issues.append(issue)
            if parsed is not None:
                normalized[key] = parsed
            continue

        if isinstance(value, str):
            text = value.strip().lower()
            try:
                if key == "latency_ms":
                    if text.endswith("ms"):
                        normalized[key] = float(text[:-2].strip())
                    else:
                        normalized[key] = float(text)
                elif key in {"packet_loss_pct", "channel_util_pct"}:
                    if text.endswith("percent"):
                        normalized[key] = float(text[:-7].strip())
                        issues.append("unit_normalized")
                    elif text.endswith("%"):
                        normalized[key] = float(text[:-1].strip())
                    else:
                        normalized[key] = float(text)
                elif key == "rssi_avg_dbm":
                    normalized[key] = float((text[:-3] if text.endswith("dbm") else text).strip())
                else:
                    normalized[key] = float(text)
            except ValueError:
                issues.append("format")
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            normalized[key] = float(value)

    if "traffic_mbps" not in normalized:
        port_values = [
            normalized[key]
            for key in ("port_in_mbps", "port_out_mbps")
            if key in normalized
        ]
        if port_values:
            normalized["traffic_mbps"] = sum(port_values)

    for key in ("traffic_mbps", "port_in_mbps", "port_out_mbps", "latency_ms"):
        if normalized.get(key) is not None and normalized[key] < 0:
            issues.append("out_of_range")
            normalized.pop(key, None)
    for key in ("packet_loss_pct", "channel_util_pct"):
        if normalized.get(key) is not None and not 0 <= normalized[key] <= 100:
            issues.append("out_of_range")
            normalized.pop(key, None)

    return {
        "timestamp": timestamp,
        "device_id": str(payload["device_id"]),
        "building_id": str(payload["building_id"]),
        "device_type": payload.get("device_type") or "unknown",
        "data": normalized,
        "source": payload.get("source", "backfill" if payload.get("seed") else "streaming"),
    }, issues


def detect_counter_resets(cleaned_rows):
    """Detect switch counter resets algorithmically by comparing cumulative errors/uptime_s."""
    switch_rows = [r for r in cleaned_rows if r.get("device_type") == "switch"]
    switch_rows.sort(key=lambda r: (r["device_id"], r["timestamp"]))

    last_counters = {}
    reset_events = []
    for row in switch_rows:
        device_id = row["device_id"]
        errors = row["data"].get("errors")
        uptime_s = row["data"].get("uptime_s")
        if errors is None and uptime_s is None:
            continue

        prev = last_counters.get(device_id)
        if prev is not None:
            prev_errors, prev_uptime = prev
            errors_dropped = errors is not None and prev_errors is not None and errors < prev_errors
            uptime_dropped = uptime_s is not None and prev_uptime is not None and uptime_s < prev_uptime
            if errors_dropped or uptime_dropped:
                reset_events.append({
                    "device_id": device_id,
                    "building_id": row["building_id"],
                    "timestamp": row["timestamp"],
                })
                row["data"]["counter_reset_detected"] = True
                # Exclude corrupted negative delta from cumulative aggregation
                row["data"]["errors_delta"] = 0.0
            else:
                if errors is not None and prev_errors is not None:
                    row["data"]["errors_delta"] = errors - prev_errors
        last_counters[device_id] = (
            errors if errors is not None else (prev[0] if prev else None),
            uptime_s if uptime_s is not None else (prev[1] if prev else None),
        )
    return reset_events


def detect_missing_heartbeats(cleaned_rows, heartbeat_seconds=120.0):
    """Detect sustained missing heartbeat gaps (> threshold) within each data source."""
    by_device_source = {}
    for row in cleaned_rows:
        source = row.get("source", "backfill")
        if source != "backfill":
            # Streaming missing-heartbeat outages are detected real-time by Spark (> 120s)
            # and recorded as HEARTBEAT_OFFLINE alerts so we do not double-count.
            continue
        by_device_source.setdefault((row["device_id"], source), []).append(row)

    missing_events = []
    for (device_id, _source), rows in by_device_source.items():
        rows.sort(key=lambda r: r["timestamp"])
        # Backfill cadence is 1 hour (3600s); missing slot creates a >= 7200s gap (> 5400s).
        threshold = max(5400.0, float(heartbeat_seconds))
        for idx in range(1, len(rows)):
            prev = rows[idx - 1]
            curr = rows[idx]
            gap_s = (curr["timestamp"] - prev["timestamp"]).total_seconds()
            if gap_s > threshold:
                missing_events.append({
                    "device_id": device_id,
                    "building_id": curr["building_id"],
                    "timestamp": prev["timestamp"] + timedelta(seconds=min(gap_s / 2, 3600)),
                    "gap_seconds": gap_s,
                })
    return missing_events


def seed_mongo(master_data=None):
    """Backfill 7 full days of realistic campus network data with all 3 dirty-data types."""
    if master_data is None:
        master_data = load_master_data()

    devices = list(master_data["devices"].values())
    if not devices:
        _, fallback_devices = _fallback_inventory()
        devices = list(fallback_devices.values())

    rng = random.Random(20261125)
    client = MongoClient(MONGODB_URI)
    collection = client[MONGO_DATABASE][MONGO_COLLECTION]
    collection.delete_many({"$or": [{"seed": True}, {"source": "backfill"}]})

    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    documents = []
    quality_inserted = {
        "counter_reset": 0,
        "unit_normalized": 0,
        "ambiguous_unit": 0,
        "missing_heartbeat": 0,
    }

    switch_state = {
        d["device_id"]: {"errors": 10 + idx * 3, "uptime_s": 86400 + idx * 1200}
        for idx, d in enumerate(devices)
        if d["device_type"] == "switch"
    }

    # Pre-schedule 7-day missing heartbeat outages (1 outage per day on 1 device -> 7 outages)
    # Use hour 14 (always between hour 13 and 15 so gap is strictly detectable).
    outage_schedule = {
        (day, devices[(day * 3) % len(devices)]["device_id"], 14)
        for day in range(7)
    }

    for day in range(7):
        day_start = now - timedelta(days=7 - day)
        for hour in range(24):
            ts = day_start + timedelta(hours=hour)
            hour_of_day = ts.hour
            is_class_hour = 7 <= hour_of_day < 18
            campus_load = 1.0 if is_class_hour else 0.30

            # Flash crowd scenarios: KRS peak on B-02 (day 2 & day 6 hour 10) and B-01 (day 4 hour 13)
            flash_b02 = (day in {2, 6} and hour_of_day == 10)
            flash_b01 = (day == 4 and hour_of_day == 13)

            for idx, device in enumerate(devices):
                device_id = device["device_id"]
                device_type = device["device_type"]
                building_id = device["building_id"]

                # Simulate missing heartbeat outage: omit telemetry completely (no synthetic zero traffic)
                if (day, device_id, hour) in outage_schedule:
                    quality_inserted["missing_heartbeat"] += 1
                    continue

                is_flash = (building_id == "B-02" and flash_b02) or (building_id == "B-01" and flash_b01)
                load = campus_load * (2.6 if is_flash else 1.0)
                injected_events = []

                if device_type == "switch":
                    port_in = round(rng.uniform(22.0, 52.0) * load, 2)
                    port_out = round(port_in * rng.uniform(0.40, 0.72), 2)
                    state = switch_state[device_id]
                    state["errors"] += rng.randint(0, 2)
                    state["uptime_s"] += 3600

                    data = {
                        "port_in_mbps": port_in,
                        "port_out_mbps": port_out,
                        "errors": state["errors"],
                        "uptime_s": state["uptime_s"],
                    }

                    # Controlled dirty-data injection
                    if idx == 0 and hour == 12:
                        data["port_in_mbps"] = f"{round(port_in * 1000):.0f} kbps"
                        injected_events.append("unit_normalized")
                        quality_inserted["unit_normalized"] += 1
                    elif idx == 1 and hour == 11:
                        data["port_out_mbps"] = f"{round(port_out * 1_000_000):.0f} bps"
                        injected_events.append("unit_normalized")
                        quality_inserted["unit_normalized"] += 1
                    elif idx == 2 and hour == 15:
                        data["port_in_mbps"] = "unknown"
                        injected_events.append("ambiguous_unit")
                        quality_inserted["ambiguous_unit"] += 1
                    elif idx == 3 and hour == 18 and day > 0:
                        state["errors"] = 0
                        state["uptime_s"] = 0
                        data["errors"] = 0
                        data["uptime_s"] = 0
                        injected_events.append("counter_reset")
                        quality_inserted["counter_reset"] += 1

                elif device_type == "access_point":
                    base_clients = rng.randint(15, 42) if is_class_hour else rng.randint(2, 10)
                    clients = int(round(base_clients * (2.2 if is_flash else 1.0)))
                    data = {
                        "clients": clients,
                        "rssi_avg_dbm": round(rng.uniform(-71.0, -49.0), 2),
                        "channel_util_pct": round(min(98.0, rng.uniform(18.0, 58.0) * (1.5 if is_flash else campus_load)), 2),
                    }
                else:
                    if is_flash:
                        latency = round(rng.uniform(112.0, 178.0), 2)
                        loss = round(rng.uniform(2.3, 4.6), 2)
                    elif building_id == "B-02" and day in {1, 3, 5} and hour_of_day == 11:
                        # Additional localized SLA degradation in Gedung B
                        latency = round(rng.uniform(104.0, 128.0), 2)
                        loss = round(rng.uniform(1.1, 2.4), 2)
                    else:
                        latency = round(rng.uniform(12.0, 42.0) * (1.1 if is_class_hour else 0.7), 2)
                        loss = round(rng.uniform(0.05, 0.95) * (1.1 if is_class_hour else 0.5), 2)
                    data = {
                        "latency_ms": latency,
                        "packet_loss_pct": loss,
                        "target": "gateway-campus",
                    }

                documents.append({
                    "device_id": device_id,
                    "device_type": device_type,
                    "building_id": building_id,
                    "timestamp": ts,
                    "data": data,
                    "quality_status": "needs_review" if injected_events else "valid",
                    "injected_events": injected_events,
                    "seed": True,
                    "source": "backfill",
                })

    if documents:
        collection.insert_many(documents)

    # Store backfill ground-truth injection summary in quality_reports
    report_col = client[MONGO_DATABASE][MONGO_QUALITY_REPORT_COLLECTION]
    report_col.delete_many({"source": "backfill"})
    report_col.insert_one({
        "timestamp": now,
        "source": "backfill",
        "injected": quality_inserted,
    })
    return len(documents), quality_inserted


def _detect_batch_traffic_anomalies(frame, sigma=3.0):
    """Detect switch traffic anomalies outside rolling moving-average band (mean +/- 3*std)."""
    switches = frame[frame["device_type"] == "switch"].dropna(subset=["traffic_mbps"]).copy()
    if switches.empty:
        return []
    switches = switches.sort_values(["device_id", "timestamp"])
    anomalies = []
    for (building_id, device_id), group in switches.groupby(["building_id", "device_id"]):
        if len(group) < 12:
            continue
        series = group["traffic_mbps"].reset_index(drop=True)
        rolling_mean = series.shift(1).rolling(window=24, min_periods=12).mean()
        rolling_std = series.shift(1).rolling(window=24, min_periods=12).std(ddof=0)
        for pos, row in enumerate(group.itertuples(index=False)):
            mean_val = rolling_mean.iloc[pos]
            std_val = rolling_std.iloc[pos]
            if pd.isna(mean_val) or pd.isna(std_val) or std_val == 0:
                continue
            upper = mean_val + sigma * std_val
            lower = mean_val - sigma * std_val
            actual = float(row.traffic_mbps)
            if actual > upper or actual < lower:
                anomalies.append({
                    "hour": row.timestamp.replace(minute=0, second=0, microsecond=0, tzinfo=None),
                    "building_id": building_id,
                    "device_id": device_id,
                    "device_type": "switch",
                    "alert_code": "TRAFFIC_ANOMALY",
                    "severity": "high",
                    "message": (
                        f"Trafik {device_id} ({actual:.1f} Mbps) di luar moving-average band "
                        f"[{lower:.1f}, {upper:.1f}] Mbps"
                    ),
                })
    return anomalies


def load_warehouse():
    master = load_master_data()
    thresholds = master["thresholds"]
    latency_threshold = float(thresholds.get("latency_p95_ms", 100.0))
    loss_threshold = float(thresholds.get("packet_loss_pct", 2.0))
    heartbeat_threshold = float(thresholds.get("heartbeat_seconds", 120.0))
    ma_sigma = float(thresholds.get("moving_average_sigma", 3.0))

    mongo = MongoClient(MONGODB_URI)
    db = mongo[MONGO_DATABASE]
    collection = db[MONGO_COLLECTION]
    alert_collection = db[MONGO_ALERT_COLLECTION]
    report_collection = db[MONGO_QUALITY_REPORT_COLLECTION]

    # Ensure 7-day historical backfill always exists alongside live streaming telemetry
    backfill_count = collection.count_documents({"$or": [{"source": "backfill"}, {"seed": True}]})
    if backfill_count == 0:
        seed_mongo(master)

    # Read BOTH 7-day backfill AND live streaming/API payloads (projected for speed)
    projection = {
        "device_id": 1,
        "device_type": 1,
        "building_id": 1,
        "timestamp": 1,
        "data": 1,
        "payload": 1,
        "quality_status": 1,
        "injected_events": 1,
        "seed": 1,
        "source": 1,
    }
    rows = list(collection.find({}, projection))
    if not rows:
        raise RuntimeError(f"No payloads found in MongoDB collection {MONGO_DATABASE}.{MONGO_COLLECTION}")

    # Tally ground-truth inserted counts from backfill metadata + streaming audit reports
    quality_inserted = {
        "counter_reset": 0,
        "unit_normalized": 0,
        "ambiguous_unit": 0,
        "missing_heartbeat": 0,
    }
    for report in report_collection.find({}):
        injected = report.get("injected") or {}
        for key in quality_inserted:
            quality_inserted[key] += int(injected.get(key, 0))
        # Map streaming 'inconsistent_unit' audit counter into unit_normalized if present
        if "inconsistent_unit" in injected:
            quality_inserted["unit_normalized"] += int(injected.get("inconsistent_unit", 0))

    cleaned = []
    caught = {key: 0 for key in quality_inserted}
    rejected_per_device_hour = {}

    for row in rows:
        payload, issues = clean_payload(row)
        if payload:
            cleaned.append(payload)
            if "ambiguous_unit" in issues or "out_of_range" in issues:
                hr = payload["timestamp"].replace(minute=0, second=0, microsecond=0, tzinfo=None)
                k = (hr, payload["building_id"], payload["device_id"])
                rejected_per_device_hour[k] = rejected_per_device_hour.get(k, 0) + 1
        for issue in issues:
            caught[issue] = caught.get(issue, 0) + 1

    if not cleaned:
        raise RuntimeError("No valid telemetry payloads were found; warehouse load was aborted")

    # Algorithmic detection for counter_reset and missing_heartbeat (no label cheating)
    reset_events = detect_counter_resets(cleaned)
    caught["counter_reset"] += len(reset_events)

    missing_hb_events = detect_missing_heartbeats(cleaned, heartbeat_seconds=heartbeat_threshold)
    caught["missing_heartbeat"] += len(missing_hb_events)

    # Also include live streaming heartbeat offline detections from streaming_alerts
    stream_alerts = []
    for document in alert_collection.find({}):
        timestamp = document.get("timestamp")
        try:
            if not isinstance(timestamp, datetime):
                timestamp = datetime.fromisoformat(str(timestamp).replace("Z", "+00:00"))
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=timezone.utc)
            timestamp = timestamp.astimezone(timezone.utc).replace(tzinfo=None)
        except (TypeError, ValueError) as error:
            raise RuntimeError(f"Invalid timestamp in streaming alert {document.get('_id')}") from error

        building_id = document.get("building_id")
        alert_code = document.get("alert_code") or document.get("alert_type")
        message = document.get("message") or document.get("condition")
        if not building_id or not alert_code or not message:
            raise RuntimeError(
                f"Streaming alert {document.get('_id')} must contain building_id, alert_code, and message"
            )
        code_upper = str(alert_code).upper()
        if code_upper == "HEARTBEAT_OFFLINE" and document.get("source") == "streaming":
            caught["missing_heartbeat"] += 1
        stream_alerts.append({
            "timestamp": timestamp,
            "hour": timestamp.replace(minute=0, second=0, microsecond=0),
            "building_id": str(building_id),
            "device_id": document.get("device_id"),
            "device_type": document.get("device_type") or "unknown",
            "alert_code": code_upper,
            "severity": str(document.get("severity") or "warning").lower(),
            "message": str(message),
        })

    # Convert batch missing_heartbeat detections into alerts as well
    for hb in missing_hb_events:
        hr = hb["timestamp"].replace(minute=0, second=0, microsecond=0, tzinfo=None)
        stream_alerts.append({
            "timestamp": hb["timestamp"].replace(tzinfo=None),
            "hour": hr,
            "building_id": hb["building_id"],
            "device_id": hb["device_id"],
            "device_type": master["devices"].get(hb["device_id"], {}).get("device_type", "unknown"),
            "alert_code": "HEARTBEAT_OFFLINE",
            "severity": "warning",
            "message": f"Perangkat {hb['device_id']} tidak mengirim heartbeat selama {int(hb['gap_seconds'])} detik",
        })

    frame = pd.DataFrame([
        {
            "timestamp": item["timestamp"],
            "building_id": item["building_id"],
            "device_id": item["device_id"],
            "device_type": item["device_type"],
            "traffic_mbps": item["data"].get("traffic_mbps"),
            "clients": item["data"].get("clients"),
            "latency_ms": item["data"].get("latency_ms"),
            "packet_loss_pct": item["data"].get("packet_loss_pct"),
        }
        for item in cleaned
    ])

    # Detect historical traffic anomalies using 1-hour / rolling moving-average band
    batch_anomalies = _detect_batch_traffic_anomalies(frame, sigma=ma_sigma)
    stream_alerts.extend(batch_anomalies)

    conn = psycopg2.connect(POSTGRES_DSN)
    conn.autocommit = False
    cur = conn.cursor()
    cur.execute(
        "TRUNCATE fact_alert, fact_sla_window, fact_device_metric_hourly, "
        "fact_data_quality, dim_time, dim_device, dim_building, dim_alert_type CASCADE"
    )

    building_ids = sorted(
        set(master["buildings"].keys())
        | set(frame["building_id"].dropna())
        | {alert["building_id"] for alert in stream_alerts}
    )
    buildings = [
        (
            bid,
            master["buildings"].get(bid, {}).get(
                "building_name", bid.replace("-", " ").replace("_", " ").title()
            ),
        )
        for bid in building_ids
    ]
    execute_values(cur, "INSERT INTO dim_building (building_id, building_name) VALUES %s", buildings)
    cur.execute("SELECT building_key, building_id FROM dim_building")
    building_keys = {building_id: key for key, building_id in cur.fetchall()}

    master_device_df = pd.DataFrame([
        (d["device_id"], d["device_type"], d["building_id"])
        for d in master["devices"].values()
    ], columns=["device_id", "device_type", "building_id"])
    frame_devices = frame[["device_id", "device_type", "building_id"]].drop_duplicates()
    alert_devices = pd.DataFrame([
        (alert["device_id"], alert["device_type"], alert["building_id"])
        for alert in stream_alerts
        if alert.get("device_id")
    ], columns=["device_id", "device_type", "building_id"])
    devices = pd.concat([master_device_df, frame_devices, alert_devices], ignore_index=True).drop_duplicates(
        subset=["device_id"], keep="first"
    )
    execute_values(
        cur,
        "INSERT INTO dim_device (device_id, device_type, building_id) VALUES %s",
        list(devices.itertuples(index=False, name=None)),
    )
    cur.execute("SELECT device_key, device_id FROM dim_device")
    device_keys = {device_id: key for key, device_id in cur.fetchall()}

    alert_type_names = {
        "LATENCY_P95": f"Latensi P95 melewati {latency_threshold:.0f} ms",
        "PACKET_LOSS": f"Packet loss melewati {loss_threshold:.0f}%",
        "TRAFFIC_ANOMALY": f"Trafik di luar moving-average band (±{ma_sigma:.0f}σ)",
        "HEARTBEAT_OFFLINE": f"Perangkat offline (> {heartbeat_threshold:.0f} detik tanpa heartbeat)",
        "HEARTBEAT": f"Perangkat offline (> {heartbeat_threshold:.0f} detik tanpa heartbeat)",
    }
    for alert in stream_alerts:
        alert_type_names.setdefault(alert["alert_code"], alert["alert_code"].replace("_", " ").title())
    for code, name in alert_type_names.items():
        cur.execute(
            "INSERT INTO dim_alert_type (alert_code, alert_name) VALUES (%s, %s) "
            "ON CONFLICT (alert_code) DO UPDATE SET alert_name = EXCLUDED.alert_name",
            (code, name),
        )
    cur.execute("SELECT alert_type_key, alert_code FROM dim_alert_type")
    alert_keys = {code: key for key, code in cur.fetchall()}

    frame["hour"] = frame["timestamp"].apply(
        lambda value: value.replace(minute=0, second=0, microsecond=0, tzinfo=None)
    )
    alert_hours = {alert["hour"] for alert in stream_alerts}
    all_hours = sorted(set(frame["hour"].unique()) | alert_hours)
    execute_values(
        cur,
        "INSERT INTO dim_time (full_timestamp, date_value, hour_value, day_name) VALUES %s "
        "ON CONFLICT (full_timestamp) DO NOTHING",
        [(hour, hour.date(), hour.hour, hour.strftime("%A")) for hour in all_hours],
    )
    cur.execute("SELECT time_key, full_timestamp FROM dim_time")
    time_keys = {value: key for key, value in cur.fetchall()}

    hourly = frame.groupby(["hour", "building_id", "device_id"], dropna=False).agg(
        avg_traffic_mbps=("traffic_mbps", "mean"),
        max_traffic_mbps=("traffic_mbps", "max"),
        avg_clients=("clients", "mean"),
        avg_latency_ms=("latency_ms", "mean"),
        avg_packet_loss_pct=("packet_loss_pct", "mean"),
    ).reset_index()

    metric_rows = []
    for row in hourly.itertuples(index=False):
        metric_rows.append((
            time_keys[row.hour],
            building_keys[row.building_id],
            device_keys[row.device_id],
            float(row.avg_traffic_mbps) if pd.notna(row.avg_traffic_mbps) else None,
            float(row.max_traffic_mbps) if pd.notna(row.max_traffic_mbps) else None,
            float(row.avg_clients) if pd.notna(row.avg_clients) else None,
            float(row.avg_latency_ms) if pd.notna(row.avg_latency_ms) else None,
            float(row.avg_packet_loss_pct) if pd.notna(row.avg_packet_loss_pct) else None,
            rejected_per_device_hour.get((row.hour, row.building_id, row.device_id), 0),
        ))
    execute_values(
        cur,
        "INSERT INTO fact_device_metric_hourly "
        "(time_key, building_key, device_key, avg_traffic_mbps, max_traffic_mbps, "
        "avg_clients, avg_latency_ms, avg_packet_loss_pct, quality_rejected_count) VALUES %s",
        metric_rows,
    )

    sla = frame.groupby(["hour", "building_id"]).agg(
        latency_p95_ms=("latency_ms", lambda values: values.quantile(0.95)),
        packet_loss_pct=("packet_loss_pct", "mean"),
    ).reset_index()
    sla_rows = []
    alert_dedup = set()
    alert_rows = []

    for alert in stream_alerts:
        dedup_tuple = (
            alert["hour"],
            alert["building_id"],
            alert.get("device_id"),
            alert["alert_code"],
            alert["message"],
        )
        if dedup_tuple in alert_dedup:
            continue
        alert_dedup.add(dedup_tuple)
        alert_rows.append((
            time_keys[alert["hour"]],
            building_keys[alert["building_id"]],
            device_keys.get(alert.get("device_id")),
            alert_keys[alert["alert_code"]],
            alert["severity"],
            alert["message"],
        ))

    for row in sla.itertuples(index=False):
        b_info = master["buildings"].get(row.building_id, {})
        b_latency_limit = float(b_info.get("sla_latency_ms", latency_threshold))
        b_loss_limit = float(b_info.get("sla_loss_pct", loss_threshold))
        b_name = b_info.get("building_name", row.building_id)

        latency = float(row.latency_p95_ms) if pd.notna(row.latency_p95_ms) else None
        loss = float(row.packet_loss_pct) if pd.notna(row.packet_loss_pct) else None
        compliant = (
            latency is not None
            and loss is not None
            and latency <= b_latency_limit
            and loss <= b_loss_limit
        )
        sla_rows.append((
            time_keys[row.hour],
            building_keys[row.building_id],
            latency,
            loss,
            100.0 if compliant else (0.0 if latency is not None and loss is not None else None),
            compliant,
        ))
        if latency is not None and latency > b_latency_limit:
            msg = f"P95 latensi {b_name} mencapai {latency:.1f} ms (batas {b_latency_limit:.0f} ms)"
            dedup = (row.hour, row.building_id, None, "LATENCY_P95", msg)
            if dedup not in alert_dedup:
                alert_dedup.add(dedup)
                alert_rows.append((
                    time_keys[row.hour],
                    building_keys[row.building_id],
                    None,
                    alert_keys["LATENCY_P95"],
                    "high",
                    msg,
                ))
        if loss is not None and loss > b_loss_limit:
            msg = f"Packet loss {b_name} mencapai {loss:.2f}% (batas {b_loss_limit:.1f}%)"
            dedup = (row.hour, row.building_id, None, "PACKET_LOSS", msg)
            if dedup not in alert_dedup:
                alert_dedup.add(dedup)
                alert_rows.append((
                    time_keys[row.hour],
                    building_keys[row.building_id],
                    None,
                    alert_keys["PACKET_LOSS"],
                    "high",
                    msg,
                ))

    execute_values(
        cur,
        "INSERT INTO fact_sla_window "
        "(time_key, building_key, latency_p95_ms, packet_loss_pct, sla_compliance_pct, compliant) VALUES %s",
        sla_rows,
    )
    if alert_rows:
        execute_values(
            cur,
            "INSERT INTO fact_alert "
            "(time_key, building_key, device_key, alert_type_key, severity, message) VALUES %s",
            alert_rows,
        )

    latest_time_key = time_keys[max(time_keys.keys())]
    all_issue_types = sorted(set(quality_inserted.keys()) | set(caught.keys()))
    quality_rows = [
        (latest_time_key, issue_type, int(quality_inserted.get(issue_type, 0)), int(caught.get(issue_type, 0)))
        for issue_type in all_issue_types
    ]
    execute_values(
        cur,
        "INSERT INTO fact_data_quality (time_key, issue_type, inserted_count, caught_count) VALUES %s",
        quality_rows,
    )

    conn.commit()
    cur.close()
    conn.close()
    return len(cleaned), quality_inserted, caught


if __name__ == "__main__":
    count, inserted, caught = load_warehouse()
    print({"cleaned_rows": count, "inserted": inserted, "caught": caught})
