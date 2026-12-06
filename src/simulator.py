import json
import os
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    import pymysql
except ImportError:
    pymysql = None


def load_inventory(path: str | Path) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as inventory_file:
        return json.load(inventory_file)


def load_inventory_from_mysql(fallback_path: str | Path) -> dict[str, Any]:
    """Load buildings and devices from MySQL master data, falling back to campus.json."""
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
                    cur.execute("SELECT building_id, building_name AS name FROM dim_building ORDER BY building_id")
                    buildings = list(cur.fetchall())
                    cur.execute(
                        "SELECT device_id, device_type, building_id FROM dim_device "
                        "WHERE status = 'active' ORDER BY device_id"
                    )
                    devices = list(cur.fetchall())
            if buildings and devices:
                return {"buildings": buildings, "devices": devices}
        except Exception:
            pass
    return load_inventory(fallback_path)


def calculate_load_factor(now: datetime, *, flash_crowd: bool = False) -> float:
    hour = now.astimezone(timezone.utc).hour
    factor = 1.0 if 7 <= hour < 18 else 0.25
    return factor * 2.6 if flash_crowd else factor


@dataclass(frozen=True)
class QualityConfig:
    counter_reset_probability: float = 0.0
    inconsistent_unit_probability: float = 0.0
    missing_heartbeat_probability: float = 0.0
    ambiguous_unit_probability: float = 0.0

    def __post_init__(self) -> None:
        for name in (
            "counter_reset_probability",
            "inconsistent_unit_probability",
            "missing_heartbeat_probability",
            "ambiguous_unit_probability",
        ):
            if not 0.0 <= getattr(self, name) <= 1.0:
                raise ValueError(f"{name} must be between 0 and 1")


def inject_quality(
    payload: dict[str, Any],
    config: QualityConfig,
    *,
    rng_seed: int | None = None,
) -> tuple[dict[str, Any] | None, list[str]]:
    rng = random.Random(rng_seed)
    events: list[str] = []
    injected = json.loads(json.dumps(payload))

    if payload["device_type"] == "switch" and rng.random() < config.counter_reset_probability:
        events.append("counter_reset")
        injected["data"]["errors"] = 0
        injected["data"]["uptime_s"] = 0

    if rng.random() < config.inconsistent_unit_probability:
        data = injected["data"]
        if payload["device_type"] == "switch":
            events.append("inconsistent_unit")
            if rng.random() < 0.5:
                data["port_in_mbps"] = f"{data['port_in_mbps'] * 1000:.0f} kbps"
            else:
                data["port_out_mbps"] = f"{data['port_out_mbps'] * 1_000_000:.0f} bps"
        elif payload["device_type"] == "access_point":
            events.append("inconsistent_unit")
            data["channel_util_pct"] = f"{data['channel_util_pct']:.2f} percent"
    elif rng.random() < config.ambiguous_unit_probability:
        if payload["device_type"] == "switch":
            events.append("ambiguous_unit")
            injected["data"]["port_in_mbps"] = "unknown"

    if rng.random() < config.missing_heartbeat_probability:
        events.append("missing_heartbeat")
        return None, events

    return injected, events


def generate_payload(
    device: dict[str, Any],
    *,
    now: datetime,
    load_factor: float = 1.0,
    rng_seed: int | None = None,
    flash_crowd: bool = False,
    counter_state: dict[str, int] | None = None,
) -> dict[str, Any]:
    rng = random.Random(rng_seed)
    device_type = device["device_type"]

    if device_type == "switch":
        base = rng.uniform(22.0, 52.0) * load_factor
        if counter_state is not None:
            counter_state["errors"] = counter_state.get("errors", 10) + (1 if rng.random() < 0.25 else 0)
            counter_state["uptime_s"] = counter_state.get("uptime_s", 86400) + 1
            errors = counter_state["errors"]
            uptime_s = counter_state["uptime_s"]
        else:
            errors = rng.randint(1, 5)
            uptime_s = 86400 + rng.randint(1, 3600)
        data = {
            "port_in_mbps": round(base, 2),
            "port_out_mbps": round(base * rng.uniform(0.38, 0.72), 2),
            "errors": errors,
            "uptime_s": uptime_s,
        }
    elif device_type == "access_point":
        data = {
            "clients": max(0, round(rng.randint(12, 42) * load_factor)),
            "rssi_avg_dbm": round(rng.uniform(-72.0, -48.0), 2),
            "channel_util_pct": round(min(98.0, rng.uniform(15.0, 58.0) * load_factor), 2),
        }
    elif device_type == "latency_probe":
        if flash_crowd:
            # Realistic congestion during KRS flash crowd breaches SLA (>100ms, >2% loss)
            latency_ms = round(rng.uniform(115.0, 178.0), 2)
            packet_loss_pct = round(rng.uniform(2.3, 4.8), 2)
        else:
            latency_ms = round(rng.uniform(10.0, 36.0) * min(load_factor, 1.3), 2)
            packet_loss_pct = round(rng.uniform(0.05, 0.85) * min(load_factor, 1.3), 2)
        data = {
            "latency_ms": latency_ms,
            "packet_loss_pct": packet_loss_pct,
            "target": "gateway-campus",
        }
    else:
        raise ValueError(f"Unsupported device type: {device_type}")

    if now.tzinfo is None:
        timestamp = now.isoformat(timespec="seconds") + "Z"
    else:
        timestamp = now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

    return {
        "device_id": device["device_id"],
        "device_type": device_type,
        "building_id": device["building_id"],
        "timestamp": timestamp,
        "data": data,
    }


def _env_float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def run() -> None:
    try:
        import paho.mqtt.client as mqtt
    except ImportError as exc:
        raise SystemExit("Dependensi paho-mqtt belum terpasang") from exc

    inventory_path = Path(os.getenv("INVENTORY_PATH", "/app/config/campus.json"))
    mqtt_host = os.getenv("MQTT_HOST", "mqtt")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    interval_seconds = float(os.getenv("INTERVAL_SECONDS", "1"))
    flash_crowd_forced = os.getenv("FLASH_CROWD", "false").lower() == "true"
    flash_auto_interval = _env_float("FLASH_CROWD_AUTO_INTERVAL_SECONDS", 180.0)
    flash_duration = _env_float("FLASH_CROWD_DURATION_SECONDS", 45.0)
    outage_interval = _env_float("MISSING_HEARTBEAT_OUTAGE_INTERVAL_SECONDS", 240.0)
    outage_duration = _env_float("MISSING_HEARTBEAT_OUTAGE_DURATION_SECONDS", 135.0)
    run_id = os.getenv("RUN_ID") or str(uuid.uuid4())

    quality_config = QualityConfig(
        counter_reset_probability=_env_float("COUNTER_RESET_PROBABILITY", 0.02),
        inconsistent_unit_probability=_env_float("INCONSISTENT_UNIT_PROBABILITY", 0.02),
        missing_heartbeat_probability=_env_float("MISSING_HEARTBEAT_PROBABILITY", 0.0),
        ambiguous_unit_probability=_env_float("AMBIGUOUS_UNIT_PROBABILITY", 0.005),
    )

    inventory = load_inventory_from_mysql(inventory_path)
    devices = inventory["devices"]
    switch_counters: dict[str, dict[str, int]] = {
        d["device_id"]: {"errors": 10 + idx * 2, "uptime_s": 86400 + idx * 300}
        for idx, d in enumerate(devices)
        if d["device_type"] == "switch"
    }

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    while True:
        try:
            client.connect(mqtt_host, mqtt_port, keepalive=60)
            break
        except OSError:
            time.sleep(2)
    client.loop_start()

    started_at = time.monotonic()
    outage_device_id: str | None = None
    outage_until: float = 0.0
    next_outage_at: float = started_at + 35.0 if outage_interval > 0 else float("inf")
    outage_cycle = 0

    try:
        while True:
            now_mono = time.monotonic()
            elapsed = now_mono - started_at
            now = datetime.now(timezone.utc)

            # Determine active flash crowd (forced OR periodic demo surge on B-02 after 45s warmup)
            auto_flash = (
                flash_auto_interval > 0
                and elapsed >= 45.0
                and ((elapsed - 45.0) % flash_auto_interval) < flash_duration
            )

            # Manage sustained missing heartbeat outage (> 120s) for one device at a time
            if now_mono >= outage_until:
                outage_device_id = None
            if outage_device_id is None and now_mono >= next_outage_at and devices:
                target_device = devices[(outage_cycle * 5) % len(devices)]
                outage_device_id = target_device["device_id"]
                outage_until = now_mono + outage_duration
                next_outage_at = outage_until + outage_interval
                outage_cycle += 1
                # Emit separate ground-truth audit record (NOT telemetry!)
                audit_msg = {
                    "event_type": "missing_heartbeat",
                    "device_id": target_device["device_id"],
                    "building_id": target_device["building_id"],
                    "timestamp": now.isoformat(timespec="seconds").replace("+00:00", "Z"),
                    "run_id": run_id,
                    "duration_seconds": outage_duration,
                }
                client.publish("campus/audit/quality", json.dumps(audit_msg), qos=1)

            for index, device in enumerate(devices):
                device_id = device["device_id"]
                if device_id == outage_device_id:
                    # Truly silent during outage: zero telemetry & zero synthetic zeros
                    continue

                is_flash = flash_crowd_forced or (auto_flash and device["building_id"] == "B-02")
                load_factor = calculate_load_factor(now, flash_crowd=is_flash)
                counter_state = switch_counters.get(device_id)
                payload = generate_payload(
                    device,
                    now=now,
                    load_factor=load_factor,
                    rng_seed=int(now.timestamp()) * 31 + index,
                    flash_crowd=is_flash,
                    counter_state=counter_state,
                )
                payload, events = inject_quality(
                    payload,
                    quality_config,
                    rng_seed=int(now.timestamp()) * 100 + index,
                )

                # If counter_reset occurred, update switch state so subsequent ticks resume from 0
                if "counter_reset" in events and counter_state is not None:
                    counter_state["errors"] = 0
                    counter_state["uptime_s"] = 0

                # Record injected dirty-data ground truth on separate audit topic
                for event_type in events:
                    audit_msg = {
                        "event_type": event_type,
                        "device_id": device_id,
                        "building_id": device["building_id"],
                        "timestamp": now.isoformat(timespec="seconds").replace("+00:00", "Z"),
                        "run_id": run_id,
                    }
                    client.publish("campus/audit/quality", json.dumps(audit_msg), qos=1)

                if payload is None:
                    continue

                payload["run_metadata"] = {
                    "run_id": run_id,
                    "flash_crowd": str(is_flash).lower(),
                }
                topic = f"campus/telemetry/{payload['building_id']}/{payload['device_type']}"
                client.publish(topic, json.dumps(payload), qos=1)
            time.sleep(interval_seconds)
    except KeyboardInterrupt:
        pass
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    run()
