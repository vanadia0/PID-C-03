import importlib.util
import pathlib
import sys
import unittest
from datetime import datetime, timedelta, timezone


MODULE_PATH = pathlib.Path(__file__).parents[1] / "src" / "etl" / "etl_network.py"
SPEC = importlib.util.spec_from_file_location("etl_network", MODULE_PATH)
etl = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(etl)

sys.path.insert(0, str(MODULE_PATH.parents[1] / "dashboard"))
try:
    from app import app as dashboard_app
except ImportError:
    dashboard_app = None


def test_normalizes_kbps_and_bps():
    payload = {
        "device_id": "SW-B01-01",
        "device_type": "switch",
        "building_id": "B-01",
        "timestamp": "2026-11-24T10:00:00Z",
        "data": {"port_in_mbps": "1200kbps", "port_out_mbps": "500000 bps"},
    }
    cleaned, issues = etl.clean_payload(payload)
    assert cleaned["data"]["port_in_mbps"] == 1.2
    assert cleaned["data"]["port_out_mbps"] == 0.5
    assert cleaned["data"]["traffic_mbps"] == 1.7
    assert issues.count("unit_normalized") == 2


def test_rejects_ambiguous_unit():
    payload = {
        "device_id": "SW-B01-01",
        "device_type": "switch",
        "building_id": "B-01",
        "timestamp": "2026-11-24T10:00:00Z",
        "data": {"traffic_mbps": "unknown"},
    }
    cleaned, issues = etl.clean_payload(payload)
    assert cleaned["data"].get("traffic_mbps") is None
    assert "ambiguous_unit" in issues


def test_requires_device_and_building():
    payload = {
        "device_id": None,
        "device_type": "switch",
        "building_id": None,
        "timestamp": "2026-11-24T10:00:00Z",
        "data": {},
    }
    cleaned, issues = etl.clean_payload(payload)
    assert cleaned is None
    assert "missing" in issues


def test_accepts_nested_spark_raw_payload():
    raw_doc = {
        "device_id": "SW-B01-01",
        "device_type": "switch",
        "building_id": "B-01",
        "payload": {
            "device_id": "SW-B01-01",
            "device_type": "switch",
            "building_id": "B-01",
            "timestamp": "2026-11-24T10:00:00Z",
            "data": {"port_in_mbps": "1200kbps", "port_out_mbps": 2.5, "errors": 3, "uptime_s": 600},
        },
    }
    cleaned, issues = etl.clean_payload(raw_doc)
    assert cleaned["data"]["traffic_mbps"] == 3.7
    assert cleaned["data"]["errors"] == 3
    assert "unit_normalized" in issues


def test_skips_probe_target_and_normalizes_units():
    payload = {
        "device_id": "LP-B01-01",
        "device_type": "latency_probe",
        "building_id": "B-01",
        "timestamp": "2026-11-24T10:00:00Z",
        "data": {
            "latency_ms": "45ms",
            "packet_loss_pct": "0.5%",
            "target": "gateway-campus",
        },
    }
    cleaned, issues = etl.clean_payload(payload)
    assert cleaned["data"]["latency_ms"] == 45
    assert cleaned["data"]["packet_loss_pct"] == 0.5
    assert "target" not in cleaned["data"]
    assert not issues


def test_detects_counter_reset_and_missing_heartbeat_algorithmically():
    t0 = datetime(2026, 11, 24, 10, 0, tzinfo=timezone.utc)
    rows = [
        {"timestamp": t0, "device_id": "SW-B01-01", "building_id": "B-01", "device_type": "switch",
         "data": {"errors": 12, "uptime_s": 90000}, "source": "backfill"},
        {"timestamp": t0 + timedelta(hours=1), "device_id": "SW-B01-01", "building_id": "B-01", "device_type": "switch",
         "data": {"errors": 0, "uptime_s": 0}, "source": "backfill"},
        {"timestamp": t0 + timedelta(hours=3), "device_id": "SW-B01-01", "building_id": "B-01", "device_type": "switch",
         "data": {"errors": 1, "uptime_s": 7200}, "source": "backfill"},
    ]
    resets = etl.detect_counter_resets(rows)
    missing = etl.detect_missing_heartbeats(rows)
    assert len(resets) == 1
    assert len(missing) == 1


def test_stream_alert_endpoint_requires_warehouse_fields():
    if dashboard_app is None:
        raise unittest.SkipTest("Flask/psycopg2 tidak terpasang di host; jalankan di dalam container dashboard")
    response = dashboard_app.test_client().post(
        "/api/stream/alerts",
        json={"building_id": "B-01", "message": "test"},
    )
    assert response.status_code == 400
    assert "alert_code" in response.get_json()["error"]


class EtlNetworkTests(unittest.TestCase):
    def test_normalizes_kbps_and_bps(self):
        test_normalizes_kbps_and_bps()

    def test_rejects_ambiguous_unit(self):
        test_rejects_ambiguous_unit()

    def test_requires_device_and_building(self):
        test_requires_device_and_building()

    def test_accepts_nested_spark_raw_payload(self):
        test_accepts_nested_spark_raw_payload()

    def test_skips_probe_target_and_normalizes_units(self):
        test_skips_probe_target_and_normalizes_units()

    def test_detects_counter_reset_and_missing_heartbeat_algorithmically(self):
        test_detects_counter_reset_and_missing_heartbeat_algorithmically()

    def test_stream_alert_endpoint_requires_warehouse_fields(self):
        test_stream_alert_endpoint_requires_warehouse_fields()
