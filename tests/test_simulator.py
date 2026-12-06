import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.simulator import (
    QualityConfig,
    calculate_load_factor,
    generate_payload,
    inject_quality,
    load_inventory,
)


class CampusSimulatorTests(unittest.TestCase):
    def test_quality_injection_can_force_reset_unit_and_missing_heartbeat(self):
        switch = {
            "device_id": "SW-B01-01",
            "device_type": "switch",
            "building_id": "B-01",
        }
        payload = generate_payload(
            switch,
            now=datetime(2026, 11, 23, 10, 30, tzinfo=timezone.utc),
            rng_seed=7,
        )
        config = QualityConfig(
            counter_reset_probability=1.0,
            inconsistent_unit_probability=1.0,
            missing_heartbeat_probability=1.0,
        )

        injected_payload, events = inject_quality(payload, config, rng_seed=7)

        self.assertIsNone(injected_payload)
        self.assertEqual(
            set(events),
            {"counter_reset", "inconsistent_unit", "missing_heartbeat"},
        )

    def test_ambiguous_unit_injection_sets_unknown_throughput(self):
        switch = {
            "device_id": "SW-B01-01",
            "device_type": "switch",
            "building_id": "B-01",
        }
        payload = generate_payload(
            switch,
            now=datetime(2026, 11, 23, 10, 30, tzinfo=timezone.utc),
            rng_seed=7,
        )
        config = QualityConfig(ambiguous_unit_probability=1.0)
        injected_payload, events = inject_quality(payload, config, rng_seed=7)

        self.assertEqual(injected_payload["data"]["port_in_mbps"], "unknown")
        self.assertEqual(events, ["ambiguous_unit"])

    def test_load_factor_is_higher_during_class_hours_and_flash_crowd(self):
        class_hour = datetime(2026, 11, 23, 14, 0, tzinfo=timezone.utc)
        night = datetime(2026, 11, 23, 2, 0, tzinfo=timezone.utc)

        normal = calculate_load_factor(class_hour)
        crowded = calculate_load_factor(class_hour, flash_crowd=True)

        self.assertGreater(normal, calculate_load_factor(night))
        self.assertGreater(crowded, normal)

    def test_flash_crowd_probe_breaches_sla_thresholds(self):
        probe = {
            "device_id": "LP-B02-01",
            "device_type": "latency_probe",
            "building_id": "B-02",
        }
        payload = generate_payload(
            probe,
            now=datetime(2026, 11, 23, 10, 30, tzinfo=timezone.utc),
            load_factor=2.6,
            rng_seed=11,
            flash_crowd=True,
        )
        self.assertGreater(payload["data"]["latency_ms"], 100.0)
        self.assertGreater(payload["data"]["packet_loss_pct"], 2.0)

    def test_switch_counter_state_is_cumulative(self):
        switch = {
            "device_id": "SW-B01-01",
            "device_type": "switch",
            "building_id": "B-01",
        }
        state = {"errors": 10, "uptime_s": 86400}
        first = generate_payload(
            switch,
            now=datetime(2026, 11, 23, 10, 30, 0, tzinfo=timezone.utc),
            rng_seed=1,
            counter_state=state,
        )
        second = generate_payload(
            switch,
            now=datetime(2026, 11, 23, 10, 30, 1, tzinfo=timezone.utc),
            rng_seed=2,
            counter_state=state,
        )
        self.assertGreater(second["data"]["uptime_s"], first["data"]["uptime_s"])
        self.assertGreaterEqual(second["data"]["errors"], first["data"]["errors"])

    def test_inventory_and_payload_contract_for_every_device_type(self):
        inventory = load_inventory(ROOT / "config" / "campus.json")

        for device in inventory["devices"]:
            payload = generate_payload(
                device,
                now=datetime(2026, 11, 23, 10, 30, tzinfo=timezone.utc),
                load_factor=1.0,
                rng_seed=42,
            )

            self.assertEqual(payload["device_id"], device["device_id"])
            self.assertEqual(payload["device_type"], device["device_type"])
            self.assertEqual(payload["building_id"], device["building_id"])
            self.assertEqual(payload["timestamp"], "2026-11-23T10:30:00Z")
            self.assertIsInstance(payload["data"], dict)

            if device["device_type"] == "switch":
                self.assertEqual(
                    set(payload["data"]),
                    {"port_in_mbps", "port_out_mbps", "errors", "uptime_s"},
                )
            elif device["device_type"] == "access_point":
                self.assertEqual(
                    set(payload["data"]),
                    {"clients", "rssi_avg_dbm", "channel_util_pct"},
                )
            else:
                self.assertEqual(
                    set(payload["data"]),
                    {"latency_ms", "packet_loss_pct", "target"},
                )


if __name__ == "__main__":
    unittest.main()
