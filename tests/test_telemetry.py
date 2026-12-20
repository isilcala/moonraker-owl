"""Tests for the telemetry publisher."""

import asyncio
import gzip
import json
import time
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional

import pytest

from moonraker_owl.config import (
    CameraConfig,
    CloudConfig,
    CommandConfig,
    CompressionConfig,
    LoggingConfig,
    MetadataConfig,
    MoonrakerConfig,
    OwlConfig,
    ResilienceConfig,
    TelemetryConfig,
    TelemetryCadenceConfig,
    DEFAULT_TELEMETRY_FIELDS,
    DEFAULT_TELEMETRY_EXCLUDE_FIELDS,
)
from moonraker_owl.telemetry import (
    TelemetryConfigurationError,
    TelemetryPublisher,
    PollSpec,
    build_subscription_manifest,
)
from moonraker_owl.telemetry.selectors import SensorFilter, SensorsSelector, StatusSelector
from moonraker_owl.telemetry.state_store import MoonrakerStateStore
from moonraker_owl.telemetry.trackers import HeaterMonitor, PrintSessionTracker
from moonraker_owl.version import __version__ as PLUGIN_VERSION

EXPECTED_ORIGIN = f"moonraker-owl@{PLUGIN_VERSION}"


class FakeMoonrakerClient:
    def __init__(self, initial_state: Dict[str, Any]) -> None:
        self._callback = None
        self._initial_state = initial_state
        self.subscription_objects = None
        self.last_query_objects = None
        self.query_log: list[Optional[Dict[str, Optional[list[str]]]]] = []
        self.resubscribe_calls = 0
        self._available_heaters: Dict[str, list[str]] = {
            "available_heaters": [],
            "available_sensors": [],
        }

    async def start(self, callback):
        self._callback = callback

    def remove_callback(self, callback):
        if self._callback is callback:
            self._callback = None

    def set_subscription_objects(self, objects):
        self.subscription_objects = objects

    def set_available_heaters(self, heaters: list[str], sensors: list[str]) -> None:
        """Configure available heaters and sensors for testing."""
        self._available_heaters = {
            "available_heaters": heaters,
            "available_sensors": sensors,
        }

    async def fetch_available_heaters(self, timeout: float = 5.0) -> Dict[str, list[str]]:
        """Return configured available heaters and sensors."""
        return self._available_heaters

    async def fetch_registered_objects(self, timeout: float = 5.0) -> list[str]:
        return getattr(self, '_registered_objects', [])

    async def fetch_printer_state(self, objects=None, timeout=5.0):
        self.last_query_objects = objects
        self.query_log.append(objects)
        return self._initial_state

    async def resubscribe(self) -> None:
        self.resubscribe_calls += 1

    async def fetch_most_recent_job(self, timeout: float = 5.0) -> Optional[Dict[str, Any]]:
        return None

    async def fetch_gcode_metadata(self, filename: str, timeout: float = 5.0) -> Optional[Dict[str, Any]]:
        return None

    async def execute_print_action(self, action: str) -> None:
        raise NotImplementedError

    async def aclose(self) -> None:
        pass

    async def emit(self, payload: Dict[str, Any]) -> None:
        if self._callback is None:
            return
        await self._callback(payload)

    def update_state(self, state: Dict[str, Any]) -> None:
        self._initial_state = state


class FakeMQTTClient:
    def __init__(self) -> None:
        self.messages: list[dict[str, Any]] = []

    def publish(
        self,
        topic: str,
        payload: bytes,
        qos: int = 1,
        retain: bool = False,
        *,
        properties=None,
        **kwargs: Any,
    ) -> None:
        self.messages.append(
            {
                "topic": topic,
                "payload": payload,
                "qos": qos,
                "retain": retain,
                "properties": properties,
            }
        )

    def by_topic(self) -> dict[str, list[dict[str, Any]]]:
        grouped: dict[str, list[dict[str, Any]]] = {}
        for message in self.messages:
            grouped.setdefault(message["topic"], []).append(message)
        return grouped


from helpers import build_config  # noqa: E402


def _load_sample(name: str) -> Dict[str, Any]:
    sample_path = Path(__file__).resolve().parents[2] / "docs" / "examples" / name
    return json.loads(sample_path.read_text(encoding="utf-8"))


def _decode(message: dict[str, Any]) -> Dict[str, Any]:
    """Decode a telemetry message payload, handling gzip compression if present."""
    payload = message["payload"]
    props = message.get("properties")
    content_type = getattr(props, "ContentType", None) if props else None

    if content_type == "application/gzip":
        payload = gzip.decompress(payload)

    return json.loads(payload.decode("utf-8"))


@pytest.mark.asyncio
async def test_publisher_emits_initial_full_snapshots() -> None:
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.1)
    await publisher.stop()

    messages = mqtt.by_topic()
    assert messages, "Expected telemetry messages"

    props = mqtt.messages[0]["properties"]
    assert props is not None
    # Verify traceparent is set for distributed tracing
    user_props = getattr(props, "UserProperty", None)
    assert user_props is not None, "Expected traceparent in UserProperty"
    assert len(user_props) == 1
    assert user_props[0][0] == "traceparent"
    # Verify W3C trace context format: 00-{trace-id}-{span-id}-{flags}
    traceparent = user_props[0][1]
    parts = traceparent.split("-")
    assert len(parts) == 4
    assert parts[0] == "00"  # version
    assert len(parts[1]) == 32  # trace-id (32 hex chars)
    assert len(parts[2]) == 16  # span-id (16 hex chars)
    assert parts[3] in ("00", "01")  # trace-flags

    expected_qos = {"status": 1, "sensors": 0}
    for channel in ("status", "sensors"):
        topic = f"owl/printers/device-123/{channel}"
        assert topic in messages, f"Missing channel {channel}"
        first_message = messages[topic][0]
        assert first_message["qos"] == expected_qos[channel]
        document = _decode(first_message)
        assert document["kind"] == "full"
        assert document["$v"] == 1
        assert document["deviceId"] == "device-123"
        assert document.get("tenantId") == "tenant-99"
        assert document.get("printerId") == "printer-17"
        assert document.get("$origin") == EXPECTED_ORIGIN
        assert document.get("$ts"), "Expected contract timestamp"
        assert document.get("$seq") is not None
        assert document.get("$type") == f"telemetry.{channel}"
        assert document.get("$id"), "Expected $id (UUID v7)"
        assert "raw" not in document, "Raw field should be excluded by default"

    sensors_doc = _decode(messages["owl/printers/device-123/sensors"][0])
    sensors_body = sensors_doc.get("payload")
    assert isinstance(sensors_body, dict)
    sensors = sensors_body.get("sensors")
    assert isinstance(sensors, list) and sensors, "Expected sensors payload"
    extruder_sensor = next(
        (sensor for sensor in sensors if sensor.get("channel") == "extruder"),
        None,
    )
    assert extruder_sensor is not None
    assert extruder_sensor.get("type") == "heater"
    assert extruder_sensor.get("value") is not None
    assert extruder_sensor.get("target") is not None

    status_doc = _decode(messages["owl/printers/device-123/status"][0])
    status_contract = status_doc.get("payload")
    assert isinstance(status_contract, dict)
    assert status_contract["lifecycle"]["phase"] == "Printing"
    assert status_contract["lifecycle"].get("reason")
    assert status_contract["lifecycle"]["hasActiveJob"] is True
    assert status_contract["cadence"]["watchWindowActive"] is False

    job_contract = status_contract.get("job")
    assert isinstance(job_contract, dict)
    assert job_contract.get("name")
    assert job_contract.get("progressPercent") is not None
    progress = job_contract.get("progress")
    assert isinstance(progress, dict)
    assert progress.get("elapsedSeconds") is not None
    assert progress.get("estimatedTimeRemainingSeconds") is not None


@pytest.mark.asyncio
async def test_pipeline_emits_schema_envelopes() -> None:
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.1)
    await publisher.stop()

    messages = mqtt.by_topic()
    sensors_topic = "owl/printers/device-123/sensors"
    status_topic = "owl/printers/device-123/status"

    assert sensors_topic in messages, "Expected sensors channel"
    assert status_topic in messages, "Expected status channel"

    sensors_envelope = _decode(messages[sensors_topic][0])
    assert sensors_envelope["$v"] == 1
    assert sensors_envelope["kind"] == "full"
    assert sensors_envelope["$origin"] == EXPECTED_ORIGIN
    assert sensors_envelope.get("payload")
    cadence = sensors_envelope["payload"].get("cadence")
    assert isinstance(cadence, dict)
    assert cadence.get("mode") == "idle"

    sensors = sensors_envelope["payload"].get("sensors")
    assert isinstance(sensors, list) and sensors

    status_envelope = _decode(messages[status_topic][0])
    assert status_envelope["$v"] == 1
    assert status_envelope["kind"] == "full"
    status_payload = status_envelope.get("payload")
    assert isinstance(status_payload, dict)
    assert status_payload["lifecycle"]["phase"]


def test_cancelled_print_drops_redundant_printing_message() -> None:
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()

    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "display_status": {"message": "Printing"},
                    "virtual_sdcard": {"is_active": True, "progress": 0.25},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert status["lifecycle"]["phase"] == "Printing"
    assert status["lifecycle"].get("reason") == "Printing"

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "cancelled"},
                    "display_status": {},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at + timedelta(seconds=1))
    assert status is not None
    assert status["lifecycle"]["phase"] == "Cancelled"
    assert status["lifecycle"].get("reason") is None
    assert session.message is None
    assert session.has_active_job is False


def test_status_reports_active_tool_for_multi_extruder() -> None:
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()
    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "toolhead": {"extruder": "extruder1"},
                    "virtual_sdcard": {"is_active": True, "progress": 0.1},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert status["toolhead"]["activeExtruder"] == "extruder1"
    assert status["toolhead"]["activeToolIndex"] == 1


def test_status_omits_toolhead_when_absent() -> None:
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()
    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert "toolhead" not in status


def test_status_reports_dual_carriage_mode_for_idex() -> None:
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()
    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "toolhead": {"extruder": "extruder"},
                    "dual_carriage": {"carriage_0": "PRIMARY", "carriage_1": "COPY"},
                    "virtual_sdcard": {"is_active": True, "progress": 0.1},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert status["toolhead"]["activeExtruder"] == "extruder"
    assert status["toolhead"]["dualCarriageMode"] == "COPY"


def test_status_dual_carriage_mode_supports_generic_cartesian_map() -> None:
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()
    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "toolhead": {"extruder": "extruder1"},
                    "dual_carriage": {
                        "carriages": {"carriage_x": "PRIMARY", "carriage_u": "MIRROR"}
                    },
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert status["toolhead"]["dualCarriageMode"] == "MIRROR"


def test_status_dual_carriage_mode_reports_inactive_for_generic_cartesian_base_tool() -> None:
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()
    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "toolhead": {"extruder": "extruder"},
                    "dual_carriage": {
                        "carriages": {"carriage_x": "PRIMARY", "carriage_u": "INACTIVE"}
                    },
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert status["toolhead"]["dualCarriageMode"] == "INACTIVE"


def test_status_dual_carriage_mode_reports_primary_for_generic_cartesian_dual_tool() -> None:
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()
    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "toolhead": {"extruder": "extruder1"},
                    "dual_carriage": {
                        "carriages": {"carriage_x": "INACTIVE", "carriage_u": "PRIMARY"}
                    },
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert status["toolhead"]["dualCarriageMode"] == "PRIMARY"


def test_status_omits_dual_carriage_mode_when_object_absent() -> None:
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()
    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "toolhead": {"extruder": "extruder"},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert "toolhead" in status
    assert "dualCarriageMode" not in status["toolhead"]


def test_pause_then_cancel_clears_paused_state() -> None:
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()

    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "display_status": {"message": "Printing"},
                    "virtual_sdcard": {"is_active": True, "progress": 0.4},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_history_changed",
            "params": [
                {
                    "action": "added",
                    "job": {"job_id": "0002DD", "filename": "sample.gcode"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert status["lifecycle"]["phase"] == "Printing"
    assert status["lifecycle"].get("reason") == "Printing"
    assert session.has_active_job is True

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "paused"},
                    "display_status": {"message": "Paused"},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at + timedelta(seconds=1))
    assert status is not None
    assert status["lifecycle"]["phase"] == "Paused"
    assert status["lifecycle"].get("reason") == "Paused"
    assert session.has_active_job is True

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_history_changed",
            "params": [
                {
                    "action": "finished",
                    "job": {
                        "job_id": "0002DD",
                        "filename": "sample.gcode",
                        "status": "cancelled",
                    },
                }
            ],
        }
    )
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "cancelled"},
                    "display_status": {"message": "Paused"},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at + timedelta(seconds=2))
    assert status is not None
    assert status["lifecycle"]["phase"] == "Cancelled"
    assert status["lifecycle"].get("reason") is None
    assert session.message is None
    assert session.has_active_job is False


def test_completed_job_status_updates_via_query() -> None:
    """Test that print_stats.state query after history event provides correct state.

    Following Mainsail's pattern, we trust print_stats.state as authoritative.
    The TelemetryPublisher queries print_stats on action:finished to get the
    actual terminal state. This test simulates that flow.
    """
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()

    observed_at = datetime.now(timezone.utc)

    # Initial printing state
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "display_status": {"progress": 0.99},
                    "virtual_sdcard": {"is_active": True, "progress": 0.99},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_history_changed",
            "params": [
                {
                    "action": "added",
                    "job": {"job_id": "0003EE", "filename": "benchy.gcode"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert status["lifecycle"]["phase"] == "Printing"
    assert session.has_active_job is True

    # Job finishes - simulate the query-on-notification pattern:
    # TelemetryPublisher receives action:finished and queries print_stats,
    # which returns the updated state
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_history_changed",
            "params": [
                {
                    "action": "finished",
                    "job": {
                        "job_id": "0003EE",
                        "filename": "benchy.gcode",
                        "status": "completed",
                    },
                }
            ],
        }
    )
    # Simulate the query result: print_stats.state is now "complete"
    # (This is what TelemetryPublisher._query_print_stats_on_job_start does)
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "query_result",  # Simulated query response
            "params": [{"print_stats": {"state": "complete"}}],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    # Now raw_state is "complete" from the query
    assert session.raw_state == "complete"
    assert session.has_active_job is False

    status = selector.build(store, session, heater, observed_at + timedelta(seconds=1))
    assert status is not None
    assert status["lifecycle"]["phase"] == "Completed"


def test_cancelled_job_status_updates_via_query() -> None:
    """Test that print_stats.state query after cancel provides correct state."""
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()

    observed_at = datetime.now(timezone.utc)

    # Initial printing state
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},
                    "virtual_sdcard": {"is_active": True, "progress": 0.5},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_history_changed",
            "params": [
                {
                    "action": "added",
                    "job": {"job_id": "0004FF", "filename": "test.gcode"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    assert session.has_active_job is True

    # Job cancelled - simulate query-on-notification pattern
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_history_changed",
            "params": [
                {
                    "action": "finished",
                    "job": {
                        "job_id": "0004FF",
                        "filename": "test.gcode",
                        "status": "cancelled",
                    },
                }
            ],
        }
    )
    # Simulate the query result: print_stats.state is now "cancelled"
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "query_result",
            "params": [{"print_stats": {"state": "cancelled"}}],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    assert session.raw_state == "cancelled"
    assert session.has_active_job is False

    status = selector.build(store, session, heater, observed_at + timedelta(seconds=1))
    assert status is not None
    assert status["lifecycle"]["phase"] == "Cancelled"


def test_new_print_after_cancel_shows_printing_not_cancelled() -> None:
    """Test that starting a new print immediately after cancellation shows Printing.

    Aligned with Mainsail/Obico: trust print_stats.state as authoritative.
    
    Timeline (race condition scenario):
    1. Previous print cancelled (action:finished, job_status=cancelled)
    2. User starts new print (Reprint Job in Mainsail)
    3. print_stats.state changes to "printing" (via WebSocket)
    4. Agent sends status message (should show "Printing" because we trust print_stats.state)
    5. notify_history_changed action:added arrives LATER → triggers query → confirms state

    With Mainsail-aligned approach, we simply trust print_stats.state="printing"
    regardless of stale job_status from history. No override logic needed.
    """
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()

    observed_at = datetime.now(timezone.utc)

    # Step 1: Previous print was cancelled
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "cancelled"},
                    "virtual_sdcard": {"is_active": False, "progress": 0.0},
                    "idle_timeout": {"state": "Idle"},
                }
            ],
        }
    )
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_history_changed",
            "params": [
                {
                    "action": "finished",
                    "job": {
                        "job_id": "0005GG",
                        "filename": "test.gcode",
                        "status": "cancelled",
                    },
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    assert session.job_status == "cancelled"
    assert session.history_action == "finished"

    # Verify it shows Cancelled initially (raw_state is "cancelled")
    status = selector.build(store, session, heater, observed_at)
    assert status is not None
    assert status["lifecycle"]["phase"] == "Cancelled"

    # Step 2: User starts a new print - print_stats.state changes to "printing"
    # With Mainsail-aligned logic, we trust this state immediately
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "printing"},  # New print started!
                    "virtual_sdcard": {"is_active": True, "progress": 0.01},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    # raw_state is now "printing" - this is what Mainsail trusts
    assert session.raw_state == "printing"
    # The previous cancellation cannot identify or close this new print.
    assert session.job_status is None
    assert session.moonraker_job_id is None
    assert session.session_id and session.session_id != "job-0005GG"
    # has_active_job is True because raw_state="printing" (Mainsail-aligned)
    assert session.has_active_job is True
    assert session.progress_percent == 1.0

    # With Mainsail-aligned logic: printerStatus = "Printing" because
    # we trust print_stats.state="printing" directly, no override from job_status
    status = selector.build(store, session, heater, observed_at + timedelta(seconds=1))
    assert status is not None
    assert status["lifecycle"]["phase"] == "Printing"


@pytest.mark.asyncio
async def test_publisher_emits_status_full_update() -> None:
    sample = _load_sample("moonraker-sample-printing.json")
    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    mqtt.messages.clear()

    # Update both display_status and virtual_sdcard to trigger progress change
    # (display_status.progress is the primary source for progress calculation)
    await moonraker.emit(
        {
            "method": "notify_status_update",
            "params": [
                {
                    "display_status": {"progress": 0.55},
                    "virtual_sdcard": {"progress": 0.55},
                }
            ],
        }
    )
    await asyncio.sleep(0.05)
    await publisher.stop()

    status_messages = mqtt.by_topic().get("owl/printers/device-123/status")
    assert status_messages, "Expected status updates"
    document = _decode(status_messages[-1])
    assert document["kind"] == "full"
    status = document.get("payload")
    assert isinstance(status, dict)

    job = status.get("job")
    assert isinstance(job, dict)
    assert job.get("progressPercent") == pytest.approx(55.0, rel=1e-3)


@pytest.mark.asyncio
async def test_publisher_emits_events_channel() -> None:
    moonraker = FakeMoonrakerClient({"result": {}})
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    mqtt.messages.clear()

    # Manually queue an event to ensure the publisher forwards orchestrator events.
    publisher._orchestrator.events.record_command_state(
        command_id="cmd-123",
        command_type="sensors:set-rate",
        state="completed",
        session_id="history-1",
    )

    await moonraker.emit({"result": {"status": {}}})
    await asyncio.sleep(0.05)
    await publisher.stop()

    events_messages = mqtt.by_topic().get("owl/printers/device-123/events")
    assert events_messages, "Expected events payload"
    last_event_message = events_messages[-1]
    assert last_event_message["qos"] == 2
    document = _decode(last_event_message)
    assert document["kind"] == "full"
    assert document["$v"] == 1
    events_body = document.get("payload")
    assert isinstance(events_body, dict)
    items = events_body.get("items")
    assert isinstance(items, list) and items, "Expected contract events"
    entry = items[0]
    assert entry.get("eventName") == "system:command-state"
    data = entry.get("data")
    assert isinstance(data, dict)
    assert data.get("state") == "completed"


@pytest.mark.asyncio
async def test_subscription_skips_excluded_objects() -> None:
    moonraker = FakeMoonrakerClient({"result": {}})
    mqtt = FakeMQTTClient()
    config = build_config()
    config.telemetry.exclude_fields = list(DEFAULT_TELEMETRY_EXCLUDE_FIELDS)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    await publisher.stop()

    expected_objects = build_subscription_manifest(
        DEFAULT_TELEMETRY_FIELDS, DEFAULT_TELEMETRY_EXCLUDE_FIELDS
    )

    assert moonraker.subscription_objects == expected_objects


@pytest.mark.asyncio
async def test_subscription_handles_attribute_selection() -> None:
    moonraker = FakeMoonrakerClient({"result": {}})
    mqtt = FakeMQTTClient()
    config = build_config(
        include_fields=[
            "toolhead.position",
            "toolhead.velocity",
            "virtual_sdcard",
        ]
    )
    config.telemetry.exclude_fields = []

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    await publisher.stop()

    assert moonraker.subscription_objects == {
        "fan": ["speed"],  # Part cooling fan always subscribed
        "toolhead": ["position", "velocity"],
        "virtual_sdcard": None,
    }


def test_state_store_marks_klippy_shutdown() -> None:
    store = MoonrakerStateStore()

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "webhooks": {"state": "ready"},
                    "print_stats": {"state": "standby", "message": ""},
                    "printer": {"state": "ready", "is_shutdown": False},
                }
            ],
        }
    )

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_klippy_disconnected",
            "params": [{"message": "USB cable removed"}],
        }
    )

    snapshot = store.as_dict()
    assert snapshot.get("webhooks", {}).get("state") == "shutdown"
    assert snapshot.get("webhooks", {}).get("state_message") == "USB cable removed"
    assert snapshot.get("print_stats", {}).get("state") == "error"
    assert snapshot.get("print_stats", {}).get("message") == "USB cable removed"
    assert snapshot.get("printer", {}).get("is_shutdown") is True


def test_state_store_marks_klippy_ready_after_shutdown() -> None:
    """Test that klippy ready clears shutdown but does NOT reset print_stats.

    After klippy ready, print_stats retains its state from the shutdown phase.
    The TelemetryPublisher is responsible for querying Moonraker for the actual
    print_stats state (ADR-0003 pattern). This avoids spurious printStarted
    events when recovering from emergency stop.
    """
    store = MoonrakerStateStore()

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_klippy_shutdown",
            "params": [{"message": "Emergency stop"}],
        }
    )

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_klippy_ready",
            "params": None,
        }
    )

    snapshot = store.as_dict()
    # Klippy state is correctly marked as ready
    assert snapshot.get("webhooks", {}).get("state") == "ready"
    assert snapshot.get("printer", {}).get("state") == "ready"
    assert snapshot.get("printer", {}).get("is_shutdown") is False
    # print_stats is NOT reset - it retains the shutdown-phase state.
    # TelemetryPublisher queries Moonraker for actual state on klippy ready.
    assert snapshot.get("print_stats", {}).get("state") == "error"
    assert snapshot.get("print_stats", {}).get("message") == "Emergency stop"


def test_state_store_retains_shutdown_until_ready_signal() -> None:
    """Test that shutdown state is retained until explicit klippy_ready.

    The simplified approach:
    - webhooks.state and printer.is_shutdown track klippy connectivity
    - print_stats reflects actual Moonraker data (no inference/override)
    - Consumers should check printer.is_shutdown to determine if device is usable
    """
    store = MoonrakerStateStore()

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_klippy_shutdown",
            "params": [{"message": "Firmware restart"}],
        }
    )

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_print_stats_update",
            "params": [{"state": "standby", "message": ""}],
        }
    )

    snapshot = store.as_dict()
    # Klippy state correctly reflects shutdown
    assert snapshot.get("webhooks", {}).get("state") == "shutdown"
    assert snapshot.get("printer", {}).get("is_shutdown") is True
    # print_stats reflects actual Moonraker data, no override
    # (consumers check printer.is_shutdown for device usability)
    assert snapshot.get("print_stats", {}).get("state") == "standby"
    assert snapshot.get("print_stats", {}).get("message") == ""

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_klippy_ready",
            "params": None,
        }
    )

    snapshot = store.as_dict()
    assert snapshot.get("webhooks", {}).get("state") == "ready"
    assert snapshot.get("printer", {}).get("is_shutdown") is False
    assert snapshot.get("print_stats", {}).get("state") == "standby"
    assert snapshot.get("print_stats", {}).get("message") == ""


def test_state_store_handles_notify_klippy_state_ready() -> None:
    """Test that notify_klippy_state ready does NOT reset print_stats.

    When klippy becomes ready via notify_klippy_state, we update webhooks and
    printer sections but do NOT reset print_stats. The TelemetryPublisher
    queries Moonraker for actual print_stats state (ADR-0003 pattern).
    """
    store = MoonrakerStateStore()

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_klippy_state",
            "params": ["ready", {"message": "Firmware restart complete"}],
        }
    )

    snapshot = store.as_dict()
    assert snapshot.get("webhooks", {}).get("state") == "ready"
    assert (
        snapshot.get("webhooks", {}).get("state_message") == "Firmware restart complete"
    )
    assert snapshot.get("printer", {}).get("state") == "ready"
    assert snapshot.get("printer", {}).get("is_shutdown") is False
    # print_stats is NOT set - TelemetryPublisher queries for actual state
    assert snapshot.get("print_stats", {}).get("state") is None


def test_state_store_handles_notify_klippy_state_error() -> None:
    store = MoonrakerStateStore()

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_klippy_state",
            "params": {"state": "error", "message": "Emergency stop"},
        }
    )

    snapshot = store.as_dict()
    assert snapshot.get("webhooks", {}).get("state") == "shutdown"
    assert snapshot.get("printer", {}).get("is_shutdown") is True
    assert snapshot.get("print_stats", {}).get("state") == "error"


def test_state_store_export_restore_preserves_shutdown_state() -> None:
    """Test that export/restore preserves klippy shutdown tracking.

    The simplified approach tracks shutdown via printer.is_shutdown,
    not by overriding print_stats.
    """
    store = MoonrakerStateStore()

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_klippy_shutdown",
            "params": [{"message": "Emergency stop"}],
        }
    )

    snapshot = store.export_state()

    recovered = MoonrakerStateStore()
    recovered.restore_state(snapshot)

    recovered.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_print_stats_update",
            "params": [{"state": "standby", "message": ""}],
        }
    )

    state = recovered.as_dict()
    # Shutdown state is preserved via printer.is_shutdown
    assert state.get("printer", {}).get("is_shutdown") is True
    assert state.get("webhooks", {}).get("state") == "shutdown"
    # print_stats reflects actual Moonraker data, no override
    assert state.get("print_stats", {}).get("state") == "standby"
    assert state.get("print_stats", {}).get("message") == ""


# NOTE: test_state_store_prefers_gcode_shutdown_hint was removed.
# We no longer extract shutdown hints from gcode_response - we trust
# explicit klippy notifications directly (moonraker-obico pattern).


def test_state_store_print_state_normalizes_to_lowercase() -> None:
    """Test that print_state property normalizes state to lowercase.
    
    This ensures consistent matching with PRINT_STATE_TRANSITIONS lookups,
    which use lowercase keys like ('standby', 'printing').
    """
    store = MoonrakerStateStore()

    # Test with various case variations that Moonraker might return
    test_cases = [
        ("standby", "standby"),
        ("PRINTING", "printing"),
        ("Paused", "paused"),
        ("Complete", "complete"),
        ("  Cancelled  ", "cancelled"),  # With whitespace
        ("ERROR", "error"),
    ]

    for raw_state, expected in test_cases:
        store.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_status_update",
                "params": [{"print_stats": {"state": raw_state}}],
            }
        )
        assert store.print_state == expected, f"Expected {expected!r} for input {raw_state!r}"

    # Test None handling
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [{"print_stats": {"state": None}}],
        }
    )
    assert store.print_state is None


def test_state_store_handles_notify_klippy_state_mapping_sequence() -> None:
    store = MoonrakerStateStore()

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_klippy_state",
            "params": [
                {"state": "ready", "state_message": "Restart complete"},
                {"message": "Restart complete"},
            ],
        }
    )

    snapshot = store.as_dict()
    assert snapshot.get("webhooks", {}).get("state") == "ready"
    assert snapshot.get("webhooks", {}).get("state_message") == "Restart complete"
    assert snapshot.get("printer", {}).get("state") == "ready"
    assert snapshot.get("printer", {}).get("is_shutdown") is False


def test_state_store_warns_on_excessive_section_count(caplog) -> None:
    """StateStore logs a warning when section count exceeds threshold."""
    import logging
    from moonraker_owl.telemetry.state_store import _SECTION_COUNT_WARNING_THRESHOLD

    store = MoonrakerStateStore()

    # Add sections up to just below threshold — no warning
    with caplog.at_level(logging.WARNING, logger="moonraker_owl.telemetry.state_store"):
        for i in range(_SECTION_COUNT_WARNING_THRESHOLD):
            store.ingest({"result": {"status": {f"sensor_{i}": {"value": i}}}})
        assert "exceeds threshold" not in caplog.text

        # Adding one more section (beyond threshold) triggers the warning
        store.ingest({"result": {"status": {"sensor_overflow": {"value": 0}}}})
        assert "exceeds threshold" in caplog.text


@pytest.mark.asyncio
async def test_subscription_normalizes_field_names() -> None:
    moonraker = FakeMoonrakerClient({"result": {}})
    mqtt = FakeMQTTClient()
    config = build_config(
        include_fields=[
            '"print_stats"',
            " 'toolhead.position' ",
            ' "temperature_sensor ambient" ',
        ]
    )
    config.telemetry.exclude_fields = [' "moonraker_stats" ']

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    await publisher.stop()

    assert moonraker.subscription_objects == {
        "fan": ["speed"],  # Part cooling fan always subscribed
        "print_stats": None,
        "temperature_sensor ambient": ["temperature"],  # Sensors only have temperature
        "toolhead": ["position"],
    }


@pytest.mark.asyncio
async def test_polling_fetches_unsubscribed_objects() -> None:
    initial_state = {"result": {"status": {}}}
    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(include_fields=["print_stats"])

    poll_spec = PollSpec(
        name="test-poll",
        fields=("temperature_sensor ambient",),
        interval_seconds=0.05,
        initial_delay_seconds=0.0,
    )

    publisher = TelemetryPublisher(
        config,
        moonraker,
        mqtt,
        poll_specs=(poll_spec,),
    )

    await publisher.start()

    moonraker.update_state(
        {
            "result": {
                "status": {
                    "temperature_sensor ambient": {"temperature": 27.3},
                }
            }
        }
    )

    await asyncio.sleep(0.1)

    topics = mqtt.by_topic()
    assert topics, f"Expected sensors replay topics, found: {topics}"

    polled_objects = next(
        (
            entry
            for entry in reversed(moonraker.query_log)
            if isinstance(entry, dict) and "temperature_sensor ambient" in entry
        ),
        None,
    )
    assert polled_objects is not None, "Expected poller to query ambient sensor"

    snapshot = publisher._orchestrator.store.get("temperature_sensor ambient")
    assert snapshot is not None
    assert snapshot.data.get("temperature") == 27.3


@pytest.mark.asyncio
async def test_heater_merge_forces_telemetry_publish() -> None:
    initial_state = {
        "result": {
            "status": {
                "extruder": {"temperature": 41.0, "target": 0.0},
                "heater_bed": {"temperature": 39.0, "target": 0.0},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    mqtt.messages.clear()
    await asyncio.sleep(0.15)

    moonraker.update_state(
        {
            "result": {
                "status": {
                    "extruder": {"temperature": 72.5, "target": 100.0},
                    "heater_bed": {"temperature": 39.0, "target": 0.0},
                }
            }
        }
    )

    await moonraker.emit(
        {
            "method": "notify_status_update",
            "params": [
                {
                    "extruder": {"temperature": 72.5},
                    "heater_bed": {"temperature": 39.0},
                }
            ],
        }
    )

    await asyncio.sleep(0.1)
    await publisher.stop()

    sensors_messages = mqtt.by_topic().get("owl/printers/device-123/sensors")
    assert sensors_messages, "Expected sensors publish after heater ramp"
    assert len(sensors_messages) == 1

    document = _decode(sensors_messages[0])
    assert document.get("$seq", 0) > 1

    sensors_body = document.get("payload")
    assert isinstance(sensors_body, dict)
    sensors = sensors_body.get("sensors")
    assert isinstance(sensors, list)
    extruder_sensor = next(
        sensor for sensor in sensors if sensor.get("channel") == "extruder"
    )
    assert extruder_sensor.get("value") == pytest.approx(72.0, rel=1e-3)
    assert extruder_sensor.get("target") == pytest.approx(0.0, abs=1e-6)


@pytest.mark.asyncio
async def test_publish_system_status_publishes_error_snapshot() -> None:
    """Test that publish_system_status sends an error status snapshot."""
    initial_state = {
        "result": {
            "status": {
                "print_stats": {
                    "state": "standby",
                    "message": "",
                }
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config()

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    mqtt.messages.clear()

    await publisher.publish_system_status(
        printer_state="error", message="Emergency stop"
    )

    await asyncio.sleep(0.05)
    await publisher.stop()

    status_messages = [
        message for message in mqtt.messages if message["topic"].endswith("/status")
    ]

    assert status_messages, "Expected status publication"
    error_message = status_messages[-1]
    assert error_message["retain"] is False
    document = _decode(error_message)
    status = document.get("payload")
    assert isinstance(status, dict)
    assert status["lifecycle"]["phase"] == "Error"
    assert status["lifecycle"].get("reason") == "Emergency stop"


def test_telemetry_configuration_requires_device_id():
    raw = {"cloud": {}}

    config = OwlConfig(
        cloud=CloudConfig(),
        moonraker=MoonrakerConfig(),
        telemetry=TelemetryConfig(),
        telemetry_cadence=TelemetryCadenceConfig(),
        commands=CommandConfig(),
        logging=LoggingConfig(),
        resilience=ResilienceConfig(),
        compression=CompressionConfig(),
        camera=CameraConfig(),
        metadata=MetadataConfig(),
        raw=raw,
        path=Path("moonraker-owl.toml"),
    )

    with pytest.raises(TelemetryConfigurationError):
        TelemetryPublisher(
            config, FakeMoonrakerClient({}), FakeMQTTClient(), poll_specs=()
        )


@pytest.mark.asyncio
async def test_enqueue_counts_dropped_snapshots_when_saturated() -> None:
    moonraker = FakeMoonrakerClient({})
    mqtt = FakeMQTTClient()
    config = build_config()

    publisher = TelemetryPublisher(
        config, moonraker, mqtt, poll_specs=(), queue_size=2
    )
    # Worker is not started, so the queue stays saturated and sheds load.
    for i in range(5):
        await publisher._enqueue({"result": {"status": {"n": i}}})

    stats = publisher.queue_stats()
    assert stats["maxsize"] == 2
    assert stats["depth"] == 2
    assert stats["dropped_total"] == 3


def test_telemetry_configuration_requires_device_id_v2():
    """Test that TelemetryPublisher raises error when device_id is missing."""
    raw = {"cloud": {}}
    # No device_id set

    config = OwlConfig(
        cloud=CloudConfig(),
        moonraker=MoonrakerConfig(),
        telemetry=TelemetryConfig(),
        telemetry_cadence=TelemetryCadenceConfig(),
        commands=CommandConfig(),
        logging=LoggingConfig(),
        resilience=ResilienceConfig(),
        compression=CompressionConfig(),
        camera=CameraConfig(),
        metadata=MetadataConfig(),
        raw=raw,
        path=Path("moonraker-owl.toml"),
    )

    with pytest.raises(TelemetryConfigurationError, match="Device ID is required"):
        TelemetryPublisher(
            config, FakeMoonrakerClient({}), FakeMQTTClient(), poll_specs=()
        )


@pytest.mark.asyncio
async def test_heater_subscriptions_include_temperature_and_target_fields() -> None:
    """Test that heater objects are subscribed with explicit temperature and target fields."""
    moonraker = FakeMoonrakerClient({"result": {}})
    mqtt = FakeMQTTClient()
    config = build_config(
        include_fields=[
            "extruder",
            "heater_bed",
            "temperature_sensor ambient",
        ]
    )
    config.telemetry.exclude_fields = []

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    await publisher.stop()

    # Verify heater objects are subscribed with temperature and target fields
    # Temperature sensors only subscribe to temperature (no target to set)
    assert moonraker.subscription_objects == {
        "extruder": ["temperature", "target"],
        "fan": ["speed"],  # Part cooling fan always subscribed
        "heater_bed": ["temperature", "target"],
        "temperature_sensor ambient": ["temperature"],  # Sensors only have temperature
    }


@pytest.mark.asyncio
async def test_temperature_target_preserved_across_updates() -> None:
    """Test that target temperature is preserved when omitted in subsequent updates."""
    initial_state = {
        "result": {
            "status": {
                "extruder": {
                    "temperature": 25.0,
                    "target": 210.0,
                },
                "heater_bed": {
                    "temperature": 22.0,
                    "target": 60.0,
                },
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1, include_fields=["extruder", "heater_bed"])

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    # Initial message should have both temperature and target
    mqtt.messages.clear()
    await asyncio.sleep(0.15)

    # Emit update with only temperature (target omitted, simulating Moonraker behavior)
    await moonraker.emit(
        {
            "method": "notify_status_update",
            "params": [
                {
                    "extruder": {
                        "temperature": 196.3,  # floors to 196
                        # target intentionally omitted
                    },
                    "heater_bed": {
                        "temperature": 58.9,  # floors to 58
                        # target intentionally omitted
                    },
                }
            ],
        }
    )

    await asyncio.sleep(0.05)
    await publisher.stop()

    # Verify the target was preserved
    sensors_messages = mqtt.by_topic().get("owl/printers/device-123/sensors")
    assert sensors_messages, "Expected sensors updates"

    document = _decode(sensors_messages[-1])
    sensors_body = document.get("payload")
    assert isinstance(sensors_body, dict)
    sensors = sensors_body.get("sensors")
    assert isinstance(sensors, list) and sensors

    def _find(channel: str) -> Dict[str, Any]:
        for sensor in sensors:
            if sensor.get("channel") == channel:
                return sensor
        raise AssertionError(f"Missing sensor {channel}")

    extruder_sensor = _find("extruder")
    assert extruder_sensor.get("value") == pytest.approx(196.0, rel=1e-3)  # 196.3 floors to 196
    assert extruder_sensor.get("target") == pytest.approx(210.0, rel=1e-3)

    bed_sensor = _find("heater_bed")
    assert bed_sensor.get("value") == pytest.approx(58.0, rel=1e-3)  # 58.9 floors to 58
    assert bed_sensor.get("target") == pytest.approx(60.0, rel=1e-3)


@pytest.mark.asyncio
async def test_fan_sensor_emits_speed_as_percent() -> None:
    """Test that fan sensor emits speed as percentage (0-100) not raw value (0.0-1.0)."""
    initial_state = {
        "result": {
            "status": {
                "extruder": {
                    "temperature": 200.0,
                    "target": 200.0,
                },
                "fan": {
                    "speed": 0.75,  # 75% fan speed
                },
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1, include_fields=["extruder", "fan"])

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    await publisher.stop()

    sensors_messages = mqtt.by_topic().get("owl/printers/device-123/sensors")
    assert sensors_messages, "Expected sensors updates"

    document = _decode(sensors_messages[-1])
    sensors_body = document.get("payload")
    assert isinstance(sensors_body, dict)
    sensors = sensors_body.get("sensors")
    assert isinstance(sensors, list) and sensors

    # Find the fan sensor
    fan_sensor = None
    for sensor in sensors:
        if sensor.get("channel") == "fan":
            fan_sensor = sensor
            break

    assert fan_sensor is not None, "Expected fan sensor"
    assert fan_sensor.get("type") == "fan"
    assert fan_sensor.get("unit") == "percent"
    assert fan_sensor.get("value") == pytest.approx(75.0, rel=1e-3)  # 0.75 * 100 = 75%
    assert fan_sensor.get("sourceObject") == "fan"
    assert "target" not in fan_sensor  # Fans don't have target
    assert "canSetTarget" not in fan_sensor  # Derived from type, not sent explicitly


@pytest.mark.asyncio
async def test_fractional_temperature_changes_dont_emit_after_floor_rounding() -> None:
    initial_state = {
        "result": {
            "status": {
                "extruder": {
                    "temperature": 195.0,
                    "target": 200.0,
                }
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1, include_fields=["extruder"])

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    mqtt.messages.clear()
    await asyncio.sleep(0.15)

    await moonraker.emit(
        {
            "method": "notify_status_update",
            "params": [
                {
                    "extruder": {
                        "temperature": 195.4,
                    }
                }
            ],
        }
    )

    await asyncio.sleep(0.1)

    first_messages = mqtt.by_topic().get("owl/printers/device-123/sensors")
    assert not first_messages, "Expected fractional change to be suppressed by rounding"

    await moonraker.emit(
        {
            "method": "notify_status_update",
            "params": [
                {
                    "extruder": {
                        "temperature": 196.2,
                    }
                }
            ],
        }
    )

    await asyncio.sleep(0.1)
    await publisher.stop()

    sensors_messages = mqtt.by_topic().get("owl/printers/device-123/sensors")
    assert sensors_messages, "Expected integer-scale change to publish sensors"

    document = _decode(sensors_messages[-1])
    sensors_body = document.get("payload")
    assert isinstance(sensors_body, dict)
    sensors = sensors_body.get("sensors")
    assert isinstance(sensors, list)
    extruder_sensor = next(
        sensor for sensor in sensors if sensor.get("channel") == "extruder"
    )
    assert extruder_sensor.get("value") == pytest.approx(196.0, rel=1e-3)


@pytest.mark.asyncio
async def test_idle_cadence_flushes_latest_payload() -> None:
    initial_state = {
        "result": {
            "status": {
                "extruder": {
                    "temperature": 40.0,
                    "target": 60.0,
                }
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=2.0, include_fields=["extruder"])

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)
    mqtt.messages.clear()

    await moonraker.emit(
        {
            "method": "notify_status_update",
            "params": [
                {
                    "extruder": {
                        "temperature": 50.0,
                    }
                }
            ],
        }
    )

    await asyncio.sleep(0.1)

    await moonraker.emit(
        {
            "method": "notify_status_update",
            "params": [
                {
                    "extruder": {
                        "temperature": 60.0,
                    }
                }
            ],
        }
    )

    await asyncio.sleep(2.5)
    await publisher.stop()

    sensors_messages = mqtt.by_topic().get("owl/printers/device-123/sensors")
    assert sensors_messages, "Expected deferred payload to flush"

    document = _decode(sensors_messages[-1])
    sensors_body = document.get("payload")
    assert isinstance(sensors_body, dict)
    sensors = sensors_body.get("sensors")
    assert isinstance(sensors, list)

    extruder_sensor = next(
        sensor for sensor in sensors if sensor.get("channel") == "extruder"
    )
    assert extruder_sensor.get("value") == pytest.approx(60.0, rel=1e-3)


@pytest.mark.asyncio
async def test_restart_fetches_fresh_status_state() -> None:
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    initial_messages = mqtt.by_topic().get("owl/printers/device-123/status")
    assert initial_messages, "Expected initial status publish"

    await publisher.stop()
    mqtt.messages.clear()

    moonraker.update_state(_load_sample("moonraker-sample-complete.json"))

    await publisher.start()
    await asyncio.sleep(0.05)

    loop = asyncio.get_running_loop()
    deadline = loop.time() + 0.3
    latest_status: Optional[str] = None

    while loop.time() < deadline:
        resumed_messages = mqtt.by_topic().get("owl/printers/device-123/status") or []
        if resumed_messages:
            last_message = _decode(resumed_messages[-1])
            status_body = last_message.get("payload")
            if isinstance(status_body, dict):
                latest_status = status_body["lifecycle"]["phase"]
                if latest_status == "Completed":
                    break
        await asyncio.sleep(0.01)

    assert (
        latest_status == "Completed"
    ), f"Expected status Completed but saw {latest_status!r}"

    resumed_messages = mqtt.by_topic().get("owl/printers/device-123/status") or []
    assert resumed_messages, "Expected status publish after restart"
    # Agent no longer uses retained messages, all messages are retain=false
    assert all(not message["retain"] for message in resumed_messages)

    await publisher.stop()


@pytest.mark.asyncio
async def test_start_recovers_after_loop_termination() -> None:
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    assert publisher._worker is not None  # type: ignore[attr-defined]
    publisher._worker.cancel()  # type: ignore[attr-defined]
    with suppress(asyncio.CancelledError):
        await publisher._worker  # type: ignore[attr-defined]

    await publisher.start()
    await asyncio.sleep(0.05)

    status_messages = mqtt.by_topic().get("owl/printers/device-123/status")
    assert status_messages, "Expected status publish after recovering start"

    await publisher.stop()


@pytest.mark.asyncio
async def test_restart_emits_current_sensors_after_start() -> None:
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    initial_messages = mqtt.by_topic().get("owl/printers/device-123/sensors")
    assert initial_messages, "Expected sensors publish on first start"
    initial_payload = _decode(initial_messages[-1])
    initial_sensors = initial_payload.get("payload", {})
    initial_extruder = next(
        (
            sensor
            for sensor in initial_sensors.get("sensors", [])
            if sensor.get("channel") == "extruder"
        ),
        None,
    )
    assert initial_extruder is not None
    assert initial_extruder.get("target") == pytest.approx(255.0, rel=1e-3)

    await publisher.stop()
    mqtt.messages.clear()
    moonraker.update_state(_load_sample("moonraker-sample-complete.json"))

    await publisher.start()
    await asyncio.sleep(0.05)
    assert publisher._worker is not None
    assert not publisher._worker.done()

    loop = asyncio.get_running_loop()
    deadline = loop.time() + 1.5
    extruder_sensor = None

    while loop.time() < deadline:
        replay_messages = mqtt.by_topic().get("owl/printers/device-123/sensors") or []
        if replay_messages:
            latest_payload = _decode(replay_messages[-1])
            sensors_body = latest_payload.get("payload", {})
            sensors = sensors_body.get("sensors", [])
            candidate = next(
                (sensor for sensor in sensors if sensor.get("channel") == "extruder"),
                None,
            )
            if candidate is not None:
                extruder_sensor = candidate
                target = extruder_sensor.get("target")
                if target is not None and abs(target - 0.0) <= 1e-6:
                    break
        await asyncio.sleep(0.01)

    assert extruder_sensor is not None, "Expected extruder sensor sensors after restart"
    assert extruder_sensor.get("target") == pytest.approx(0.0, abs=1e-6)
    assert extruder_sensor.get("value") == pytest.approx(45.04, rel=1e-3)


@pytest.mark.asyncio
async def test_restart_replays_full_status_when_state_unchanged() -> None:
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    await publisher.stop()
    mqtt.messages.clear()

    await publisher.start()
    await asyncio.sleep(0.05)

    topics = mqtt.by_topic()
    status_messages = topics.get("owl/printers/device-123/status")
    sensors_messages = topics.get("owl/printers/device-123/sensors")

    assert status_messages, "Expected status publish after restart"
    assert sensors_messages, "Expected sensors publish after restart"

    status_document = _decode(status_messages[-1])
    sensors_document = _decode(sensors_messages[-1])

    assert status_document.get("kind") == "full"
    assert sensors_document.get("kind") == "full"
    assert isinstance(status_document.get("payload"), dict)
    assert isinstance(sensors_document.get("payload"), dict)

    assert not publisher._force_full_channels_after_reset  # type: ignore[attr-defined]

    await publisher.stop()


@pytest.mark.asyncio
async def test_publish_system_status_emits_error_snapshot() -> None:
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    mqtt.messages.clear()

    await publisher.publish_system_status(
        printer_state="error",
        message="Moonraker unavailable",
    )

    status_messages = mqtt.by_topic().get("owl/printers/device-123/status")
    assert status_messages, "Expected status publish for system status"

    snapshot = json.loads(status_messages[-1]["payload"].decode("utf-8"))
    status_body = snapshot.get("payload")
    assert status_body is not None
    assert status_body["lifecycle"]["phase"] == "Error"
    assert status_body["lifecycle"].get("reason") == "Moonraker unavailable"
    assert status_messages[-1]["retain"] is False

    await publisher.stop()


@pytest.mark.asyncio
async def test_status_listener_not_invoked_for_system_status() -> None:
    """Status listeners must NOT receive fabricated system-status payloads.

    publish_system_status bypasses the ingest pipeline: the synthetic error
    state is not real printer data, so feeding it to listeners would re-enter
    the failure detector (app._handle_telemetry_status_update) with fabricated
    input. Previously the fabricated payload went through _process_payload and
    listeners were invoked — a self-referential feedback loop.
    """
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()

    captured: list[Dict[str, Any]] = []

    def _listener(payload: Dict[str, Any]) -> None:
        captured.append(payload)

    publisher.register_status_listener(_listener)
    captured.clear()

    await publisher.publish_system_status(
        printer_state="error",
        message="Moonraker unavailable",
    )

    assert not captured, "Fabricated system status must not reach status listeners"

    await publisher.stop()


def test_watch_window_expiration_reverts_to_idle_rate() -> None:
    request_at = datetime(2025, 10, 10, 16, 42, 3, tzinfo=timezone.utc)

    moonraker = FakeMoonrakerClient({"result": {"status": {}}})
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    expires_at = publisher.apply_sensors_rate(
        mode="watch",
        interval_seconds=0.5,
        duration_seconds=90,
        requested_at=request_at,
    )

    assert publisher._current_mode == "watch"
    assert expires_at == request_at + timedelta(seconds=90)

    publisher._maybe_expire_watch_window(now=expires_at + timedelta(seconds=1))

    assert publisher._current_mode == "idle"
    assert publisher._watch_window_expires is None
    schedule = publisher._cadence_controller.get_schedule("sensors")  # type: ignore[attr-defined]
    assert schedule.interval == pytest.approx(
        publisher._idle_interval,
        rel=1e-6,
    )
    assert schedule.forced_interval == pytest.approx(
        publisher._idle_interval,
        rel=1e-6,
    )


def test_forced_interval_tracks_watch_mode() -> None:
    moonraker = FakeMoonrakerClient({"result": {"status": {}}})
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    idle_interval = publisher._idle_interval
    schedule = publisher._cadence_controller.get_schedule("sensors")  # type: ignore[attr-defined]
    assert schedule.interval == pytest.approx(idle_interval, rel=1e-6)
    assert schedule.forced_interval == pytest.approx(idle_interval, rel=1e-6)

    watch_expires = publisher.apply_sensors_rate(
        mode="watch",
        interval_seconds=1.0,
        duration_seconds=120,
        requested_at=datetime.now(timezone.utc),
    )
    assert watch_expires is not None

    watch_schedule = publisher._cadence_controller.get_schedule("sensors")  # type: ignore[attr-defined]
    assert watch_schedule.interval == pytest.approx(1.0, rel=1e-6)
    assert watch_schedule.forced_interval == pytest.approx(1.0, rel=1e-6)

    publisher.apply_sensors_rate(
        mode="idle",
        interval_seconds=idle_interval,
        duration_seconds=None,
        requested_at=datetime.now(timezone.utc),
    )

    reverted_schedule = publisher._cadence_controller.get_schedule("sensors")  # type: ignore[attr-defined]
    assert reverted_schedule.interval == pytest.approx(idle_interval, rel=1e-6)
    assert reverted_schedule.forced_interval == pytest.approx(idle_interval, rel=1e-6)


def test_reset_runtime_state_does_not_replay_previous_notification() -> None:
    publisher = TelemetryPublisher(build_config(), FakeMoonrakerClient({}), FakeMQTTClient())
    publisher._last_payload_snapshot = {"method": "notify_history_changed", "params": []}
    publisher._reset_runtime_state()
    assert publisher._last_payload_snapshot is None
    assert publisher._force_full_channels_after_reset == {"status", "sensors"}


def test_reset_runtime_state_preserves_print_state_when_requested() -> None:
    """Test that preserve_print_state=True retains StateStore across reset.
    
    This is critical for token renewal reconnections: we don't want to
    emit spurious print:started events when the print is still in progress.
    """
    moonraker = FakeMoonrakerClient({"result": {"status": {}}})
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    # Simulate an active print - set up state store with printing state
    printing_payload = {
        "result": {
            "status": {
                "print_stats": {
                    "state": "printing",
                    "filename": "test.gcode",
                },
            }
        }
    }
    publisher._orchestrator.store.ingest(printing_payload)
    
    # Verify initial state
    assert publisher._orchestrator.store.print_state == "printing"
    assert publisher._orchestrator.store.print_filename == "test.gcode"

    # Reset WITH preserve_print_state=True (simulating token renewal)
    publisher._reset_runtime_state(preserve_print_state=True)

    # State should be preserved
    assert publisher._orchestrator.store.print_state == "printing"
    assert publisher._orchestrator.store.print_filename == "test.gcode"

    # CRITICAL: Orchestrator tracking state must also be preserved to prevent
    # spurious print:started events when the same print_state is re-ingested
    assert publisher._orchestrator._last_print_state == "printing"
    assert publisher._orchestrator._last_filename == "test.gcode"


def test_reset_runtime_state_clears_print_state_by_default() -> None:
    """Test that default reset clears StateStore (existing behavior)."""
    moonraker = FakeMoonrakerClient({"result": {"status": {}}})
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    # Simulate an active print
    printing_payload = {
        "result": {
            "status": {
                "print_stats": {
                    "state": "printing",
                    "filename": "test.gcode",
                },
            }
        }
    }
    publisher._orchestrator.store.ingest(printing_payload)
    
    # Verify initial state
    assert publisher._orchestrator.store.print_state == "printing"

    # Reset WITHOUT preserve_print_state (default behavior)
    publisher._reset_runtime_state(preserve_print_state=False)

    # State should be cleared
    assert publisher._orchestrator.store.print_state is None


def test_preserve_print_state_prevents_spurious_print_started_event() -> None:
    """Test that no spurious print:started event is emitted after token renewal.
    
    This is a regression test for the bug where token renewal during a print
    would cause a new print:started event because the orchestrator's tracking
    state was reset even though the StateStore was preserved.
    
    The fix ensures that when preserve_print_state=True, the orchestrator's
    _last_print_state is initialized from the restored StateStore, preventing
    the (None -> printing) transition that would emit a spurious event.
    """
    moonraker = FakeMoonrakerClient({"result": {"status": {}}})
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    # 1. Start a print - this should emit one print:started event
    start_payload = {
        "result": {
            "status": {
                "print_stats": {
                    "state": "printing",
                    "filename": "test.gcode",
                },
            }
        }
    }
    publisher._orchestrator.ingest(start_payload)
    
    # Harvest the initial print:started event
    initial_events = publisher._orchestrator.events.harvest()
    started_events = [e for e in initial_events if e.event_name.value == "print:started"]
    assert len(started_events) == 1, "Expected exactly one print:started event"

    # 2. Simulate token renewal while printing
    publisher._reset_runtime_state(preserve_print_state=True)

    # 3. Re-ingest the same printing state (simulating _prime_initial_state)
    # This should NOT emit another print:started event
    publisher._orchestrator.ingest(start_payload)

    # Check for spurious events
    post_renewal_events = publisher._orchestrator.events.harvest()
    spurious_started = [e for e in post_renewal_events if e.event_name.value == "print:started"]
    assert len(spurious_started) == 0, (
        f"Spurious print:started event after token renewal! "
        f"_last_print_state={publisher._orchestrator._last_print_state}"
    )


@pytest.mark.asyncio
async def test_resubscribe_triggered_after_klippy_ready() -> None:
    initial_state = {
        "result": {
            "status": {
                "printer": {"state": "shutdown"},
                "print_stats": {"state": "error", "message": "Restarting"},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    await moonraker.emit({"method": "notify_klippy_ready", "params": None})
    await asyncio.sleep(0.1)

    assert (
        moonraker.resubscribe_calls >= 1
    ), "Expected Moonraker resubscribe after Klippy ready notification"

    await publisher.stop()


@pytest.mark.asyncio
async def test_resubscribe_triggered_after_notify_klippy_state_ready() -> None:
    initial_state = {
        "result": {
            "status": {
                "printer": {"state": "startup"},
                "print_stats": {"state": "startup"},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    await moonraker.emit(
        {
            "method": "notify_klippy_state",
            "params": [{"state": "ready"}],
        }
    )
    await asyncio.sleep(0.1)

    first_calls = moonraker.resubscribe_calls
    assert first_calls >= 1, "Expected resubscribe after notify_klippy_state ready"

    await moonraker.emit(
        {
            "method": "notify_klippy_state",
            "params": {"state": "ready"},
        }
    )
    await asyncio.sleep(0.05)

    assert (
        moonraker.resubscribe_calls == first_calls
    ), "Duplicate ready notifications should not reschedule resubscribe"

    await publisher.stop()


@pytest.mark.asyncio
async def test_resubscribe_rediscovers_sensors_after_klippy_ready() -> None:
    """Sensor re-discovery runs during resubscribe so new sensors appear after
    a Klippy firmware restart."""
    initial_state = {
        "result": {
            "status": {
                "printer": {"state": "shutdown"},
                "print_stats": {"state": "error", "message": "Firmware restart"},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(
        sensors_interval_seconds=30.0,
        sensor_allowlist=["temperature_sensor chamber"],
        max_custom_sensors=1,
    )

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    # Simulate Klippy coming back with new sensors available
    moonraker.set_available_heaters(["extruder"], ["temperature_sensor chamber"])

    await moonraker.emit({"method": "notify_klippy_ready", "params": None})
    await asyncio.sleep(0.2)

    # The newly discovered sensor should appear in subscription objects
    assert moonraker.subscription_objects is not None
    assert "temperature_sensor chamber" in moonraker.subscription_objects

    await publisher.stop()


@pytest.mark.asyncio
async def test_resubscribe_removes_stale_sensors_after_klippy_ready() -> None:
    """Sensors no longer reported by Moonraker are cleaned from subscriptions
    after a Klippy firmware restart, preventing stale subscription accumulation."""
    initial_state = {
        "result": {
            "status": {
                "printer": {"state": "shutdown"},
                "print_stats": {"state": "error", "message": "Firmware restart"},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(
        sensors_interval_seconds=30.0,
        sensor_allowlist=["temperature_sensor chamber"],
        max_custom_sensors=1,
    )

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    # First discovery: extruder + chamber sensor
    moonraker.set_available_heaters(
        ["extruder"], ["temperature_sensor chamber"]
    )
    await publisher.start()
    await asyncio.sleep(0.1)

    assert moonraker.subscription_objects is not None
    assert "temperature_sensor chamber" in moonraker.subscription_objects

    # Simulate hardware removal: chamber sensor no longer reported
    moonraker.set_available_heaters(["extruder"], [])

    await moonraker.emit({"method": "notify_klippy_ready", "params": None})
    await asyncio.sleep(0.2)

    # Stale sensor should be removed from subscriptions
    assert "temperature_sensor chamber" not in moonraker.subscription_objects
    # Core sensor should still be present
    assert "extruder" in moonraker.subscription_objects

    await publisher.stop()


@pytest.mark.asyncio
async def test_status_channel_forced_after_klippy_ready() -> None:
    """Status channel should be force-published after klippy ready.

    This ensures the UI updates from 'Offline' to operational state immediately
    without waiting for cadence controller throttle to expire.
    """
    initial_state = {
        "result": {
            "status": {
                "webhooks": {"state": "shutdown"},
                "printer": {"state": "shutdown", "is_shutdown": True},
                "print_stats": {"state": "error", "message": "Emergency stop"},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    # Use slow rate to ensure force is needed
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    # Clear initial messages
    mqtt.messages.clear()

    # Update state to ready (Moonraker returns standby for print_stats after recovery)
    ready_state = {
        "result": {
            "status": {
                "webhooks": {"state": "ready"},
                "printer": {"state": "ready", "is_shutdown": False},
                "print_stats": {"state": "standby"},
            }
        }
    }
    moonraker.update_state(ready_state)

    # Emit klippy ready notification
    await moonraker.emit({"method": "notify_klippy_ready", "params": None})
    await asyncio.sleep(0.15)  # Wait for resubscribe and prime_initial_state

    # Find status channel messages
    status_messages = [
        msg for msg in mqtt.messages if "/status" in msg["topic"]
    ]

    # Should have at least one status message after klippy ready
    assert len(status_messages) >= 1, (
        f"Expected at least 1 status message after klippy ready, "
        f"got {len(status_messages)}. All messages: {[m['topic'] for m in mqtt.messages]}"
    )

    # The status message should reflect operational state (Idle, not Error)
    last_status_msg = status_messages[-1]
    last_status = json.loads(last_status_msg["payload"])
    status_body = last_status.get("payload", {})
    printer_status = status_body.get("lifecycle", {}).get("phase", "")
    
    # After klippy ready with print_stats.state=standby, printerStatus should be "Idle"
    # (not "Error" which was the previous state)
    assert printer_status.lower() in {"idle", "ready"}, (
        f"Expected printerStatus='Idle' or 'Ready' after klippy recovery, got '{printer_status}'"
    )
    
    # Verify isShutdown flag is cleared
    lifecycle = status_body.get("lifecycle", {})
    assert lifecycle.get("isShutdown") is False, (
        f"Expected isShutdown=False after recovery, got {lifecycle.get('isShutdown')}"
    )

    await publisher.stop()


@pytest.mark.asyncio
async def test_watch_cadence_enforces_max_rate() -> None:
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.1)

    publisher.apply_sensors_rate(
        mode="watch",
        interval_seconds=1.0,
        duration_seconds=None,
        requested_at=datetime.now(timezone.utc),
    )

    mqtt.messages.clear()

    await moonraker.emit(
        {
            "method": "notify_status_update",
            "params": [
                {
                    "extruder": {"temperature": 205.0, "target": 210.0},
                }
            ],
        }
    )
    await asyncio.sleep(0.05)

    await moonraker.emit(
        {
            "method": "notify_status_update",
            "params": [
                {
                    "extruder": {"temperature": 206.0, "target": 210.0},
                }
            ],
        }
    )
    await asyncio.sleep(0.2)

    sensors_topic = "owl/printers/device-123/sensors"
    early_messages = mqtt.by_topic().get(sensors_topic, [])
    assert (
        len(early_messages) <= 1
    ), "Sensors should respect the 1 Hz cadence and avoid bursts"

    await asyncio.sleep(1.0)

    later_messages = mqtt.by_topic().get(sensors_topic, [])
    assert (
        len(later_messages) >= 2
    ), "Sensors should continue publishing after the cadence interval"

    await publisher.stop()


def test_rate_request_reapplied_after_reset() -> None:
    request_at = datetime(2025, 10, 10, 16, 42, 3, tzinfo=timezone.utc)
    moonraker = FakeMoonrakerClient({"result": {"status": {}}})
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    expires_at = publisher.apply_sensors_rate(
        mode="watch",
        interval_seconds=0.5,
        duration_seconds=120,
        requested_at=request_at,
    )

    assert expires_at == request_at + timedelta(seconds=120)

    # Simulate that some of the watch window elapsed during downtime.
    fake_now = request_at + timedelta(seconds=30)

    # Reset cadence back to idle to mirror _reset_runtime_state side effects.
    publisher._current_mode = "idle"
    publisher._sensors_interval = publisher._idle_interval
    publisher._watch_window_expires = None
    publisher._refresh_channel_schedules()

    publisher._reapply_rate_request(now=fake_now)

    expected_interval = max(0.1, 0.5)
    remaining_window = fake_now + timedelta(seconds=90)

    assert publisher._current_mode == "watch"
    schedule = publisher._cadence_controller.get_schedule("sensors")  # type: ignore[attr-defined]
    assert schedule.interval == pytest.approx(
        expected_interval,
        rel=1e-6,
    )
    assert publisher._watch_window_expires == remaining_window

    active_request = publisher._active_rate_request
    assert active_request is not None
    assert active_request.mode == "watch"
    assert active_request.interval_seconds == pytest.approx(0.5)
    assert active_request.duration_seconds == 90
    assert active_request.requested_at == fake_now
    assert active_request.expires_at == remaining_window


def test_forced_publish_respects_one_hz_cap() -> None:
    moonraker = FakeMoonrakerClient({"result": {"status": {}}})
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    publisher._current_mode = "watch"
    force_interval = publisher._watch_interval or 1.0
    if force_interval <= 0:
        force_interval = 1.0
    publisher._sensors_interval = force_interval
    publisher._sensors_force_publish_seconds = max(300.0, force_interval * 5)
    publisher._refresh_channel_schedules()

    controller = publisher._cadence_controller  # type: ignore[attrdefined]
    state = controller._state["sensors"]  # type: ignore[attrdefined]
    state.last_publish = 100.0
    payload = {"sensors": []}

    controller._monotonic = lambda: 100.2  # type: ignore[attr-defined]
    decision = controller.evaluate(
        "sensors",
        payload,
        explicit_force=True,
        respect_cadence=True,
        allow_force_publish=True,
    )

    assert decision.should_publish is False
    assert decision.delay_seconds is not None
    assert decision.delay_seconds == pytest.approx(force_interval - 0.2)

    controller._monotonic = lambda: 100.2 + force_interval  # type: ignore[attr-defined]
    decision = controller.evaluate(
        "sensors",
        payload,
        explicit_force=True,
        respect_cadence=True,
        allow_force_publish=True,
    )

    assert decision.should_publish is True
    assert decision.delay_seconds is None

    controller._monotonic = time.monotonic  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_notify_status_update_does_not_trigger_query():
    """Verify that heater updates rely solely on WebSocket notifications."""
    # Initial state with both temperature and target
    initial_state = {
        "result": {
            "status": {
                "extruder": {"temperature": 40.0, "target": 40.0},
                "heater_bed": {"temperature": 25.0, "target": 0.0},
            }
        }
    }

    # Create a fake client that can track queries
    class QueryTrackingFakeClient(FakeMoonrakerClient):
        def __init__(self, initial_state):
            super().__init__(initial_state)
            self.query_count = 0
            # State that will be returned by subsequent queries
            self.current_state = initial_state

        async def fetch_printer_state(self, objects=None, timeout=5.0):
            self.query_count += 1
            self.last_query_objects = objects
            self.query_log.append(objects)
            return self.current_state

    moonraker = QueryTrackingFakeClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config()

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())
    await publisher.start()
    await asyncio.sleep(0.1)

    # Clear initial messages
    mqtt.messages.clear()
    await asyncio.sleep(0.15)
    initial_query_count = moonraker.query_count
    initial_query_objects = moonraker.last_query_objects

    # Simulate user setting target to 50°C in Mainsail
    # Moonraker sends notify_status_update WITHOUT target field (the bug we're fixing)
    moonraker.current_state = {
        "result": {
            "status": {
                "extruder": {"temperature": 40.1, "target": 50.0},  # Target changed!
                "heater_bed": {"temperature": 25.0, "target": 0.0},
            }
        }
    }

    await moonraker.emit(
        {
            "method": "notify_status_update",
            "params": [
                {
                    "extruder": {
                        "temperature": 40.1,
                        # NOTE: target field is MISSING (Moonraker's field omission)
                    }
                }
            ],
        }
    )

    await asyncio.sleep(0.5)

    # Verify that no HTTP query was executed
    assert (
        moonraker.query_count == initial_query_count
    ), "Expected no HTTP query when processing notify_status_update"
    assert moonraker.last_query_objects == initial_query_objects

    # No new sensors publish is expected when the contract does not change
    assert (
        mqtt.by_topic().get("owl/printers/device-123/sensors") is None
    ), "Expected no sensors publish for unchanged contract"

    await publisher.stop()


@pytest.mark.asyncio
async def test_status_listener_handles_future_return() -> None:
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()

    loop = asyncio.get_running_loop()
    observed: list[Dict[str, Any]] = []

    def _listener(payload: Dict[str, Any]) -> asyncio.Future[Dict[str, Any]]:
        fut: asyncio.Future[Dict[str, Any]] = loop.create_future()

        def _complete() -> None:
            if not fut.done():
                fut.set_result(payload)

        fut.add_done_callback(lambda result: observed.append(result.result()))
        loop.call_soon(_complete)
        return fut

    publisher.register_status_listener(_listener)

    # Drive a real status update through the ingest pipeline (fabricated
    # system-status payloads deliberately bypass listeners).
    await moonraker.emit(
        {"result": {"status": {"webhooks": {"state": "error"}}}}
    )

    await asyncio.sleep(0.05)

    assert observed, "Expected future-based listener to complete"

    def _is_error(entry: Dict[str, Any]) -> bool:
        status = entry.get("result", {}).get("status", {})
        return status.get("webhooks", {}).get("state") == "error"

    assert any(_is_error(entry) for entry in observed), "Expected error snapshot"

    await publisher.stop()


@pytest.mark.asyncio
async def test_status_recovery_retained_after_error_snapshot() -> None:
    sample = _load_sample("moonraker-sample-printing.json")

    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()
    await asyncio.sleep(0.05)

    status_topic = "owl/printers/device-123/status"

    await publisher.publish_system_status(
        printer_state="error",
        message="Moonraker unavailable",
    )

    status_messages = mqtt.by_topic().get(status_topic)
    assert status_messages, "Expected status publish for error snapshot"
    assert status_messages[-1]["retain"] is False
    mqtt.messages.clear()

    await moonraker.emit(sample)
    await asyncio.sleep(0.05)

    recovery_messages = mqtt.by_topic().get(status_topic)
    assert recovery_messages, "Expected status after recovery"
    assert recovery_messages[-1]["retain"] is False
    snapshot = json.loads(recovery_messages[-1]["payload"].decode("utf-8"))
    assert snapshot.get("payload", {}).get("lifecycle", {}).get("phase") != "Error"

    await publisher.stop()


@pytest.mark.asyncio
async def test_status_listener_receives_aggregated_status_updates() -> None:
    initial_state = {
        "result": {
            "status": {
                "printer": {"state": "ready"},
                "webhooks": {"state": "ready"},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=30.0)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    await publisher.start()

    captured: list[Dict[str, Any]] = []

    def _listener(snapshot: Dict[str, Any]) -> None:
        captured.append(snapshot)

    publisher.register_status_listener(_listener)

    await moonraker.emit(  # simulate Moonraker notify_status_update payload
        {
            "method": "notify_status_update",
            "params": [
                {
                    "webhooks": {"state": "shutdown"},
                    "print_stats": {"state": "error", "message": "Emergency"},
                }
            ],
        }
    )

    await asyncio.sleep(0.05)

    assert captured, "Expected status listener to receive aggregated snapshot"
    latest = captured[-1]
    status = latest.get("result", {}).get("status", {})
    assert status.get("webhooks", {}).get("state") == "shutdown"
    assert status.get("print_stats", {}).get("message") == "Emergency"

    await publisher.stop()


@pytest.mark.asyncio
async def test_raw_payload_excluded_by_default():
    """Verify that raw Moonraker payload is excluded by default to save bandwidth."""
    initial_state = {
        "result": {
            "status": {
                "extruder": {"temperature": 25.0, "target": 0.0},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config()  # Default: include_raw_payload=False

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())
    await publisher.start()
    await asyncio.sleep(0.2)

    # Verify messages were published
    sensors_messages = mqtt.by_topic().get("owl/printers/device-123/sensors")
    assert sensors_messages, "Expected sensors messages"

    # Check that raw field is NOT present
    document = _decode(sensors_messages[-1])
    assert (
        "raw" not in document
    ), "Raw field should be excluded by default to save bandwidth (~450 bytes)"

    # Verify normalized data is still present
    assert "deviceId" in document, "Expected device metadata"
    assert document.get("$origin") == EXPECTED_ORIGIN
    sensors_body = document.get("payload")
    assert isinstance(sensors_body, dict)
    sensors = sensors_body.get("sensors")
    assert isinstance(sensors, list)
    assert any(sensor.get("channel") == "extruder" for sensor in sensors)

    await publisher.stop()


@pytest.mark.asyncio
async def test_raw_payload_included_when_configured():
    """Verify that raw Moonraker payload is included when explicitly configured."""
    initial_state = {
        "result": {
            "status": {
                "extruder": {"temperature": 25.0, "target": 0.0},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(include_raw_payload=True)  # Explicitly enable

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())
    await publisher.start()
    await asyncio.sleep(0.2)

    # Verify messages were published
    sensors_messages = mqtt.by_topic().get("owl/printers/device-123/sensors")
    assert sensors_messages, "Expected sensors messages"

    # Check that raw field IS present
    document = _decode(sensors_messages[-1])
    assert "raw" in document, "Raw field should be included when configured"
    assert isinstance(document["raw"], str), "Raw field should be a JSON string"

    # Verify normalized data is also present
    assert document.get("$origin") == EXPECTED_ORIGIN
    sensors_body = document.get("payload")
    assert isinstance(sensors_body, dict)
    sensors = sensors_body.get("sensors")
    assert isinstance(sensors, list) and sensors
    assert any(sensor.get("channel") == "extruder" for sensor in sensors)

    await publisher.stop()


@pytest.mark.asyncio
async def test_query_print_stats_on_job_start_adr0003():
    """Verify that print_stats is queried when notify_history_changed with action:added arrives.

    This tests the ADR-0003 query-on-notification pattern for print_stats.
    Moonraker's WebSocket optimization may omit print_stats.state from notify_status_update,
    so we must query via HTTP when a job starts to capture the full state.
    """
    initial_state = {
        "result": {
            "status": {
                "extruder": {"temperature": 200.0, "target": 200.0},
                "print_stats": {"state": "printing", "filename": "test.gcode"},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())
    await publisher.start()
    await asyncio.sleep(0.05)

    # Clear initial query log
    moonraker.query_log.clear()

    # Simulate notify_history_changed with action:added (job start)
    job_start_notification = {
        "method": "notify_history_changed",
        "params": [
            {
                "action": "added",
                "job": {
                    "job_id": "000123",
                    "filename": "test.gcode",
                    "status": "in_progress",
                },
            }
        ],
    }

    await moonraker.emit(job_start_notification)
    await asyncio.sleep(0.1)

    # Verify that print_stats was queried via HTTP (ADR-0003 pattern)
    print_stats_queries = [
        q for q in moonraker.query_log if q and "print_stats" in q
    ]
    assert print_stats_queries, (
        "Expected HTTP query for print_stats on job start (ADR-0003 pattern). "
        f"Query log: {moonraker.query_log}"
    )

    await publisher.stop()


@pytest.mark.asyncio
async def test_query_print_stats_on_job_finished():
    """Verify that print_stats is queried for finished jobs (Mainsail-aligned).
    
    Per ADR-0003 and Mainsail alignment: query print_stats on BOTH action:added
    and action:finished to ensure terminal states are captured, since Moonraker
    may not push the final print_stats.state via notify_status_update.
    """
    initial_state = {
        "result": {
            "status": {
                "extruder": {"temperature": 200.0, "target": 0.0},
                "print_stats": {"state": "printing", "filename": "test.gcode"},
            }
        }
    }

    moonraker = FakeMoonrakerClient(initial_state)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())
    await publisher.start()
    await asyncio.sleep(0.05)

    # Clear initial query log
    moonraker.query_log.clear()

    # Simulate notify_history_changed with action:finished (job complete)
    job_finished_notification = {
        "method": "notify_history_changed",
        "params": [
            {
                "action": "finished",
                "job": {
                    "job_id": "000123",
                    "filename": "test.gcode",
                    "status": "completed",
                },
            }
        ],
    }

    await moonraker.emit(job_finished_notification)
    await asyncio.sleep(0.1)

    # Verify that print_stats WAS queried (Mainsail-aligned: query on all history events)
    print_stats_queries = [
        q for q in moonraker.query_log if q and "print_stats" in q
    ]
    assert print_stats_queries, (
        "Expected HTTP query for print_stats on job finish (Mainsail-aligned). "
        f"Query log: {moonraker.query_log}"
    )

    await publisher.stop()


def test_status_payload_includes_moonraker_job_id() -> None:
    """Test that job payload includes moonrakerJobId field for backend matching.

    The moonrakerJobId (raw value like "0003BB") allows NexusService to match
    thumbnail updates using the same ID stored in the PrintJob database record,
    without requiring Agent-side mapping of cloud PrintJobIds.
    """
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()

    observed_at = datetime.now(timezone.utc)

    # Simulate a printing state with job_id from print_stats
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {
                        "state": "printing",
                        "filename": "benchy.gcode",
                        "info": {"total_layer": 100, "current_layer": 50},
                    },
                    "virtual_sdcard": {"is_active": True, "progress": 0.5},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )

    # Simulate history event with job_id
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_history_changed",
            "params": [
                {
                    "action": "added",
                    "job": {
                        "job_id": "0003BB",
                        "filename": "benchy.gcode",
                        "status": "in_progress",
                    },
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)

    assert status is not None
    job = status.get("job")
    assert job is not None, "Expected job payload when printing"

    # Verify moonrakerJobId is included with raw value (no prefix)
    assert job.get("moonrakerJobId") == "0003BB", (
        f"Expected moonrakerJobId to be '0003BB', but got '{job.get('moonrakerJobId')}'"
    )

    # sessionId should have the prefix
    session_id = job.get("sessionId")
    assert session_id is not None
    assert "0003BB" in session_id, "sessionId should contain the job ID"


def test_status_payload_job_id_equals_session_id() -> None:
    """Test that job payload uses sessionId (jobId was removed in envelope refactor).

    Backend matching should use moonrakerJobId instead.
    """
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()

    observed_at = datetime.now(timezone.utc)

    # Simulate a printing state
    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {
                        "state": "printing",
                        "filename": "test.gcode",
                    },
                    "virtual_sdcard": {"is_active": True, "progress": 0.5},
                    "idle_timeout": {"state": "Printing"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)

    assert status is not None
    job = status.get("job")
    assert job is not None, "Expected job payload when printing"

    # sessionId should be present; jobId was removed in the envelope refactor
    assert job.get("sessionId") is not None, "Expected sessionId in job payload"
    assert "jobId" not in job, "jobId was removed in the envelope refactor"


def test_status_payload_includes_print_parameters() -> None:
    """StatusSelector includes printParameters from gcode_move data."""
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()

    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "standby"},
                    "idle_timeout": {"state": "Idle"},
                    "gcode_move": {
                        "speed_factor": 1.5,
                        "extrude_factor": 0.98,
                        "homing_origin": [0.0, 0.0, -0.15, 0.0],
                    },
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)

    assert status is not None
    pp = status.get("printParameters")
    assert pp is not None, "Expected printParameters in status payload"
    assert pp["speedPercent"] == 150
    assert pp["flowPercent"] == 98
    assert pp["zOffsetMm"] == -0.15


def test_status_payload_print_parameters_absent_without_gcode_move() -> None:
    """printParameters is absent when gcode_move data is not available."""
    store = MoonrakerStateStore()
    tracker = PrintSessionTracker()
    heater = HeaterMonitor()
    selector = StatusSelector()

    observed_at = datetime.now(timezone.utc)

    store.ingest(
        {
            "jsonrpc": "2.0",
            "method": "notify_status_update",
            "params": [
                {
                    "print_stats": {"state": "standby"},
                    "idle_timeout": {"state": "Idle"},
                }
            ],
        }
    )
    heater.refresh(store)

    session = tracker.compute(store)
    status = selector.build(store, session, heater, observed_at)

    assert status is not None
    assert "printParameters" not in status


def test_sensors_output_pin_includes_pwm_flag() -> None:
    """Output pin sensor payload includes pwm: true when configured as PWM."""
    store = MoonrakerStateStore()
    sensor_filter = SensorFilter(
        allowlist=["output_pin caselight", "output_pin relay"],
        max_custom_sensors=10,
        max_sensor_count=20,
    )
    selector = SensorsSelector(sensor_filter=sensor_filter)

    selector.update_pin_pwm_config({
        "output_pin caselight": True,
        "output_pin relay": False,
    })

    observed_at = datetime.now(timezone.utc)

    store.ingest({
        "result": {
            "status": {
                "output_pin caselight": {"value": 0.75},
                "output_pin relay": {"value": 1.0},
            }
        }
    })

    payload = selector.build(
        store,
        mode="idle",
        interval_seconds=30.0,
        watch_window_expires=None,
        observed_at=observed_at,
        force_emit=True,
    )

    assert payload is not None
    sensors = payload["sensors"]
    assert len(sensors) == 2

    by_channel = {s["channel"]: s for s in sensors}

    caselight = by_channel["output_pin caselight"]
    assert caselight["type"] == "outputPin"
    assert caselight["pwm"] is True
    assert caselight["value"] == pytest.approx(75.0, rel=1e-3)

    relay = by_channel["output_pin relay"]
    assert relay["type"] == "outputPin"
    assert relay["pwm"] is False
    assert relay["value"] == pytest.approx(100.0, rel=1e-3)


def test_sensors_heater_includes_per_tool_is_heating() -> None:
    """Heater sensors carry a per-tool isHeating flag; read-only sensors do not (G8)."""
    store = MoonrakerStateStore()
    sensor_filter = SensorFilter(
        allowlist=["temperature_sensor chamber"],
        max_custom_sensors=10,
        max_sensor_count=20,
    )
    selector = SensorsSelector(sensor_filter=sensor_filter)
    observed_at = datetime.now(timezone.utc)

    store.ingest({
        "result": {
            "status": {
                "extruder": {"temperature": 100.0, "target": 200.0},
                "extruder1": {"temperature": 199.5, "target": 200.0},
                "heater_bed": {"temperature": 25.0, "target": 0.0},
                "temperature_sensor chamber": {"temperature": 30.0},
            }
        }
    })

    payload = selector.build(
        store,
        mode="idle",
        interval_seconds=30.0,
        watch_window_expires=None,
        observed_at=observed_at,
        force_emit=True,
    )

    assert payload is not None
    by_source = {s["sourceObject"]: s for s in payload["sensors"]}

    # Actively warming toward a real target -> heating.
    assert by_source["extruder"]["isHeating"] is True
    # Within 5C of target -> settled, not heating.
    assert by_source["extruder1"]["isHeating"] is False
    # Target at/below 40C (off) -> not heating.
    assert by_source["heater_bed"]["isHeating"] is False
    # Read-only temperature sensors carry no heating flag.
    assert "isHeating" not in by_source["temperature_sensor chamber"]


def test_sensors_output_pin_defaults_pwm_false() -> None:
    """Output pin sensor defaults to pwm: false when no config is set."""
    store = MoonrakerStateStore()
    sensor_filter = SensorFilter(
        allowlist=["output_pin my_pin"],
        max_custom_sensors=10,
        max_sensor_count=20,
    )
    selector = SensorsSelector(sensor_filter=sensor_filter)
    # No update_pin_pwm_config call

    observed_at = datetime.now(timezone.utc)

    store.ingest({
        "result": {
            "status": {
                "output_pin my_pin": {"value": 0.5},
            }
        }
    })

    payload = selector.build(
        store,
        mode="idle",
        interval_seconds=30.0,
        watch_window_expires=None,
        observed_at=observed_at,
        force_emit=True,
    )

    assert payload is not None
    sensors = payload["sensors"]
    assert len(sensors) == 1
    assert sensors[0]["pwm"] is False


# ── discover_moonraker_sensors / fetch_output_pin_pwm_config tests ──


from moonraker_owl.telemetry.moonraker_bridge import (  # noqa: E402
    discover_moonraker_sensors,
    fetch_output_pin_pwm_config,
    is_discoverable_object,
)


def test_discover_non_thermal_devices_from_registered_objects() -> None:
    """discover_moonraker_sensors should add LEDs, output_pins, fans, filament
    sensors from the registered objects list when the filter allows them."""
    source = FakeMoonrakerClient(initial_state={})
    sensor_filter = SensorFilter(
        allowlist=[
            "extruder", "heater_bed",
            "neopixel bed_leds", "output_pin caselight",
            "fan_generic nevermore", "filament_switch_sensor fila",
            "heater_fan hotend_fan",
        ],
        max_custom_sensors=20,
        max_sensor_count=30,
    )

    heater_info = {
        "available_heaters": ["extruder", "heater_bed"],
        "available_sensors": ["extruder", "heater_bed"],
    }
    registered = [
        "extruder", "heater_bed", "fan",
        "neopixel bed_leds", "output_pin caselight",
        "fan_generic nevermore", "filament_switch_sensor fila",
        "heater_fan hotend_fan",
        "gcode_move", "toolhead",  # non-sensor objects that should be ignored
    ]

    current_objects: dict = {}
    discover_moonraker_sensors(
        source, heater_info, current_objects, sensor_filter,
        registered_objects=registered,
    )

    # fan is always added
    assert "fan" in current_objects
    # heaters
    assert "extruder" in current_objects
    assert current_objects["extruder"] == ["temperature", "target"]
    # Non-thermal devices added
    assert "neopixel bed_leds" in current_objects
    assert current_objects["neopixel bed_leds"] == ["color_data"]
    assert "output_pin caselight" in current_objects
    assert current_objects["output_pin caselight"] == ["value"]
    assert "fan_generic nevermore" in current_objects
    assert current_objects["fan_generic nevermore"] == ["speed"]
    assert "filament_switch_sensor fila" in current_objects
    assert current_objects["filament_switch_sensor fila"] == ["filament_detected", "enabled"]
    assert "heater_fan hotend_fan" in current_objects
    assert current_objects["heater_fan hotend_fan"] == ["speed"]
    # Non-sensor objects should NOT be subscribed
    assert "gcode_move" not in current_objects
    assert "toolhead" not in current_objects


def test_discover_sensors_skips_hidden_objects() -> None:
    """Objects with underscore-prefixed instance names should be skipped."""
    source = FakeMoonrakerClient(initial_state={})
    sensor_filter = SensorFilter(
        allowlist=["output_pin _internal"],
        max_custom_sensors=20,
        max_sensor_count=30,
    )

    current_objects: dict = {}
    discover_moonraker_sensors(
        source,
        {"available_heaters": [], "available_sensors": []},
        current_objects,
        sensor_filter,
        registered_objects=["output_pin _internal"],
    )

    # "fan" always added, but hidden object should be skipped
    assert "output_pin _internal" not in current_objects


def test_discover_sensors_filter_blocks_non_allowed() -> None:
    """Sensors not in the allowlist should not be added."""
    source = FakeMoonrakerClient(initial_state={})
    sensor_filter = SensorFilter(
        allowlist=["extruder", "heater_bed"],
        max_custom_sensors=0,
        max_sensor_count=6,
    )

    current_objects: dict = {}
    discover_moonraker_sensors(
        source,
        {"available_heaters": ["extruder"], "available_sensors": ["extruder"]},
        current_objects,
        sensor_filter,
        registered_objects=["neopixel bed_leds", "output_pin caselight"],
    )

    assert "neopixel bed_leds" not in current_objects
    assert "output_pin caselight" not in current_objects


def test_discover_sensors_removes_stale_objects() -> None:
    """Sensors no longer reported by Moonraker should be removed."""
    source = FakeMoonrakerClient(initial_state={})
    sensor_filter = SensorFilter(
        allowlist=["extruder", "heater_bed", "output_pin old_pin"],
        max_custom_sensors=10,
        max_sensor_count=20,
    )

    current_objects: dict = {
        "fan": ["speed"],
        "extruder": ["temperature", "target"],
        "output_pin old_pin": ["value"],  # will become stale
    }
    discover_moonraker_sensors(
        source,
        {"available_heaters": ["extruder"], "available_sensors": ["extruder"]},
        current_objects,
        sensor_filter,
        registered_objects=["extruder", "fan"],  # old_pin no longer reported
    )

    assert "output_pin old_pin" not in current_objects
    assert "extruder" in current_objects
    assert "fan" in current_objects


def test_is_discoverable_detects_all_types() -> None:
    """is_discoverable_object should recognize all sensor types."""
    assert is_discoverable_object("fan")
    assert is_discoverable_object("extruder")
    assert is_discoverable_object("heater_bed")
    assert is_discoverable_object("neopixel bed_leds")
    assert is_discoverable_object("dotstar tool_leds")
    assert is_discoverable_object("led strips")
    assert is_discoverable_object("output_pin caselight")
    assert is_discoverable_object("fan_generic nevermore")
    assert is_discoverable_object("heater_fan hotend")
    assert is_discoverable_object("controller_fan psu")
    assert is_discoverable_object("filament_switch_sensor fila")
    assert is_discoverable_object("filament_motion_sensor motion")
    # Non-sensor
    assert not is_discoverable_object("gcode_move")
    assert not is_discoverable_object("toolhead")
    assert not is_discoverable_object("display")


@pytest.mark.asyncio
async def test_fetch_output_pin_pwm_config() -> None:
    """fetch_output_pin_pwm_config should read PWM capability from configfile."""
    source = FakeMoonrakerClient(initial_state={
        "result": {
            "status": {
                "configfile": {
                    "settings": {
                        "output_pin caselight": {"pwm": True, "value": 0},
                        "output_pin relay": {"value": 0},  # no pwm key → defaults False
                    }
                }
            }
        }
    })

    result = await fetch_output_pin_pwm_config(
        source, ["output_pin caselight", "output_pin relay"]
    )

    assert result["output_pin caselight"] is True
    assert result["output_pin relay"] is False


@pytest.mark.asyncio
async def test_fetch_output_pin_pwm_config_empty_list() -> None:
    """Empty pin list returns empty dict."""
    source = FakeMoonrakerClient(initial_state={})
    result = await fetch_output_pin_pwm_config(source, [])
    assert result == {}


@pytest.mark.asyncio
async def test_discover_and_subscribe_auto_resubscribes_on_change() -> None:
    """Newly-discovered sensors trigger an automatic WebSocket resubscribe (P1-13)."""
    sample = _load_sample("moonraker-sample-printing.json")
    moonraker = FakeMoonrakerClient(sample)
    # Advertise a brand-new heater so discovery adds an object.
    moonraker.set_available_heaters(["heater_bed", "extruder1"], [])
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    changed = await publisher._discover_and_subscribe_sensors()

    assert changed is True
    assert moonraker.resubscribe_calls >= 1


@pytest.mark.asyncio
async def test_discover_and_subscribe_no_resubscribe_when_unchanged() -> None:
    """No resubscribe churn when discovery finds nothing new (P1-13)."""
    sample = _load_sample("moonraker-sample-printing.json")
    moonraker = FakeMoonrakerClient(sample)
    moonraker.set_available_heaters([], [])
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    # First call establishes the baseline; second call must be a no-op.
    await publisher._discover_and_subscribe_sensors()
    before = moonraker.resubscribe_calls
    changed = await publisher._discover_and_subscribe_sensors()

    assert changed is False
    assert moonraker.resubscribe_calls == before


@pytest.mark.asyncio
async def test_start_is_idempotent_under_concurrent_calls(monkeypatch) -> None:
    """Concurrent start() calls must create exactly one worker task."""
    sample = _load_sample("moonraker-sample-printing.json")
    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    run_count = 0
    original_run = TelemetryPublisher._run

    async def counting_run(self):
        nonlocal run_count
        run_count += 1
        await original_run(self)

    monkeypatch.setattr(TelemetryPublisher, "_run", counting_run)

    await asyncio.gather(publisher.start(), publisher.start())
    try:
        assert run_count == 1
        worker = publisher._worker
        assert worker is not None and not worker.done()

        # A sequential start() while already running is also a no-op.
        await publisher.start()
        assert run_count == 1
        assert publisher._worker is worker
    finally:
        await publisher.stop()


@pytest.mark.asyncio
async def test_stop_cancels_tracked_background_tasks(monkeypatch) -> None:
    """Fire-and-forget tasks are strongly referenced and cancelled on stop()."""
    sample = _load_sample("moonraker-sample-printing.json")
    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())
    await publisher.start()

    block = asyncio.Event()

    async def blocking_discovery() -> bool:
        await block.wait()
        return False  # pragma: no cover - cancelled before returning

    monkeypatch.setattr(
        publisher, "_discover_and_subscribe_sensors", blocking_discovery
    )
    publisher._schedule_sensor_rediscovery()
    await asyncio.sleep(0)

    tasks = set(publisher._background_tasks)
    assert len(tasks) == 1

    await publisher.stop()

    assert all(task.cancelled() for task in tasks)
    assert not publisher._background_tasks


@pytest.mark.asyncio
async def test_background_tasks_discarded_after_completion() -> None:
    """Completed fire-and-forget tasks are dropped from the tracking set."""
    sample = _load_sample("moonraker-sample-printing.json")
    moonraker = FakeMoonrakerClient(sample)
    mqtt = FakeMQTTClient()
    config = build_config(sensors_interval_seconds=0.1)

    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    publisher._schedule_listener_awaitable(asyncio.sleep(0))
    assert len(publisher._background_tasks) == 1

    await asyncio.sleep(0.01)
    assert not publisher._background_tasks


@pytest.mark.asyncio
async def test_history_notification_includes_queried_statistics_atomically() -> None:
    """A single observation must carry final stats and history identity."""
    moonraker = FakeMoonrakerClient({"result": {"status": {}}})
    mqtt = FakeMQTTClient()
    config = build_config()
    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    history_payload = {
        "jsonrpc": "2.0",
        "method": "notify_history_changed",
        "params": [{
            "action": "finished",
            "job": {"job_id": "0000ABCD", "filename": "job.gcode", "status": "completed"},
        }],
    }
    queried_snapshot = {"result": {"status": {"print_stats": {"state": "complete"}}}}

    async def _fetch(objects: Any = None, timeout: float = 5.0) -> Dict[str, Any]:
        return queried_snapshot

    moonraker.fetch_printer_state = _fetch  # type: ignore[method-assign]

    await publisher._handle_moonraker_update(history_payload)

    assert list(publisher._queue) == [{**queried_snapshot, **history_payload}]


@pytest.mark.asyncio
async def test_history_notification_survives_callback_cancellation() -> None:
    """Cancel path: if the callback is cancelled mid-query (dispatcher
    timeout on a slow Moonraker), the raw notification must STILL be
    enqueued via the finally — the job_status terminal signal is never lost
    (2026-10 audit)."""
    moonraker = FakeMoonrakerClient({"result": {"status": {}}})
    mqtt = FakeMQTTClient()
    config = build_config()
    publisher = TelemetryPublisher(config, moonraker, mqtt, poll_specs=())

    history_payload = {
        "jsonrpc": "2.0",
        "method": "notify_history_changed",
        "params": [{
            "action": "finished",
            "job": {"job_id": "0000ABCD", "filename": "job.gcode", "status": "completed"},
        }],
    }

    async def _cancelled_fetch(objects: Any = None, timeout: float = 5.0) -> Dict[str, Any]:
        raise asyncio.CancelledError()

    moonraker.fetch_printer_state = _cancelled_fetch  # type: ignore[method-assign]

    with pytest.raises(asyncio.CancelledError):
        await publisher._handle_moonraker_update(history_payload)

    assert list(publisher._queue) == [history_payload]


def test_request_full_snapshot_resets_and_wakes_only_requested_channel() -> None:
    publisher = TelemetryPublisher(build_config(), FakeMoonrakerClient({}), FakeMQTTClient())
    publisher._orchestrator.objects_selector._definitions_sent = True
    publisher._orchestrator.objects_selector._previous_payload = {"current": "old"}
    publisher._orchestrator.status_selector._last_emitted_at = datetime.now(timezone.utc)

    publisher.request_full_snapshot("objects")

    assert publisher._orchestrator.objects_selector._definitions_sent is False
    assert publisher._orchestrator.objects_selector._previous_payload is None
    assert publisher._orchestrator.status_selector._last_emitted_at is not None
    assert publisher._force_full_channels_after_reset == {"objects"}
    assert publisher._event.is_set()

    with pytest.raises(ValueError, match="Unsupported full-snapshot channel"):
        publisher.request_full_snapshot("events")


@pytest.mark.asyncio
async def test_failed_full_snapshot_publish_retries_with_definitions() -> None:
    publisher = TelemetryPublisher(build_config(), FakeMoonrakerClient({}), FakeMQTTClient())
    publisher._bootstrapped = True
    publisher._orchestrator.store.ingest({
        "jsonrpc": "2.0",
        "method": "notify_status_update",
        "params": [{
            "exclude_object": {
                "objects": [{"name": "part", "polygon": [[0, 0], [1, 0], [1, 1]]}],
                "excluded_objects": [],
                "current_object": "part",
            }
        }],
    })
    publisher.request_full_snapshot("objects")
    attempts: list[Dict[str, Any]] = []

    def publish(channel: str, topic: str, envelope: Dict[str, Any], retain: bool) -> bool:
        if channel != "objects":
            return True
        attempts.append(envelope)
        return len(attempts) > 1

    publisher._publish = publish  # type: ignore[method-assign]
    await publisher._process_batch({})

    assert len(attempts) == 1
    assert attempts[0]["kind"] == "full"
    assert "objects" in publisher._force_full_channels_after_reset
    assert publisher._orchestrator.objects_selector._previous_payload is None

    await publisher._process_batch({})

    assert len(attempts) == 2
    assert attempts[1]["kind"] == "full"
    assert attempts[1]["payload"]["definitions"][0]["name"] == "part"
    assert "objects" not in publisher._force_full_channels_after_reset
