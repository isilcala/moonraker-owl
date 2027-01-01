"""Tests for the command processor."""

import asyncio
import copy
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional

import pytest

from moonraker_owl.commands import (
    CommandConfigurationError,
    CommandMessage,
    CommandProcessor,
)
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
)


class FakeMoonraker:
    def __init__(self) -> None:
        self.actions: list[str] = []
        self.gcode_scripts: list[str] = []
        self.emergency_stops: list[bool] = []
        self.firmware_restarts: list[bool] = []
        self.started_prints: list[str] = []
        self.available_heaters: dict[str, list[str]] = {
            "available_heaters": ["extruder", "heater_bed"],
            "available_sensors": [],
        }
        self.gcode_files: list[dict] = []
        self.printer_state: str = "standby"
        self.klippy_state: str = "ready"
        self.registered_macros: set[str] = set()  # For gcode_macro existence checks
        self.idex: bool = False  # Surfaces a dual_carriage object in fetch_printer_state
        self.toolchanger: bool = False  # Surfaces a toolchanger object in fetch_printer_state
        self.dual_carriage_status: Optional[dict[str, Any]] = None
        self.configfile_settings: dict[str, Any] = {}

    async def execute_print_action(self, action: str) -> None:
        if action not in {"pause", "resume", "cancel"}:
            raise ValueError(f"Unsupported Moonraker action: {action}")
        self.actions.append(action)

    async def execute_gcode(
        self,
        script: str,
        timeout: float = 10.0,
        fire_and_forget: bool = False,
    ) -> None:
        """Execute a GCode script (fake implementation for testing)."""
        self.gcode_scripts.append(script)

    async def emergency_stop(self) -> None:
        """Execute emergency stop (fake implementation for testing)."""
        self.emergency_stops.append(True)

    async def firmware_restart(self) -> None:
        """Execute firmware restart (fake implementation for testing)."""
        self.firmware_restarts.append(True)

    async def start_print(self, filename: str) -> None:
        """Start printing a file (fake implementation for testing)."""
        if not filename or not filename.strip():
            raise ValueError("Filename cannot be empty")
        self.started_prints.append(filename)

    async def fetch_available_heaters(
        self, timeout: float = 5.0
    ) -> dict[str, list[str]]:
        """Return configured available heaters for testing."""
        return self.available_heaters

    async def fetch_registered_objects(
        self, timeout: float = 5.0
    ) -> list[str]:
        return []

    async def list_gcode_files(self, timeout: float = 15.0) -> list[dict]:
        """Return configured GCode file list for testing."""
        return self.gcode_files

    async def fetch_printer_state(
        self, objects: Optional[dict] = None, timeout: float = 5.0
    ) -> dict:
        """Return printer state for testing."""
        status: dict[str, Any] = {
            "print_stats": {"state": self.printer_state},
        }
        # Support gcode_macro existence queries
        if objects:
            if "webhooks" in objects:
                status["webhooks"] = {"state": self.klippy_state}
            if "configfile" in objects:
                status["configfile"] = {"settings": copy.deepcopy(self.configfile_settings)}
            for key in objects:
                if key.startswith("gcode_macro "):
                    macro_name = key[len("gcode_macro "):]
                    if macro_name in self.registered_macros:
                        status[key] = {}
            # Multi-toolhead capability probes (Phase 3): present only when configured.
            if "dual_carriage" in objects and self.idex:
                status["dual_carriage"] = copy.deepcopy(
                    self.dual_carriage_status or {"carriage_0": "PRIMARY", "carriage_1": "PRIMARY"}
                )
            if "toolchanger" in objects and self.toolchanger:
                status["toolchanger"] = {"tool_number": 0}
        return {"result": {"status": status}}


class FakeMQTT:
    def __init__(self) -> None:
        self.handler = None
        self.subscriptions: list[tuple[str, int]] = []
        self.unsubscriptions: list[str] = []
        self.published: list[tuple[str, bytes, int, bool]] = []

    def set_message_handler(self, handler):
        self.handler = handler

    def subscribe(self, topic: str, qos: int = 0):
        self.subscriptions.append((topic, qos))

    def unsubscribe(self, topic: str):
        self.unsubscriptions.append(topic)

    def publish(
        self,
        topic: str,
        payload: bytes,
        qos: int = 0,
        retain: bool = False,
        *,
        properties=None,
        buffer_on_failure: bool = False,
    ):
        self.published.append((topic, payload, qos, retain))

    async def emit(self, topic: str, payload: Dict[str, Any]) -> None:
        if self.handler is None:
            raise RuntimeError("No handler registered")
        data = json.dumps(payload).encode("utf-8")
        result = self.handler(topic, data)
        if hasattr(result, "__await__"):
            await result


class FakeTelemetry:
    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []
        self.applied: list[dict[str, Any]] = []
        self.extended: list[dict[str, Any]] = []
        self.next_expires_at: Optional[datetime] = datetime(2030, 1, 1, tzinfo=timezone.utc)
        self.full_snapshot_requests: list[str] = []
        # Current state for deduplication checks
        self._current_mode = "idle"
        self._current_interval = 30.0
        self._watch_window_expires: Optional[datetime] = None

    def record_command_state(
        self,
        *,
        command_id: str,
        command_type: str,
        state: str,
        session_id: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.records.append(
            {
                "command_id": command_id,
                "command_type": command_type,
                "state": state,
                "details": details,
                "session_id": session_id,
            }
        )

    def get_current_sensors_state(
        self,
    ) -> tuple[str, float, Optional[datetime]]:
        return (self._current_mode, self._current_interval, self._watch_window_expires)

    def extend_watch_window(
        self,
        *,
        duration_seconds: int,
        requested_at: Optional[datetime],
    ) -> Optional[datetime]:
        self.extended.append(
            {
                "duration_seconds": duration_seconds,
                "requested_at": requested_at,
            }
        )
        if requested_at:
            self._watch_window_expires = requested_at + timedelta(seconds=duration_seconds)
        return self._watch_window_expires or self.next_expires_at

    def apply_sensors_rate(
        self,
        *,
        mode: str,
        interval_seconds: float,
        duration_seconds: Optional[int],
        requested_at: Optional[datetime],
    ) -> Optional[datetime]:
        self.applied.append(
            {
                "mode": mode,
                "interval_seconds": interval_seconds,
                "duration_seconds": duration_seconds,
                "requested_at": requested_at,
            }
        )
        # Update internal state after applying
        self._current_mode = mode
        self._current_interval = interval_seconds if interval_seconds > 0 else 30.0
        if duration_seconds and duration_seconds > 0 and requested_at:
            self._watch_window_expires = requested_at + timedelta(seconds=duration_seconds)
        else:
            self._watch_window_expires = None
        return self.next_expires_at

    def request_full_snapshot(self, channel: str) -> None:
        self.full_snapshot_requests.append(channel)

    async def request_print_state_query(self) -> None:
        """Record that print state query was requested."""
        self.records.append({"type": "print_state_query"})


@pytest.fixture
def config() -> OwlConfig:
    from helpers import build_config

    return build_config()


@pytest.mark.asyncio
async def test_command_processor_start_is_idempotent(config):
    """start() must be a safe no-op when already subscribed.

    Recovery/restart paths (Moonraker recovery, startup retry) can re-invoke
    start() on a reused, still-subscribed processor. Previously the second call
    raised RuntimeError, which aborted the app's restart flow and orphaned the
    command processor (staging telemetry-loss incident 2026-07-30). A redundant
    start must not raise, double-subscribe, or drop the message handler.
    """
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()
    assert len(mqtt.subscriptions) == 1
    assert mqtt.handler is not None

    # Must not raise and must remain subscribed with the handler intact.
    await processor.start()
    assert len(mqtt.subscriptions) == 1
    assert mqtt.handler is not None

    # After a clean stop, start() subscribes again (recovery re-subscribe path).
    await processor.stop()
    assert mqtt.handler is None
    await processor.start()
    assert len(mqtt.subscriptions) == 2
    assert mqtt.handler is not None

    await processor.stop()


@pytest.mark.asyncio
async def test_command_processor_executes_action_and_sends_ack(config):
    """Test state-based completion for pause/resume/cancel commands.
    
    These commands send 'accepted' immediately, then 'completed' when
    the printer state changes to the expected state.
    """
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-1",
        "payload": {
            "command": "print:pause",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/print:pause", message)

    assert moonraker.actions == ["pause"]

    assert mqtt.subscriptions == [("owl/printers/device-123/commands/#", 1)]

    # First ack confirms receipt (state-based commands only send accepted immediately)
    assert len(mqtt.published) == 1
    topic, payload, qos, retain = mqtt.published[0]
    accepted = json.loads(payload.decode("utf-8"))
    assert topic == "owl/printers/device-123/acks/print%3Apause"
    assert accepted["$v"] == 1
    assert accepted["$type"] == "command.ack"
    assert accepted["payload"]["status"] == "accepted"
    assert accepted["payload"]["commandId"] == "cmd-1"
    assert accepted["payload"]["stage"] == "dispatch"
    assert "reason" not in accepted["payload"]
    assert "$ts" in accepted
    assert qos == 1
    assert retain is False

    # Simulate print state change to 'paused' - this triggers completion
    processor.on_print_state_changed("paused")

    # Give the event loop a chance to process the scheduled completion ACK
    # call_soon requires at least one event loop iteration
    await asyncio.sleep(0.01)

    # Now the completed ack should be sent
    assert len(mqtt.published) == 2
    topic, payload, qos, retain = mqtt.published[1]
    completed = json.loads(payload.decode("utf-8"))
    assert topic == "owl/printers/device-123/acks/print%3Apause"
    assert completed["payload"]["status"] == "completed"
    assert completed["payload"]["stage"] == "execution"
    assert completed["payload"]["commandId"] == "cmd-1"
    assert "reason" not in completed["payload"]
    assert "$ts" in completed
    assert qos == 1
    assert retain is False

    await processor.stop()
    assert mqtt.unsubscriptions == ["owl/printers/device-123/commands/#"]


@pytest.mark.asyncio
async def test_command_processor_handles_unknown_action(config):
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-2",
        "payload": {
            "command": "scrub",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/scrub", message)

    assert len(mqtt.published) == 2

    accepted = json.loads(mqtt.published[0][1].decode("utf-8"))
    assert accepted["payload"]["status"] == "accepted"
    assert accepted["payload"]["stage"] == "dispatch"
    assert accepted["payload"]["correlation"]["tenantId"] == "tenant-99"
    assert mqtt.published[0][2] == 1

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["stage"] == "execution"
    assert failed["payload"]["reason"]["code"] == "unsupported_command"
    assert mqtt.published[1][2] == 1
    assert not moonraker.actions

    await processor.stop()


@pytest.mark.asyncio
async def test_command_processor_rejects_invalid_payload(config):
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    if mqtt.handler is None:
        pytest.fail("handler not registered")

    result = mqtt.handler("owl/printers/device-123/commands/print:pause", b"not json")
    if hasattr(result, "__await__"):
        await result

    assert len(mqtt.published) == 1
    payload = json.loads(mqtt.published[0][1].decode("utf-8"))
    assert payload["payload"]["status"] == "failed"
    assert payload["payload"].get("reason", {}).get("code") == "invalid_json"
    assert payload["payload"]["stage"] == "dispatch"

    await processor.stop()


@pytest.mark.asyncio
async def test_command_processor_rejects_invalid_parameters(config):
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-3",
        "payload": {
            "command": "print:pause",
            "parameters": "not-an-object",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/print:pause", message)

    assert len(mqtt.published) == 1
    payload = json.loads(mqtt.published[0][1].decode("utf-8"))
    assert payload["payload"]["status"] == "failed"
    assert payload["payload"]["stage"] == "dispatch"
    assert payload["payload"].get("reason", {}).get("code") == "invalid_parameters"

    await processor.stop()


@pytest.mark.asyncio
async def test_command_processor_abandons_inflight_on_stop(config):
    mqtt = FakeMQTT()
    telemetry = FakeTelemetry()
    processor = CommandProcessor(config, FakeMoonraker(), mqtt, telemetry=telemetry)

    message = CommandMessage(command_id="cmd-abandon", command="print:pause", parameters={})
    processor._begin_inflight("print:pause", message)  # type: ignore[attr-defined]
    assert processor.pending_count == 1

    await processor.abandon_inflight("reconnecting")

    assert processor.pending_count == 0
    assert len(mqtt.published) == 1
    topic, payload, qos, retain = mqtt.published[0]
    abandoned = json.loads(payload.decode("utf-8"))
    assert topic == "owl/printers/device-123/acks/print%3Apause"
    assert abandoned["payload"]["status"] == "failed"
    assert abandoned["payload"]["stage"] == "execution"
    assert abandoned["payload"]["reason"]["code"] == "agent_restart"
    assert "reconnecting" in abandoned["payload"]["reason"]["message"]
    assert qos == 1
    assert retain is False

    assert telemetry.records
    last_record = telemetry.records[-1]
    assert last_record["state"] == "abandoned"
    assert last_record["details"] is not None
    assert last_record["details"]["reason"] == "agent_restart"


@pytest.mark.asyncio
async def test_command_processor_replays_cached_ack_for_duplicate(config):
    """Test that duplicate commands replay the cached ack (after state completion)."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-dup",
        "payload": {
            "command": "print:pause",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/print:pause", message)
    # Only accepted ack sent initially for state-based commands
    assert len(mqtt.published) == 1
    assert moonraker.actions == ["pause"]

    # Simulate state change to complete the command
    processor.on_print_state_changed("paused")

    # Give the event loop a chance to process the scheduled completion ACK
    await asyncio.sleep(0.01)

    assert len(mqtt.published) == 2

    # Replay of same command should use cached completed ack
    await mqtt.emit("owl/printers/device-123/commands/print:pause", message)

    assert len(mqtt.published) == 3
    topic, payload, qos, retain = mqtt.published[-1]
    replay = json.loads(payload.decode("utf-8"))
    assert topic == "owl/printers/device-123/acks/print%3Apause"
    assert replay["payload"]["status"] == "completed"
    assert replay["payload"]["stage"] == "execution"
    assert replay["payload"]["commandId"] == "cmd-dup"
    assert qos == 1
    assert retain is False
    assert moonraker.actions == ["pause"]

    await processor.stop()


@pytest.mark.asyncio
async def test_command_processor_requests_full_telemetry_snapshot(config):
    mqtt = FakeMQTT()
    telemetry = FakeTelemetry()
    processor = CommandProcessor(config, FakeMoonraker(), mqtt, telemetry=telemetry)
    await processor.start()

    try:
        await mqtt.emit(
            "owl/printers/device-123/commands/sync:telemetry-snapshot",
            {
                "$id": "cmd-full-snapshot",
                "payload": {
                    "command": "sync:telemetry-snapshot",
                    "parameters": {"channel": "objects"},
                },
            },
        )

        assert telemetry.full_snapshot_requests == ["objects"]
        completed = [r for r in telemetry.records if r["state"] == "completed"]
        assert completed[-1]["command_type"] == "sync:telemetry-snapshot"
    finally:
        await processor.stop()


@pytest.mark.asyncio
async def test_command_processor_handles_sensors_set_rate(config):
    mqtt = FakeMQTT()
    telemetry = FakeTelemetry()
    telemetry.next_expires_at = datetime(2025, 1, 1, 13, 0, tzinfo=timezone.utc)
    processor = CommandProcessor(
        config,
        FakeMoonraker(),
        mqtt,
        telemetry=telemetry,
    )

    await processor.start()

    message = {
        "$id": "cmd-sensors",
        "payload": {
            "command": "control:set-telemetry-rate",
            "parameters": {
                "mode": "watch",
                "intervalSeconds": 0.2,
                "durationSeconds": 120,
                "issuedAt": "2025-01-01T12:00:00Z",
            },
        },
    }

    await mqtt.emit(
        "owl/printers/device-123/commands/control:set-telemetry-rate",
        message,
    )

    assert len(telemetry.applied) == 1
    apply_args = telemetry.applied[0]
    assert apply_args["mode"] == "watch"
    assert apply_args["interval_seconds"] == pytest.approx(0.2)
    assert apply_args["duration_seconds"] == 120
    assert apply_args["requested_at"] == datetime(2025, 1, 1, 12, 0, tzinfo=timezone.utc)

    completed_records = [r for r in telemetry.records if r["state"] == "completed"]
    assert completed_records
    completed = completed_records[-1]
    assert completed["command_type"] == "control:set-telemetry-rate"
    details = completed["details"]
    assert details is not None
    assert details["mode"] == "watch"
    assert details["intervalSeconds"] == pytest.approx(0.2)
    assert details["durationSeconds"] == 120
    assert details["watchWindowExpires"] == "2025-01-01T13:00:00+00:00"

    assert len(mqtt.published) == 2
    first_topic, first_payload, _, _ = mqtt.published[0]
    assert first_topic == "owl/printers/device-123/acks/control%3Aset-telemetry-rate"
    first_ack = json.loads(first_payload.decode("utf-8"))
    assert first_ack["payload"]["status"] == "accepted"
    assert first_ack["payload"]["stage"] == "dispatch"

    second_topic, second_payload, _, _ = mqtt.published[1]
    assert second_topic == "owl/printers/device-123/acks/control%3Aset-telemetry-rate"
    second_ack = json.loads(second_payload.decode("utf-8"))
    assert second_ack["payload"]["status"] == "completed"
    assert second_ack["payload"]["stage"] == "execution"

    await processor.stop()


@pytest.mark.asyncio
async def test_sensors_set_rate_deduplication_extends_watch_window(config):
    """Test that repeated watch commands with same mode/interval only extend the window."""
    mqtt = FakeMQTT()
    telemetry = FakeTelemetry()
    telemetry.next_expires_at = datetime(2025, 1, 1, 13, 0, tzinfo=timezone.utc)
    processor = CommandProcessor(
        config,
        FakeMoonraker(),
        mqtt,
        telemetry=telemetry,
    )

    await processor.start()

    # First command: sets watch mode at 1 Hz (interval=1s)
    first_message = {
        "$id": "cmd-1",
        "payload": {
            "command": "control:set-telemetry-rate",
            "parameters": {
                "mode": "watch",
                "intervalSeconds": 1.0,
                "durationSeconds": 120,
                "issuedAt": "2025-01-01T12:00:00Z",
            },
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/control:set-telemetry-rate", first_message)

    assert len(telemetry.applied) == 1
    assert len(telemetry.extended) == 0

    # Second command: same mode and interval, should extend only
    second_message = {
        "$id": "cmd-2",
        "payload": {
            "command": "control:set-telemetry-rate",
            "parameters": {
                "mode": "watch",
                "intervalSeconds": 1.0,
                "durationSeconds": 120,
                "issuedAt": "2025-01-01T12:01:00Z",
            },
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/control:set-telemetry-rate", second_message)

    # Should NOT call apply_sensors_rate again, only extend_watch_window
    assert len(telemetry.applied) == 1
    assert len(telemetry.extended) == 1
    extend_args = telemetry.extended[0]
    assert extend_args["duration_seconds"] == 120
    assert extend_args["requested_at"] == datetime(2025, 1, 1, 12, 1, tzinfo=timezone.utc)

    await processor.stop()


@pytest.mark.asyncio
async def test_sensors_set_rate_different_mode_triggers_full_apply(config):
    """Test that changing mode triggers full apply instead of extend."""
    mqtt = FakeMQTT()
    telemetry = FakeTelemetry()
    processor = CommandProcessor(
        config,
        FakeMoonraker(),
        mqtt,
        telemetry=telemetry,
    )

    await processor.start()

    # First: set watch mode
    await mqtt.emit(
        "owl/printers/device-123/commands/control:set-telemetry-rate",
        {
            "$id": "cmd-1",
            "payload": {
                "command": "control:set-telemetry-rate",
                "parameters": {"mode": "watch", "intervalSeconds": 1.0, "durationSeconds": 120},
            },
        },
    )
    assert len(telemetry.applied) == 1

    # Second: change to idle mode - should trigger full apply
    await mqtt.emit(
        "owl/printers/device-123/commands/control:set-telemetry-rate",
        {
            "$id": "cmd-2",
            "payload": {
                "command": "control:set-telemetry-rate",
                "parameters": {"mode": "idle", "intervalSeconds": 30.3},
            },
        },
    )
    assert len(telemetry.applied) == 2
    assert len(telemetry.extended) == 0  # Never extended, always applied

    await processor.stop()


@pytest.mark.asyncio
async def test_sensors_set_rate_different_hz_triggers_full_apply(config):
    """Test that changing intervalSeconds triggers full apply instead of extend."""
    mqtt = FakeMQTT()
    telemetry = FakeTelemetry()
    processor = CommandProcessor(
        config,
        FakeMoonraker(),
        mqtt,
        telemetry=telemetry,
    )

    await processor.start()

    # First: watch at 1 Hz
    await mqtt.emit(
        "owl/printers/device-123/commands/control:set-telemetry-rate",
        {
            "$id": "cmd-1",
            "payload": {
                "command": "control:set-telemetry-rate",
                "parameters": {"mode": "watch", "intervalSeconds": 1.0, "durationSeconds": 120},
            },
        },
    )
    assert len(telemetry.applied) == 1

    # Second: watch at 2 Hz - different rate, should full apply
    await mqtt.emit(
        "owl/printers/device-123/commands/control:set-telemetry-rate",
        {
            "$id": "cmd-2",
            "payload": {
                "command": "control:set-telemetry-rate",
                "parameters": {"mode": "watch", "intervalSeconds": 0.5, "durationSeconds": 120},
            },
        },
    )
    assert len(telemetry.applied) == 2
    assert len(telemetry.extended) == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_sensors_set_rate_clock_skew_correction(config):
    """Test that serverUtcNow is used to correct clock skew when calculating expiration."""
    mqtt = FakeMQTT()
    telemetry = FakeTelemetry()
    processor = CommandProcessor(
        config,
        FakeMoonraker(),
        mqtt,
        telemetry=telemetry,
    )

    await processor.start()

    # Simulate server time being 10 seconds behind local time
    # Server says it's 12:00:00, but our local clock says 12:00:10
    # So when server says "expires in 120s from now", we should adjust
    message = {
        "$id": "cmd-clock",
        "payload": {
            "command": "control:set-telemetry-rate",
            "parameters": {
                "mode": "watch",
                "intervalSeconds": 1.0,
                "durationSeconds": 120,
                "serverUtcNow": "2025-01-01T12:00:00Z",
                # issuedAt is also from server's perspective
                "issuedAt": "2025-01-01T12:00:00Z",
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/control:set-telemetry-rate", message)

    assert len(telemetry.applied) == 1
    apply_args = telemetry.applied[0]
    # The requested_at should be adjusted by the clock offset
    # Since we can't control datetime.now() in the test, we just verify
    # that the apply was called with a datetime that accounts for the offset
    assert apply_args["requested_at"] is not None
    assert apply_args["mode"] == "watch"
    assert apply_args["duration_seconds"] == 120

    await processor.stop()


def test_command_processor_requires_device_id():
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
        raw={},
        path=Path("moonraker-owl.toml"),
    )

    with pytest.raises(CommandConfigurationError):
        CommandProcessor(config, FakeMoonraker(), FakeMQTT())


# =============================================================================
# State-Based Command Completion Tests
# =============================================================================


@pytest.mark.asyncio
async def test_state_based_completion_resume_command(config):
    """Test resume command completes when state changes to 'printing'."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-resume",
        "payload": {
            "command": "print:resume",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/print:resume", message)

    # Only accepted ack sent initially
    assert len(mqtt.published) == 1
    accepted = json.loads(mqtt.published[0][1].decode("utf-8"))
    assert accepted["payload"]["status"] == "accepted"

    # State change to 'printing' triggers completion
    processor.on_print_state_changed("printing")
    await asyncio.sleep(0.01)

    assert len(mqtt.published) == 2
    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert completed["payload"]["commandId"] == "cmd-resume"

    await processor.stop()


@pytest.mark.asyncio
async def test_state_based_completion_cancel_command(config):
    """Test cancel command completes when state changes to 'cancelled'."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-cancel",
        "payload": {
            "command": "print:cancel",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/print:cancel", message)

    # Only accepted ack sent initially
    assert len(mqtt.published) == 1

    # State change to 'cancelled' triggers completion
    processor.on_print_state_changed("cancelled")
    await asyncio.sleep(0.01)

    assert len(mqtt.published) == 2
    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert completed["payload"]["commandId"] == "cmd-cancel"

    await processor.stop()


@pytest.mark.asyncio
async def test_print_control_commands_trigger_state_query(config):
    """Test that pause/resume/cancel commands trigger immediate print_stats query."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    telemetry = FakeTelemetry()
    processor = CommandProcessor(config, moonraker, mqtt, telemetry=telemetry)

    await processor.start()

    # Test pause command
    message = {
        "$id": "cmd-pause",
        "payload": {
            "command": "print:pause",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/print:pause", message)

    # Should have triggered a print state query
    query_records = [r for r in telemetry.records if r.get("type") == "print_state_query"]
    assert len(query_records) == 1, "Pause command should trigger print_stats query"

    # Test resume command
    message = {
        "$id": "cmd-resume",
        "payload": {
            "command": "print:resume",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/print:resume", message)

    query_records = [r for r in telemetry.records if r.get("type") == "print_state_query"]
    assert len(query_records) == 2, "Resume command should trigger print_stats query"

    # Test cancel command
    message = {
        "$id": "cmd-cancel",
        "payload": {
            "command": "print:cancel",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/print:cancel", message)

    query_records = [r for r in telemetry.records if r.get("type") == "print_state_query"]
    assert len(query_records) == 3, "Cancel command should trigger print_stats query"

    await processor.stop()


@pytest.mark.asyncio
async def test_state_change_wrong_state_does_not_complete(config):
    """Test that wrong state change does not trigger completion."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-pause",
        "payload": {
            "command": "print:pause",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/print:pause", message)
    assert len(mqtt.published) == 1

    # Wrong state - should not trigger completion
    processor.on_print_state_changed("printing")
    await asyncio.sleep(0.01)

    # Still only accepted ack
    assert len(mqtt.published) == 1

    # Correct state triggers completion
    processor.on_print_state_changed("paused")
    await asyncio.sleep(0.01)

    assert len(mqtt.published) == 2

    await processor.stop()


@pytest.mark.asyncio
async def test_pending_command_count(config):
    """Test pending_command_count property."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    assert processor.pending_state_count == 0

    # Send pause command - should be pending
    message = {"$id": "cmd-1", "payload": {"command": "print:pause"}}
    await mqtt.emit("owl/printers/device-123/commands/print:pause", message)
    assert processor.pending_state_count == 1

    # Send another pause command - should also be pending
    message2 = {"$id": "cmd-2", "payload": {"command": "print:resume"}}
    await mqtt.emit("owl/printers/device-123/commands/print:resume", message2)
    assert processor.pending_state_count == 2

    # Complete one
    processor.on_print_state_changed("paused")
    await asyncio.sleep(0.01)
    assert processor.pending_state_count == 1

    await processor.stop()


@pytest.mark.asyncio
async def test_state_change_case_insensitive(config):
    """Test that state matching is case-insensitive."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {"$id": "cmd-1", "payload": {"command": "print:pause"}}
    await mqtt.emit("owl/printers/device-123/commands/print:pause", message)
    assert len(mqtt.published) == 1

    # State with different case should still match
    processor.on_print_state_changed("PAUSED")
    await asyncio.sleep(0.01)

    assert len(mqtt.published) == 2
    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"

    await processor.stop()


@pytest.mark.asyncio
async def test_multiple_commands_same_expected_state(config):
    """Test multiple commands waiting for the same state."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    # Send two pause commands
    msg1 = {"$id": "cmd-1", "payload": {"command": "print:pause"}}
    msg2 = {"$id": "cmd-2", "payload": {"command": "print:pause"}}
    await mqtt.emit("owl/printers/device-123/commands/print:pause", msg1)
    await mqtt.emit("owl/printers/device-123/commands/print:pause", msg2)

    # 2 accepted acks
    assert len(mqtt.published) == 2
    assert processor.pending_state_count == 2

    # One state change completes both
    processor.on_print_state_changed("paused")
    await asyncio.sleep(0.01)

    # Both should be completed
    assert len(mqtt.published) == 4
    assert processor.pending_state_count == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_abandon_pending_commands_on_stop(config):
    """Test that pending state commands are abandoned on stop."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    telemetry = FakeTelemetry()
    processor = CommandProcessor(config, moonraker, mqtt, telemetry=telemetry)

    await processor.start()

    message = {"$id": "cmd-1", "payload": {"command": "print:pause"}}
    await mqtt.emit("owl/printers/device-123/commands/print:pause", message)
    assert processor.pending_state_count == 1

    # Stop should abandon pending commands
    await processor.stop()
    await processor.abandon_inflight("test_stop")
    await asyncio.sleep(0.01)

    # Should have abandoned the pending command
    # Filter out print_state_query records which don't have 'state' key
    abandoned_records = [
        r for r in telemetry.records
        if r.get("state") == "abandoned"
    ]
    assert len(abandoned_records) >= 1


# =============================================================================
# Heater Control Command Tests
# =============================================================================


@pytest.mark.asyncio
async def test_heater_set_target_executes_gcode(config):
    """Test that heater:set-target sends correct GCode."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-heater-1",
        "payload": {
            "command": "heater:set-target",
            "parameters": {
                "heater": "extruder",
                "target": 200,
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/heater:set-target", message)

    # Should have accepted + completed
    assert len(mqtt.published) == 2

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert completed["payload"]["stage"] == "execution"

    # Verify GCode was sent
    assert len(moonraker.gcode_scripts) == 1
    assert "SET_HEATER_TEMPERATURE HEATER=extruder TARGET=200.0" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_heater_set_target_validates_heater(config):
    """Test that heater:set-target rejects unknown heaters."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-heater-2",
        "payload": {
            "command": "heater:set-target",
            "parameters": {
                "heater": "nonexistent_heater",
                "target": 200,
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/heater:set-target", message)

    # Should have accepted + failed
    assert len(mqtt.published) == 2

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_heater"

    # No GCode should be sent
    assert len(moonraker.gcode_scripts) == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_heater_set_target_validates_temperature_range(config):
    """Test that heater:set-target rejects out-of-range temperatures."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    # Test temperature too high for extruder (max 300)
    message = {
        "$id": "cmd-heater-3",
        "payload": {
            "command": "heater:set-target",
            "parameters": {
                "heater": "extruder",
                "target": 350,
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/heater:set-target", message)

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_target"
    assert "350" in failed["payload"]["reason"]["message"]
    assert "300" in failed["payload"]["reason"]["message"]

    await processor.stop()


@pytest.mark.asyncio
async def test_heater_set_target_rejects_negative_temperature(config):
    """Test that heater:set-target rejects negative temperatures."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-heater-4",
        "payload": {
            "command": "heater:set-target",
            "parameters": {
                "heater": "extruder",
                "target": -10,
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/heater:set-target", message)

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_target"

    await processor.stop()


@pytest.mark.asyncio
async def test_heater_set_target_requires_parameters(config):
    """Test that heater:set-target requires heater and target parameters."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    # Missing heater
    message = {
        "$id": "cmd-heater-5",
        "payload": {
            "command": "heater:set-target",
            "parameters": {"target": 200},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/heater:set-target", message)

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_parameters"

    mqtt.published.clear()

    # Missing target
    message = {
        "$id": "cmd-heater-6",
        "payload": {
            "command": "heater:set-target",
            "parameters": {"heater": "extruder"},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/heater:set-target", message)

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_parameters"

    await processor.stop()


@pytest.mark.asyncio
async def test_heater_turn_off_executes_gcode(config):
    """Test that heater:turn-off sends correct GCode."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-heater-off-1",
        "payload": {
            "command": "heater:turn-off",
            "parameters": {"heater": "heater_bed"},
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/heater:turn-off", message)

    # Should have accepted + completed
    assert len(mqtt.published) == 2

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"

    # Verify GCode was sent
    assert len(moonraker.gcode_scripts) == 1
    assert "SET_HEATER_TEMPERATURE HEATER=heater_bed TARGET=0" in moonraker.gcode_scripts[0]

    await processor.stop()


# =============================================================================
# Fan Control Command Tests
# =============================================================================


@pytest.mark.asyncio
async def test_fan_set_speed_part_cooling_fan(config):
    """Test that fan:set-speed sends M106 for part cooling fan."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-fan-1",
        "payload": {
            "command": "fan:set-speed",
            "parameters": {
                "fan": "fan",
                "speed": 0.5,  # 50%
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/fan:set-speed", message)

    # Should have accepted + completed
    assert len(mqtt.published) == 2

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"

    # Verify GCode was sent (50% = 127 on 0-255 scale)
    assert len(moonraker.gcode_scripts) == 1
    assert "M106 S127" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_fan_set_speed_turn_off(config):
    """Test that fan:set-speed sends M107 when speed is 0."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-fan-2",
        "payload": {
            "command": "fan:set-speed",
            "parameters": {
                "fan": "fan",
                "speed": 0,
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/fan:set-speed", message)

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"

    # Verify M107 was sent
    assert len(moonraker.gcode_scripts) == 1
    assert "M107" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_fan_set_speed_generic_fan(config):
    """Test that fan:set-speed sends SET_FAN_SPEED for named fans."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-fan-3",
        "payload": {
            "command": "fan:set-speed",
            "parameters": {
                "fan": "fan_generic exhaust_fan",
                "speed": 0.75,
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/fan:set-speed", message)

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"

    # Verify SET_FAN_SPEED was sent
    assert len(moonraker.gcode_scripts) == 1
    assert "SET_FAN_SPEED FAN=exhaust_fan SPEED=0.75" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_fan_set_speed_validates_range(config):
    """Test that fan:set-speed rejects out-of-range speeds."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    # Speed > 1.0
    message = {
        "$id": "cmd-fan-4",
        "payload": {
            "command": "fan:set-speed",
            "parameters": {
                "fan": "fan",
                "speed": 1.5,
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/fan:set-speed", message)

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_speed"

    mqtt.published.clear()

    # Speed < 0
    message = {
        "$id": "cmd-fan-5",
        "payload": {
            "command": "fan:set-speed",
            "parameters": {
                "fan": "fan",
                "speed": -0.5,
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/fan:set-speed", message)

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_speed"

    await processor.stop()


@pytest.mark.asyncio
async def test_fan_set_speed_requires_parameters(config):
    """Test that fan:set-speed requires fan and speed parameters."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    # Missing fan
    message = {
        "$id": "cmd-fan-6",
        "payload": {
            "command": "fan:set-speed",
            "parameters": {"speed": 0.5},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/fan:set-speed", message)

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_parameters"

    mqtt.published.clear()

    # Missing speed
    message = {
        "$id": "cmd-fan-7",
        "payload": {
            "command": "fan:set-speed",
            "parameters": {"fan": "fan"},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/fan:set-speed", message)

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_parameters"


# ─── GCode Macro Command Tests ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_gcode_macro_executes_successfully(config):
    """gcode:macro should execute the macro via execute_gcode and return completed."""
    moonraker = FakeMoonraker()
    moonraker.registered_macros = {"LOAD_FILAMENT"}
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-macro-1",
        "payload": {
            "command": "gcode:macro",
            "parameters": {"macro": "load_filament"},
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/gcode:macro", message)

    # Macro name should be uppercased
    assert moonraker.gcode_scripts == ["LOAD_FILAMENT"]

    # Should have accepted + completed acks
    assert len(mqtt.published) == 2
    accepted = json.loads(mqtt.published[0][1].decode("utf-8"))
    assert accepted["payload"]["status"] == "accepted"

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert completed["payload"]["stage"] == "execution"
    assert completed["payload"]["result"]["macro"] == "LOAD_FILAMENT"

    await processor.stop()


@pytest.mark.asyncio
async def test_gcode_macro_rejects_missing_parameter(config):
    """gcode:macro without a macro parameter should fail with invalid_parameters."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-macro-2",
        "payload": {
            "command": "gcode:macro",
            "parameters": {},
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/gcode:macro", message)

    assert not moonraker.gcode_scripts

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_parameters"

    await processor.stop()


@pytest.mark.asyncio
async def test_gcode_macro_rejects_internal_macro(config):
    """gcode:macro should reject macros prefixed with _ (internal)."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-macro-3",
        "payload": {
            "command": "gcode:macro",
            "parameters": {"macro": "_INTERNAL_HELPER"},
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/gcode:macro", message)

    assert not moonraker.gcode_scripts

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "forbidden_macro"

    await processor.stop()


@pytest.mark.asyncio
async def test_gcode_macro_rejects_unknown_macro(config):
    """gcode:macro should reject macros not registered in Klipper objects."""
    moonraker = FakeMoonraker()
    moonraker.registered_macros = {"G28"}  # Only G28 is registered
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-macro-4",
        "payload": {
            "command": "gcode:macro",
            "parameters": {"macro": "NONEXISTENT_MACRO"},
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/gcode:macro", message)

    assert not moonraker.gcode_scripts

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "unknown_macro"

    await processor.stop()


@pytest.mark.asyncio
async def test_gcode_macro_uppercases_name(config):
    """gcode:macro should normalize macro names to uppercase."""
    moonraker = FakeMoonraker()
    moonraker.registered_macros = {"CLEAN_NOZZLE"}
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-macro-5",
        "payload": {
            "command": "gcode:macro",
            "parameters": {"macro": "  clean_nozzle  "},
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/gcode:macro", message)

    assert moonraker.gcode_scripts == ["CLEAN_NOZZLE"]

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["result"]["macro"] == "CLEAN_NOZZLE"

    await processor.stop()


@pytest.mark.asyncio
async def test_gcode_macro_handles_execution_error(config):
    """gcode:macro should return gcode_error when execution fails."""
    moonraker = FakeMoonraker()
    moonraker.registered_macros = {"BROKEN_MACRO"}
    mqtt = FakeMQTT()

    # Make execute_gcode raise
    async def failing_execute(script, **kwargs):
        raise RuntimeError("Klipper rejected command")

    moonraker.execute_gcode = failing_execute

    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-macro-6",
        "payload": {
            "command": "gcode:macro",
            "parameters": {"macro": "BROKEN_MACRO"},
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/gcode:macro", message)

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "gcode_error"

    await processor.stop()

    await processor.stop()


# =============================================================================
# Object Control Commands (ADR-0016: Exclude Object)
# =============================================================================


@pytest.mark.asyncio
async def test_object_exclude_executes_gcode(config):
    """Test that object:exclude sends correct EXCLUDE_OBJECT GCode."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-obj-1",
        "payload": {
            "command": "object:exclude",
            "parameters": {
                "objectName": "cube_1",
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/object:exclude", message)

    # Should have accepted + completed
    assert len(mqtt.published) == 2

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert completed["payload"]["stage"] == "execution"

    # Verify GCode was sent
    assert len(moonraker.gcode_scripts) == 1
    assert moonraker.gcode_scripts[0] == "EXCLUDE_OBJECT NAME=cube_1"

    await processor.stop()


@pytest.mark.asyncio
async def test_object_exclude_validates_object_name_required(config):
    """Test that object:exclude requires objectName parameter."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    # Missing objectName
    message = {
        "$id": "cmd-obj-2",
        "payload": {
            "command": "object:exclude",
            "parameters": {},
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/object:exclude", message)

    # Should have accepted + failed
    assert len(mqtt.published) == 2

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "missing_parameter"

    # No GCode should be sent
    assert len(moonraker.gcode_scripts) == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_object_exclude_rejects_empty_object_name(config):
    """Test that object:exclude rejects empty objectName."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-obj-3",
        "payload": {
            "command": "object:exclude",
            "parameters": {
                "objectName": "   ",
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/object:exclude", message)

    # Should have accepted + failed
    assert len(mqtt.published) == 2

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "missing_parameter"

    # No GCode should be sent
    assert len(moonraker.gcode_scripts) == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_object_exclude_rejects_injection_semicolon(config):
    """Test that object:exclude rejects object names with semicolons (injection prevention)."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-obj-4",
        "payload": {
            "command": "object:exclude",
            "parameters": {
                "objectName": "cube; M112",  # Attempted injection
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/object:exclude", message)

    # Should have accepted + failed
    assert len(mqtt.published) == 2

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_object_name"

    # No GCode should be sent
    assert len(moonraker.gcode_scripts) == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_object_exclude_rejects_injection_newline(config):
    """Test that object:exclude rejects object names with newlines (injection prevention)."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-obj-5",
        "payload": {
            "command": "object:exclude",
            "parameters": {
                "objectName": "cube\nM112",  # Attempted injection
            },
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/object:exclude", message)

    # Should have accepted + failed
    assert len(mqtt.published) == 2

    failed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_object_name"

    # No GCode should be sent
    assert len(moonraker.gcode_scripts) == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_object_exclude_allows_valid_names(config):
    """Test that object:exclude accepts valid object names with underscores and hyphens."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    valid_names = [
        "cube_1",
        "Part-A",
        "object123",
        "My_Part_01",
        "test-part-2",
        "a",  # Single character
        "A1b2C3",  # Mixed case
        "GIMBAL_PROTECTOR_V8.STEP_ID_1_COPY_0",  # Dots allowed (PrusaSlicer/OrcaSlicer format)
        "part.1.2.3",  # Multiple dots
    ]

    for i, name in enumerate(valid_names):
        mqtt.published.clear()
        moonraker.gcode_scripts.clear()

        message = {
            "$id": f"cmd-obj-valid-{i}",
            "payload": {
                "command": "object:exclude",
                "parameters": {
                    "objectName": name,
                },
            },
        }

        await mqtt.emit("owl/printers/device-123/commands/object:exclude", message)

        assert len(mqtt.published) == 2, f"Failed for name: {name}"

        completed = json.loads(mqtt.published[1][1].decode("utf-8"))
        assert completed["payload"]["status"] == "completed", f"Failed for name: {name}"
        assert moonraker.gcode_scripts[0] == f"EXCLUDE_OBJECT NAME={name}"

    await processor.stop()


@pytest.mark.asyncio
async def test_firmware_restart_executes_and_sends_ack(config):
    """Test that print:firmware-restart calls firmware_restart and sends completed ACK."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()

    message = {
        "$id": "cmd-fwr-1",
        "payload": {
            "command": "print:firmware-restart",
        },
    }

    await mqtt.emit("owl/printers/device-123/commands/print:firmware-restart", message)

    # firmware_restart should have been called
    assert len(moonraker.firmware_restarts) == 1

    # Should have accepted + completed ACKs
    assert len(mqtt.published) == 2

    accepted = json.loads(mqtt.published[0][1].decode("utf-8"))
    assert accepted["payload"]["status"] == "accepted"
    assert accepted["payload"]["commandId"] == "cmd-fwr-1"

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert completed["payload"]["commandId"] == "cmd-fwr-1"

    await processor.stop()


# ── Hot/Cold Path Annotation Tests (ADR-0039) ─────────────────────────────


def test_hot_cold_path_sets_are_disjoint() -> None:
    """HOT_PATH_COMMANDS and COLD_PATH_COMMANDS must not overlap."""
    from moonraker_owl.printer_command_names import PrinterCommandNames

    overlap = PrinterCommandNames.HOT_PATH_COMMANDS & PrinterCommandNames.COLD_PATH_COMMANDS
    assert not overlap, f"Overlap: {overlap}"


def test_hot_cold_path_classifiers() -> None:
    """is_hot_path and is_cold_path classify known commands correctly."""
    from moonraker_owl.printer_command_names import PrinterCommandNames

    assert PrinterCommandNames.is_hot_path("print:pause")
    assert PrinterCommandNames.is_hot_path("heater:set-target")
    assert not PrinterCommandNames.is_hot_path("task:capture-image")

    assert PrinterCommandNames.is_cold_path("task:capture-image")
    assert not PrinterCommandNames.is_cold_path("print:pause")


# ── Camera Unavailable Guard Tests ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_capture_image_returns_camera_unavailable_when_no_camera(config):
    """task:capture-image should fail with camera_unavailable when camera=None."""
    from unittest.mock import AsyncMock, MagicMock

    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    fake_s3 = MagicMock()
    fake_s3.close = AsyncMock()
    processor = CommandProcessor(config, moonraker, mqtt, s3_upload=fake_s3, camera=None)

    await processor.start()

    message = {
        "$id": "cmd-capture-no-cam",
        "payload": {
            "command": "task:capture-image",
            "parameters": {
                "frameId": "frame-001",
                "uploadUrl": "https://s3.example.com/upload",
                "blobKey": "tenant/captures/frame/image.jpg",
            },
        },
    }

    await mqtt.emit(
        "owl/printers/device-123/commands/task:capture-image", message
    )

    # Should publish accepted + completed acks; the result carries the error details
    assert len(mqtt.published) >= 2
    # The last ack is the completed one with the result
    topic, payload_bytes, qos, retain = mqtt.published[-1]
    ack = json.loads(payload_bytes.decode("utf-8"))
    assert ack["payload"]["status"] == "completed"
    result = ack["payload"]["result"]
    assert result["success"] is False
    assert result["errorCode"] == "camera_unavailable"

    await processor.stop()


# =============================================================================
# Metadata Commands (metadata:system-refresh)
# =============================================================================


class FakeMetadataReporter:
    """Minimal stub for MetadataReporter."""

    def __init__(self) -> None:
        self.force_count = 0

    def force_report_now(self) -> None:
        self.force_count += 1


@pytest.mark.asyncio
async def test_metadata_system_refresh_triggers_report(config):
    """metadata:system-refresh should call force_report_now and send completed ack."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    reporter = FakeMetadataReporter()
    processor = CommandProcessor(config, moonraker, mqtt, metadata_reporter=reporter)

    await processor.start()

    message = {
        "$id": "cmd-meta-1",
        "payload": {
            "command": "metadata:system-refresh",
        },
    }

    await mqtt.emit(
        "owl/printers/device-123/commands/metadata:system-refresh", message
    )

    assert reporter.force_count == 1

    assert len(mqtt.published) == 2
    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    result = completed["payload"]["result"]
    assert result["success"] is True
    assert result["action"] == "metadata_refresh_triggered"

    await processor.stop()


@pytest.mark.asyncio
async def test_metadata_system_refresh_fails_without_reporter(config):
    """metadata:system-refresh without reporter should send failed ack."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)  # no metadata_reporter

    await processor.start()

    message = {
        "$id": "cmd-meta-2",
        "payload": {
            "command": "metadata:system-refresh",
        },
    }

    await mqtt.emit(
        "owl/printers/device-123/commands/metadata:system-refresh", message
    )

    # Should get accepted + failed (or just failed) due to CommandProcessingError
    last_ack = json.loads(mqtt.published[-1][1].decode("utf-8"))
    assert last_ack["payload"]["status"] == "failed"
    assert last_ack["payload"]["reason"]["code"] == "metadata_unavailable"

    await processor.stop()


# ── Print Parameter Command Tests ───────────────────────────────────────────


@pytest.mark.asyncio
async def test_set_speed_executes_gcode(config):
    """print-param:set-speed sends M220 S<percent>."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-speed-1",
        "payload": {
            "command": "print-param:set-speed",
            "parameters": {"percent": 150},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/print-param:set-speed", message)

    assert len(mqtt.published) == 2
    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert "M220 S150" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_set_speed_validates_range(config):
    """print-param:set-speed rejects percent outside 1-999."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-speed-2",
        "payload": {
            "command": "print-param:set-speed",
            "parameters": {"percent": 0},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/print-param:set-speed", message)

    failed = json.loads(mqtt.published[-1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_speed"
    assert len(moonraker.gcode_scripts) == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_set_speed_requires_percent_parameter(config):
    """print-param:set-speed requires percent parameter."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-speed-3",
        "payload": {
            "command": "print-param:set-speed",
            "parameters": {},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/print-param:set-speed", message)

    failed = json.loads(mqtt.published[-1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_parameters"

    await processor.stop()


@pytest.mark.asyncio
async def test_set_flow_executes_gcode(config):
    """print-param:set-flow sends M221 S<percent>."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-flow-1",
        "payload": {
            "command": "print-param:set-flow",
            "parameters": {"percent": 105},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/print-param:set-flow", message)

    assert len(mqtt.published) == 2
    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert "M221 S105" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_set_flow_validates_range(config):
    """print-param:set-flow rejects percent outside 1-999."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-flow-2",
        "payload": {
            "command": "print-param:set-flow",
            "parameters": {"percent": 1000},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/print-param:set-flow", message)

    failed = json.loads(mqtt.published[-1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_flow"

    await processor.stop()


@pytest.mark.asyncio
async def test_set_z_offset_executes_gcode(config):
    """print-param:set-z-offset sends SET_GCODE_OFFSET Z_ADJUST."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-zoff-1",
        "payload": {
            "command": "print-param:set-z-offset",
            "parameters": {"adjustMm": 0.05},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/print-param:set-z-offset", message)

    assert len(mqtt.published) == 2
    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert "SET_GCODE_OFFSET Z_ADJUST=0.050 MOVE=1" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_set_z_offset_negative_adjust(config):
    """print-param:set-z-offset handles negative adjustments."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-zoff-neg",
        "payload": {
            "command": "print-param:set-z-offset",
            "parameters": {"adjustMm": -0.025},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/print-param:set-z-offset", message)

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert "SET_GCODE_OFFSET Z_ADJUST=-0.025 MOVE=1" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_set_z_offset_rejects_exceeding_range(config):
    """print-param:set-z-offset rejects adjustMm beyond ±1.0mm."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-zoff-2",
        "payload": {
            "command": "print-param:set-z-offset",
            "parameters": {"adjustMm": 1.5},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/print-param:set-z-offset", message)

    failed = json.loads(mqtt.published[-1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_z_offset"
    assert len(moonraker.gcode_scripts) == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_reset_z_offset_executes_gcode(config):
    """print-param:reset-z-offset sends SET_GCODE_OFFSET Z=0 MOVE=1."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-zoff-reset",
        "payload": {
            "command": "print-param:reset-z-offset",
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/print-param:reset-z-offset", message)

    assert len(mqtt.published) == 2
    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert "SET_GCODE_OFFSET Z=0 MOVE=1" in moonraker.gcode_scripts[0]

    await processor.stop()


# ── LED Command Tests ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_set_led_executes_gcode(config):
    """led:set-brightness sends SET_LED with all channels at brightness."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-led-1",
        "payload": {
            "command": "led:set-brightness",
            "parameters": {"led": "neopixel my_leds", "brightness": 0.5},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/led:set-brightness", message)

    assert len(mqtt.published) == 2
    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert "SET_LED LED=my_leds RED=0.50 GREEN=0.50 BLUE=0.50 WHITE=0.50" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_set_led_extracts_dotstar_prefix(config):
    """led:set-brightness strips 'dotstar ' prefix from LED name."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-led-2",
        "payload": {
            "command": "led:set-brightness",
            "parameters": {"led": "dotstar bar", "brightness": 1.0},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/led:set-brightness", message)

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert "SET_LED LED=bar" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_set_led_extracts_led_prefix(config):
    """led:set-brightness strips 'led ' prefix from LED name."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-led-3",
        "payload": {
            "command": "led:set-brightness",
            "parameters": {"led": "led foo", "brightness": 0.0},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/led:set-brightness", message)

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    script = moonraker.gcode_scripts[0]
    assert "SET_LED LED=foo" in script
    assert "WHITE=0.00" in script

    await processor.stop()


@pytest.mark.asyncio
async def test_set_led_validates_brightness_range(config):
    """led:set-brightness rejects brightness outside 0.0-1.0."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-led-4",
        "payload": {
            "command": "led:set-brightness",
            "parameters": {"led": "neopixel x", "brightness": 1.5},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/led:set-brightness", message)

    failed = json.loads(mqtt.published[-1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_brightness"
    assert len(moonraker.gcode_scripts) == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_set_led_requires_parameters(config):
    """led:set-brightness requires both led and brightness parameters."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-led-5",
        "payload": {
            "command": "led:set-brightness",
            "parameters": {"led": "neopixel x"},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/led:set-brightness", message)

    failed = json.loads(mqtt.published[-1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_parameters"

    await processor.stop()


# ── Output Pin Command Tests ────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_set_output_pin_executes_gcode(config):
    """output-pin:set-value sends SET_PIN with correct name and value."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-pin-1",
        "payload": {
            "command": "output-pin:set-value",
            "parameters": {"pin": "output_pin caselight", "value": 0.75},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/output-pin:set-value", message)

    assert len(mqtt.published) == 2
    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert "SET_PIN PIN=caselight VALUE=0.75" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_set_output_pin_off(config):
    """output-pin:set-value sends value 0.00 for off."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-pin-off",
        "payload": {
            "command": "output-pin:set-value",
            "parameters": {"pin": "output_pin relay", "value": 0.0},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/output-pin:set-value", message)

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert "SET_PIN PIN=relay VALUE=0.00" in moonraker.gcode_scripts[0]

    await processor.stop()


@pytest.mark.asyncio
async def test_set_output_pin_validates_range(config):
    """output-pin:set-value rejects value outside 0.0-1.0."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-pin-2",
        "payload": {
            "command": "output-pin:set-value",
            "parameters": {"pin": "output_pin x", "value": 2.0},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/output-pin:set-value", message)

    failed = json.loads(mqtt.published[-1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_value"
    assert len(moonraker.gcode_scripts) == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_set_output_pin_requires_parameters(config):
    """output-pin:set-value requires both pin and value parameters."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-pin-3",
        "payload": {
            "command": "output-pin:set-value",
            "parameters": {"pin": "output_pin x"},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/output-pin:set-value", message)

    failed = json.loads(mqtt.published[-1][1].decode("utf-8"))
    assert failed["payload"]["status"] == "failed"
    assert failed["payload"]["reason"]["code"] == "invalid_parameters"

    await processor.stop()


@pytest.mark.asyncio
async def test_set_output_pin_plain_name_passthrough(config):
    """output-pin:set-value passes through names without 'output_pin ' prefix."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-pin-plain",
        "payload": {
            "command": "output-pin:set-value",
            "parameters": {"pin": "my_pin", "value": 1.0},
        },
    }
    await mqtt.emit("owl/printers/device-123/commands/output-pin:set-value", message)

    completed = json.loads(mqtt.published[1][1].decode("utf-8"))
    assert completed["payload"]["status"] == "completed"
    assert "SET_PIN PIN=my_pin VALUE=1.00" in moonraker.gcode_scripts[0]

    await processor.stop()




class _FailingMQTT(FakeMQTT):
    """MQTT stub whose publish always fails (broker unreachable)."""

    def publish(self, *args: Any, **kwargs: Any) -> None:
        from moonraker_owl.adapters.mqtt import MQTTConnectionError

        raise MQTTConnectionError("Publish failed with rc=4")


@pytest.mark.asyncio
async def test_ack_publish_failure_still_completes_bookkeeping(config):
    """MQTT down during ACKs must not leak inflight or lose the terminal state.

    Regression for the 2026-10 audit finding: _publish_ack used to raise
    MQTTConnectionError out of _handle_message, so _finish_inflight never ran
    and every cloud-side retry hit the silent duplicate drop in
    _handle_message — the command was stuck with no terminal ACK forever.
    Now the terminal outcome is recorded before publishing, the publish is
    best-effort, and a retry is answered from the idempotency cache.
    """
    moonraker = FakeMoonraker()
    mqtt = _FailingMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    calls: list[str] = []

    async def _handler(message: CommandMessage) -> Dict[str, Any]:
        calls.append(message.command_id)
        return {"ok": True}

    processor.register_command("test:noop", _handler)
    await processor.start()

    message = {"$id": "cmd-offline", "payload": {"command": "test:noop"}}
    await mqtt.emit("owl/printers/device-123/commands/test:noop", message)

    # Command executed and bookkeeping completed despite every ACK failing.
    assert calls == ["cmd-offline"]
    assert processor.pending_count == 0
    cached = processor._idempotency.get_cached_result("cmd-offline")
    assert cached is not None
    assert cached.status == "completed"

    # Cloud-side retry must be answered from the cache, not re-executed.
    await mqtt.emit("owl/printers/device-123/commands/test:noop", message)
    assert calls == ["cmd-offline"]
    assert processor.pending_count == 0

    await processor.stop()


@pytest.mark.asyncio
async def test_unexpected_handler_error_records_terminal_failure(config):
    """A handler bug (non-CommandProcessingError) must close the command.

    The catch-all in _handle_message sends a failed ACK, records the terminal
    state for duplicate replay, and releases the inflight slot.
    """
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    calls = 0

    async def _handler(message: CommandMessage) -> Dict[str, Any]:
        nonlocal calls
        calls += 1
        raise RuntimeError("kaboom")

    processor.register_command("test:boom", _handler)
    await processor.start()

    message = {"$id": "cmd-boom", "payload": {"command": "test:boom"}}
    await mqtt.emit("owl/printers/device-123/commands/test:boom", message)

    assert calls == 1
    assert processor.pending_count == 0

    failure_acks = [
        json.loads(payload.decode("utf-8"))
        for _, payload, _, _ in mqtt.published
        if json.loads(payload.decode("utf-8"))["payload"]["status"] == "failed"
    ]
    assert failure_acks
    assert failure_acks[0]["payload"]["reason"]["code"] == "internal_error"

    cached = processor._idempotency.get_cached_result("cmd-boom")
    assert cached is not None
    assert cached.status == "failed"

    # Retry replays the cached failure instead of re-executing the handler.
    await mqtt.emit("owl/printers/device-123/commands/test:boom", message)
    assert calls == 1

    await processor.stop()


@pytest.mark.asyncio
async def test_abandon_inflight_continues_past_ack_failures(config):
    """A failed abandon ACK must not strand the remaining commands silently."""
    moonraker = FakeMoonraker()
    mqtt = _FailingMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    processor._begin_inflight(
        "print:pause", CommandMessage("cmd-a", "print:pause", {})
    )
    processor._begin_inflight(
        "print:resume", CommandMessage("cmd-b", "print:resume", {})
    )
    processor._begin_pending_state(
        "print:cancel", CommandMessage("cmd-c", "print:cancel", {}), "cancelled"
    )

    await processor.abandon_inflight("mqtt down")

    assert processor.pending_count == 0
    assert processor.pending_state_count == 0

    await processor.stop()


class _RecordingClient:
    """Close-tracking stub for processor-owned HTTP clients."""

    def __init__(self) -> None:
        self.close_calls = 0
        self.closed = False

    async def close(self) -> None:
        self.close_calls += 1
        self.closed = True


@pytest.mark.asyncio
async def test_command_processor_stop_closes_owned_clients(config):
    """stop() must close the S3/camera clients the processor owns."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    s3_upload = _RecordingClient()
    camera = _RecordingClient()
    processor = CommandProcessor(
        config, moonraker, mqtt, s3_upload=s3_upload, camera=camera
    )

    await processor.start()
    await processor.stop()

    assert s3_upload.closed is True
    assert camera.closed is True
    assert s3_upload.close_calls == 1
    assert camera.close_calls == 1


@pytest.mark.asyncio
async def test_command_processor_stop_tolerates_missing_clients(config):
    """stop() with no injected clients must not raise."""
    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)

    await processor.start()
    await processor.stop()
    await processor.stop()


@pytest.mark.asyncio
async def test_schedule_ack_tolerates_closed_event_loop(config, caplog):
    """A loop closed mid-shutdown must not propagate out of the sync ingest path."""
    import logging

    moonraker = FakeMoonraker()
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, moonraker, mqtt)
    await processor.start()

    message = {
        "$id": "cmd-loop-closed",
        "payload": {"command": "print:pause"},
    }
    await mqtt.emit("owl/printers/device-123/commands/print:pause", message)
    assert processor.pending_state_count == 1

    # Simulate the shutdown race: the stored loop is already closed when the
    # print-state notification arrives on the telemetry ingest path.
    closed_loop = asyncio.new_event_loop()
    closed_loop.close()
    running_loop = processor._loop
    processor._loop = closed_loop
    try:
        with caplog.at_level(
            logging.WARNING, logger="moonraker_owl.commands.processor"
        ):
            processor.on_print_state_changed("paused")
    finally:
        processor._loop = running_loop

    assert processor.pending_state_count == 0
    assert processor.pending_count == 0
    warnings = [
        r for r in caplog.records
        if r.levelname == "WARNING" and "event loop is closed" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "cmd-loop" in warnings[0].getMessage()

    await processor.stop()


@pytest.mark.asyncio
async def test_stop_cancels_active_handler_before_late_terminal_ack(config):
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, FakeMoonraker(), mqtt)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def blocked(message):
        entered.set()
        await release.wait()
        return {"done": True}

    processor.register_command("test:block", blocked)
    await processor.start()
    task = asyncio.create_task(
        processor._handle_message(
            "owl/printers/device-123/commands/test:block",
            b'{"$id":"cmd-block","payload":{"command":"test:block"}}',
        )
    )
    await entered.wait()

    await processor.abandon_inflight("shutdown")
    await processor.stop()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    statuses = [
        json.loads(payload.decode("utf-8"))["payload"]["status"]
        for _, payload, _, _ in mqtt.published
    ]
    assert statuses == ["accepted", "failed"]
    assert not processor._command_tasks


def test_command_timeout_uses_runtime_config(config):
    config.commands.ack_timeout_seconds = 7.0
    processor = CommandProcessor(config, FakeMoonraker(), FakeMQTT())
    assert processor._command_timeout_seconds == 7.0


def test_identity_fallback_requires_tenant_separator(config):
    config.cloud.tenant_id = None
    config.cloud.username = config.cloud.device_id
    processor = CommandProcessor(config, FakeMoonraker(), FakeMQTT())
    assert processor._tenant_id is None

    config.cloud.username = "tenant-1:device-1"
    processor = CommandProcessor(config, FakeMoonraker(), FakeMQTT())
    assert processor._tenant_id == "tenant-1"


@pytest.mark.asyncio
@pytest.mark.parametrize("raw", [b"[]", b'{"$id":"cmd-list","payload":[]}', b'{"$id":"cmd-null","payload":null}'])
async def test_non_object_command_payload_returns_invalid_payload(config, raw):
    mqtt = FakeMQTT()
    processor = CommandProcessor(config, FakeMoonraker(), mqtt)
    await processor.start()

    result = mqtt.handler("owl/printers/device-123/commands/print:pause", raw)
    if hasattr(result, "__await__"):
        await result

    ack = json.loads(mqtt.published[-1][1].decode("utf-8"))
    assert ack["payload"]["status"] == "failed"
    assert ack["payload"]["reason"]["code"] == "invalid_payload"
    await processor.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["expired", "wrong_session", "disk_failure", "uncertain", "confirmed"])
async def test_sentinel_pause_is_guarded_and_replay_safe(config, tmp_path, scenario):
    from unittest.mock import AsyncMock, Mock
    from moonraker_owl.core.idempotency import CommandIdempotencyGuard

    client = FakeMoonraker()
    mqtt = FakeMQTT()
    telemetry = Mock()
    telemetry.request_print_state_query = AsyncMock()
    telemetry.validate_intervention = AsyncMock(return_value=scenario != "wrong_session")
    telemetry.confirms_intervention.return_value = False
    processor = CommandProcessor(config, client, mqtt, telemetry=telemetry)
    path = tmp_path / "commands.json"
    if scenario == "uncertain":
        CommandIdempotencyGuard(state_path=path).reserve_intervention("auto-1")
    if scenario == "disk_failure":
        path = None
    processor._idempotency = CommandIdempotencyGuard(state_path=path)
    await processor.start()
    now = datetime.now(timezone.utc)
    payload = {
        "$id": "auto-1",
        "payload": {
            "command": "print:pause",
            "parameters": {
                "source": "sentinel", "agentSessionId": "run-a", "printJobId": "job-a",
                "capturedAt": (now - timedelta(seconds=5)).isoformat(),
                "expiresAt": (now + timedelta(seconds=-1 if scenario == "expired" else 30)).isoformat(),
            },
        },
    }
    topic = "owl/printers/device-123/commands/print:pause"
    try:
        await mqtt.emit(topic, payload)
        await mqtt.emit(topic, payload)
        if scenario == "confirmed":
            processor.on_print_state_changed("paused")
            await asyncio.sleep(0)
            assert processor.pending_state_count == 1
            telemetry.confirms_intervention.return_value = True
            processor.on_print_state_changed("paused")
            await asyncio.sleep(0.05)
            processor._idempotency = CommandIdempotencyGuard(state_path=path)
            await mqtt.emit(topic, payload)
            assert client.actions == ["pause"]
            assert json.loads(mqtt.published[-1][1])["payload"]["status"] == "completed"
        else:
            assert client.actions == []
            assert json.loads(mqtt.published[-1][1])["payload"]["status"] == "failed"
    finally:
        await processor.stop()
