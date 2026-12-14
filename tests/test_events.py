"""Tests for the event system - event types, EventCollector, and orchestrator event detection."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from moonraker_owl.config import TelemetryCadenceConfig


from moonraker_owl.telemetry.event_types import (
    Event,
    EventName,
    EventPriority,
    EventSeverity,
    PRINT_STATE_TRANSITIONS,
    generate_event_id,
)
from moonraker_owl.telemetry.events import EventCollector, RateLimitConfig
from moonraker_owl.telemetry.orchestrator import TelemetryOrchestrator

EVENT_DETECTION_TEST_CADENCE = TelemetryCadenceConfig(
    events_max_per_second=1000,
    events_max_per_minute=10000,
)


class FakeClock:
    """Test clock that returns a fixed or manually advanced time."""

    def __init__(self, start: datetime, step: timedelta = timedelta(seconds=0)) -> None:
        self._current = start
        self._step = step

    def __call__(self) -> datetime:
        value = self._current
        self._current += self._step
        return value

    def advance(self, seconds: float) -> None:
        """Manually advance the clock by the specified seconds."""
        self._current += timedelta(seconds=seconds)

    def set(self, time: datetime) -> None:
        """Set the clock to a specific time."""
        self._current = time


# =============================================================================
# Event Type Tests
# =============================================================================


class TestEventTypes:
    """Tests for Event dataclass and related types."""

    def test_event_creation(self) -> None:
        """Event can be created with required fields."""
        event = Event(
            event_name=EventName.PRINT_STARTED,
            message="Print started: test.gcode",
        )

        assert event.event_name == EventName.PRINT_STARTED
        assert event.message == "Print started: test.gcode"
        assert event.event_id is not None
        assert len(event.event_id) == 36  # UUID format
        assert event.occurred_at is not None
        assert event.session_id is None
        assert event.data == {}

    def test_event_with_all_fields(self) -> None:
        """Event can be created with all optional fields."""
        occurred_at = datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc)
        event = Event(
            event_name=EventName.PRINT_COMPLETED,
            message="Print completed: benchy.gcode",
            occurred_at=occurred_at,
            event_id="custom-id-12345",
            session_id="history-1234",
            data={"filename": "benchy.gcode", "printDuration": 3600},
        )

        assert event.event_id == "custom-id-12345"
        assert event.occurred_at == occurred_at
        assert event.session_id == "history-1234"
        assert event.data["filename"] == "benchy.gcode"

    def test_event_priority_property(self) -> None:
        """Event.priority returns correct priority from metadata."""
        p0_event = Event(event_name=EventName.KLIPPY_SHUTDOWN, message="test")
        p1_event = Event(event_name=EventName.PRINT_STARTED, message="test")

        assert p0_event.priority == EventPriority.P0_CRITICAL
        assert p1_event.priority == EventPriority.P1_IMPORTANT

    def test_event_severity_property(self) -> None:
        """Event.severity returns correct severity from metadata."""
        critical = Event(event_name=EventName.KLIPPY_ERROR, message="test")
        error = Event(event_name=EventName.PRINT_FAILED, message="test")
        warning = Event(event_name=EventName.PRINT_CANCELLED, message="test")
        info = Event(event_name=EventName.PRINT_STARTED, message="test")

        assert critical.severity == EventSeverity.CRITICAL
        assert error.severity == EventSeverity.ERROR
        assert warning.severity == EventSeverity.WARNING
        assert info.severity == EventSeverity.INFO

    def test_event_qos_property(self) -> None:
        """Event.qos returns correct QoS from metadata."""
        p0_event = Event(event_name=EventName.KLIPPY_SHUTDOWN, message="test")
        p1_event = Event(event_name=EventName.PRINT_STARTED, message="test")

        assert p0_event.qos == 2  # P0 uses QoS 2
        assert p1_event.qos == 1  # P1 uses QoS 1

    def test_event_is_critical_property(self) -> None:
        """Event.is_critical returns True for P0 events."""
        p0_event = Event(event_name=EventName.KLIPPY_ERROR, message="test")
        p1_event = Event(event_name=EventName.PRINT_STARTED, message="test")

        assert p0_event.is_critical is True
        assert p1_event.is_critical is False

    def test_event_to_dict(self) -> None:
        """Event.to_dict() produces correct JSON-serializable dictionary."""
        occurred_at = datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc)
        event = Event(
            event_name=EventName.PRINT_STARTED,
            message="Print started: test.gcode",
            occurred_at=occurred_at,
            event_id="test-event-id",
            session_id="history-123",
            data={"filename": "test.gcode"},
        )

        result = event.to_dict()

        assert result["eventId"] == "test-event-id"
        assert result["eventName"] == "print:started"
        assert result["severity"] == "info"
        assert result["message"] == "Print started: test.gcode"
        assert result["occurredAt"] == "2025-11-30T10:00:00Z"
        assert result["sessionId"] == "history-123"
        assert result["data"]["filename"] == "test.gcode"

    def test_event_to_dict_without_optional_fields(self) -> None:
        """Event.to_dict() omits None sessionId and empty data."""
        event = Event(
            event_name=EventName.KLIPPY_SHUTDOWN,
            message="Klippy shutdown",
            event_id="test-id",
        )

        result = event.to_dict()

        assert "sessionId" not in result
        assert "data" not in result

    def test_generate_event_id_format(self) -> None:
        """generate_event_id() returns valid UUID format."""
        event_id = generate_event_id()

        # Should be 36 characters: 8-4-4-4-12
        assert len(event_id) == 36
        parts = event_id.split("-")
        assert len(parts) == 5
        assert len(parts[0]) == 8
        assert len(parts[1]) == 4
        assert len(parts[2]) == 4
        assert len(parts[3]) == 4
        assert len(parts[4]) == 12

    def test_print_state_transitions_mapping(self) -> None:
        """PRINT_STATE_TRANSITIONS maps state transitions to correct events."""
        assert PRINT_STATE_TRANSITIONS[("standby", "printing")] == EventName.PRINT_STARTED
        assert PRINT_STATE_TRANSITIONS[(None, "printing")] == EventName.PRINT_STARTED
        assert PRINT_STATE_TRANSITIONS[("paused", "printing")] == EventName.PRINT_RESUMED
        assert PRINT_STATE_TRANSITIONS[("printing", "paused")] == EventName.PRINT_PAUSED
        assert PRINT_STATE_TRANSITIONS[("printing", "complete")] == EventName.PRINT_COMPLETED
        assert PRINT_STATE_TRANSITIONS[("printing", "cancelled")] == EventName.PRINT_CANCELLED
        assert PRINT_STATE_TRANSITIONS[("printing", "error")] == EventName.PRINT_FAILED
        assert PRINT_STATE_TRANSITIONS[("paused", "cancelled")] == EventName.PRINT_CANCELLED
        assert PRINT_STATE_TRANSITIONS[("paused", "error")] == EventName.PRINT_FAILED


# =============================================================================
# EventCollector Tests
# =============================================================================


class TestEventCollector:
    """Tests for EventCollector priority queues and rate limiting."""

    def test_record_p0_event(self) -> None:
        """P0 events go to the critical queue."""
        collector = EventCollector()
        event = Event(event_name=EventName.KLIPPY_SHUTDOWN, message="test")

        collector.record(event)

        assert collector.p0_queue_size == 1
        assert collector.p1_queue_size == 0

    def test_record_p1_event(self) -> None:
        """P1 events go to the important queue."""
        collector = EventCollector()
        event = Event(event_name=EventName.PRINT_STARTED, message="test")

        collector.record(event)

        assert collector.p0_queue_size == 0
        assert collector.p1_queue_size == 1

    def test_harvest_p0_first(self) -> None:
        """P0 events are harvested before P1 events."""
        collector = EventCollector()

        # Add P1 first
        p1_event = Event(event_name=EventName.PRINT_STARTED, message="p1")
        collector.record(p1_event)

        # Add P0 second
        p0_event = Event(event_name=EventName.KLIPPY_SHUTDOWN, message="p0")
        collector.record(p0_event)

        events = collector.harvest()

        assert len(events) == 2
        assert events[0].event_name == EventName.KLIPPY_SHUTDOWN  # P0 first
        assert events[1].event_name == EventName.PRINT_STARTED  # P1 second

    def test_harvest_empties_queues(self) -> None:
        """harvest() removes events from queues."""
        collector = EventCollector()
        collector.record(Event(event_name=EventName.KLIPPY_SHUTDOWN, message="p0"))
        collector.record(Event(event_name=EventName.PRINT_STARTED, message="p1"))

        events = collector.harvest()

        assert len(events) == 2
        assert collector.p0_queue_size == 0
        assert collector.p1_queue_size == 0

    def test_harvest_rate_limits_p1(self) -> None:
        """P1 events are subject to rate limiting."""
        config = RateLimitConfig(max_per_second=1.0, max_per_minute=2, burst_size=1)
        collector = EventCollector(rate_config=config)

        # Add more events than burst allows
        for i in range(5):
            collector.record(Event(event_name=EventName.PRINT_STARTED, message=f"p1-{i}"))

        # First harvest should get burst_size events
        events = collector.harvest()
        assert len(events) == 1

        # Remaining events should be queued
        assert collector.p1_queue_size == 4

    def test_harvest_p0_bypasses_rate_limit(self) -> None:
        """P0 events bypass rate limiting."""
        config = RateLimitConfig(max_per_second=0.1, max_per_minute=1, burst_size=0)
        collector = EventCollector(rate_config=config)

        # Add multiple P0 events
        for i in range(10):
            collector.record(Event(event_name=EventName.KLIPPY_SHUTDOWN, message=f"p0-{i}"))

        # All P0 events should be harvested
        events = collector.harvest()
        assert len(events) == 10

    def test_harvest_mixed_events(self) -> None:
        """Mixed P0 and P1 events are harvested correctly."""
        config = RateLimitConfig(max_per_second=10.0, max_per_minute=100, burst_size=5)
        collector = EventCollector(rate_config=config)

        # Add mix of events
        collector.record(Event(event_name=EventName.PRINT_STARTED, message="p1-1"))
        collector.record(Event(event_name=EventName.KLIPPY_SHUTDOWN, message="p0-1"))
        collector.record(Event(event_name=EventName.PRINT_PAUSED, message="p1-2"))
        collector.record(Event(event_name=EventName.KLIPPY_ERROR, message="p0-2"))

        events = collector.harvest()

        assert len(events) == 4
        # P0 events first (in order)
        assert events[0].event_name == EventName.KLIPPY_SHUTDOWN
        assert events[1].event_name == EventName.KLIPPY_ERROR
        # P1 events second (in order)
        assert events[2].event_name == EventName.PRINT_STARTED
        assert events[3].event_name == EventName.PRINT_PAUSED

    def test_reset_clears_all(self) -> None:
        """reset() clears all queues and state."""
        collector = EventCollector()
        collector.record(Event(event_name=EventName.KLIPPY_SHUTDOWN, message="p0"))
        collector.record(Event(event_name=EventName.PRINT_STARTED, message="p1"))
        collector.record_command_state(
            command_id="cmd-1", command_type="pause", state="dispatched"
        )

        collector.reset()

        assert collector.p0_queue_size == 0
        assert collector.p1_queue_size == 0
        assert collector.pending_count == 0

    def test_legacy_record_command_state(self) -> None:
        """record_command_state() adds to legacy pending list."""
        collector = EventCollector()

        collector.record_command_state(
            command_id="cmd-123",
            command_type="pause",
            state="completed",
            session_id="history-456",
            details={"reason": "user_request"},
        )

        events = collector.drain()

        assert len(events) == 1
        assert events[0]["eventName"] == "system:command-state"
        assert events[0]["data"]["commandId"] == "cmd-123"
        assert events[0]["data"]["commandType"] == "pause"
        assert events[0]["data"]["state"] == "completed"
        assert events[0]["sessionId"] == "history-456"
        assert events[0]["data"]["reason"] == "user_request"

    def test_pending_count_includes_all_queues(self) -> None:
        """pending_count includes P0, P1, and legacy events."""
        collector = EventCollector()
        collector.record(Event(event_name=EventName.KLIPPY_SHUTDOWN, message="p0"))
        collector.record(Event(event_name=EventName.PRINT_STARTED, message="p1"))
        collector.record_command_state(
            command_id="cmd-1", command_type="pause", state="dispatched"
        )

        assert collector.pending_count == 3

    def test_max_queue_size(self) -> None:
        """Queues have a maximum size."""
        collector = EventCollector(max_queue_size=3)

        # Add more than max
        for i in range(5):
            collector.record(Event(event_name=EventName.PRINT_STARTED, message=f"p1-{i}"))

        # Only newest 3 should remain
        assert collector.p1_queue_size == 3


# =============================================================================
# Orchestrator Event Detection Tests
# =============================================================================


class TestOrchestratorEventDetection:
    """Tests for TelemetryOrchestrator state change detection."""

    def test_detect_klippy_error(self) -> None:
        """Klippy error state generates klippyError event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set ready state first
        orchestrator.ingest(
            {"result": {"status": {"webhooks": {"state": "ready"}}}}
        )
        orchestrator.events.harvest()  # Clear any initial events

        # Transition to error
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {
                            "state": "error",
                            "state_message": "MCU protocol error",
                        }
                    }
                }
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.KLIPPY_ERROR
        assert events[0].is_critical
        assert "MCU protocol error" in events[0].message
        assert events[0].data["stateMessage"] == "MCU protocol error"

    def test_detect_toolchange(self) -> None:
        """Active extruder transition generates a print:toolchange event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Initial tool discovery — must be suppressed (None -> first tool).
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "ready"},
                        "print_stats": {"state": "printing"},
                        "toolhead": {"extruder": "extruder"},
                    }
                }
            }
        )
        orchestrator.events.harvest()

        # Tool change extruder -> extruder1.
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {"state": "printing"},
                        "toolhead": {"extruder": "extruder1"},
                    }
                }
            }
        )
        events = [
            e
            for e in orchestrator.events.harvest()
            if e.event_name == EventName.PRINT_TOOLCHANGE
        ]

        assert len(events) == 1
        assert events[0].data == {"from": "extruder", "to": "extruder1"}

    def test_toolchange_suppressed_on_initial_and_repeat(self) -> None:
        """Initial discovery and unchanged-tool updates emit no toolchange event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "ready"},
                        "print_stats": {"state": "printing"},
                        "toolhead": {"extruder": "extruder"},
                    }
                }
            }
        )
        initial = [
            e
            for e in orchestrator.events.harvest()
            if e.event_name == EventName.PRINT_TOOLCHANGE
        ]
        assert initial == []

        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {"state": "printing"},
                        "toolhead": {"extruder": "extruder"},
                    }
                }
            }
        )
        repeat = [
            e
            for e in orchestrator.events.harvest()
            if e.event_name == EventName.PRINT_TOOLCHANGE
        ]
        assert repeat == []

    def test_toolchange_suppressed_when_klippy_is_not_ready(self) -> None:
        """Shutdown/error state changes must not emit timeline toolchange events."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "ready"},
                        "print_stats": {"state": "printing"},
                        "toolhead": {"extruder": "extruder"},
                    }
                }
            }
        )
        orchestrator.events.harvest()

        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "shutdown"},
                        "print_stats": {"state": "printing"},
                        "toolhead": {"extruder": "extruder1"},
                    }
                }
            }
        )

        events = [
            e
            for e in orchestrator.events.harvest()
            if e.event_name == EventName.PRINT_TOOLCHANGE
        ]
        assert events == []

    def test_reset_with_invalid_snapshot_toolhead_does_not_emit_spurious_toolchange(self) -> None:
        """Token-renewal snapshot restore must ignore non-string toolhead.extruder values."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "ready"},
                        "print_stats": {"state": "printing"},
                        "toolhead": {"extruder": "extruder1"},
                    }
                }
            }
        )
        orchestrator.events.harvest()

        snapshot = orchestrator.store.export_state()
        snapshot.sections["toolhead"].data["extruder"] = None
        orchestrator.reset(snapshot=snapshot)

        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "ready"},
                        "print_stats": {"state": "printing"},
                        "toolhead": {"extruder": "extruder1"},
                    }
                }
            }
        )

        events = [
            e
            for e in orchestrator.events.harvest()
            if e.event_name == EventName.PRINT_TOOLCHANGE
        ]
        assert events == []

    def test_detect_klippy_shutdown(self) -> None:
        """Klippy shutdown state generates klippyShutdown event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set ready state first
        orchestrator.ingest(
            {"result": {"status": {"webhooks": {"state": "ready"}}}}
        )
        orchestrator.events.harvest()

        # Transition to shutdown
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {
                            "state": "shutdown",
                            "state_message": "Heater heater_bed not heating",
                        }
                    }
                }
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.KLIPPY_SHUTDOWN
        assert "Heater heater_bed" in events[0].data["stateMessage"]

    def test_detect_klippy_disconnected(self) -> None:
        """Klippy disconnect generates klippyDisconnected event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set ready state first
        orchestrator.ingest(
            {"result": {"status": {"webhooks": {"state": "ready"}}}}
        )
        orchestrator.events.harvest()

        # Transition to startup (disconnected)
        orchestrator.ingest(
            {"result": {"status": {"webhooks": {"state": "startup"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.KLIPPY_DISCONNECTED
        assert events[0].data["previousState"] == "ready"

    def test_detect_klippy_ready_from_error(self) -> None:
        """Klippy error -> ready generates klippyReady event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set error state first
        orchestrator.ingest(
            {"result": {"status": {"webhooks": {"state": "error"}}}}
        )
        orchestrator.events.harvest()  # Clear error event

        # Transition to ready (recovery)
        orchestrator.ingest(
            {"result": {"status": {"webhooks": {"state": "ready"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.KLIPPY_READY
        assert events[0].data["previousState"] == "error"
        assert events[0].message == "Klippy ready"

    def test_detect_klippy_ready_from_shutdown(self) -> None:
        """Klippy shutdown -> ready generates klippyReady event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set shutdown state first
        orchestrator.ingest(
            {"result": {"status": {"webhooks": {"state": "shutdown"}}}}
        )
        orchestrator.events.harvest()  # Clear shutdown event

        # Transition to ready (recovery)
        orchestrator.ingest(
            {"result": {"status": {"webhooks": {"state": "ready"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.KLIPPY_READY
        assert events[0].data["previousState"] == "shutdown"

    def test_detect_klippy_ready_from_startup(self) -> None:
        """Klippy startup -> ready generates klippyReady event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set startup state first
        orchestrator.ingest(
            {"result": {"status": {"webhooks": {"state": "startup"}}}}
        )
        orchestrator.events.harvest()  # Clear any initial events

        # Transition to ready
        orchestrator.ingest(
            {"result": {"status": {"webhooks": {"state": "ready"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.KLIPPY_READY
        assert events[0].data["previousState"] == "startup"

    def test_detect_print_started(self) -> None:
        """Print standby -> printing generates printStarted event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set standby state
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "standby"}}}}
        )
        orchestrator.events.harvest()

        # Transition to printing
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "benchy.gcode",
                        }
                    }
                }
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_STARTED
        assert "benchy.gcode" in events[0].message
        assert events[0].data["filename"] == "benchy.gcode"

    def test_detect_print_paused(self) -> None:
        """Print printing -> paused generates printPaused event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set printing state
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                        }
                    }
                }
            }
        )
        orchestrator.events.harvest()

        # Transition to paused
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "paused"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_PAUSED

    def test_detect_print_resumed(self) -> None:
        """Print paused -> printing generates printResumed event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set paused state
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "paused",
                            "filename": "test.gcode",
                        }
                    }
                }
            }
        )
        orchestrator.events.harvest()

        # Transition to printing
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "printing"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_RESUMED

    def test_detect_print_completed(self) -> None:
        """Print printing -> complete generates printCompleted event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set printing state
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                            "print_duration": 3600,
                        }
                    }
                }
            }
        )
        orchestrator.events.harvest()

        # Transition to complete
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "complete",
                            "print_duration": 3650,
                            "filament_used": 1234.5,
                        }
                    }
                }
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_COMPLETED

    def test_detect_print_completed_alternative_spelling(self) -> None:
        """Print printing -> completed (with 'ed') generates printCompleted event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set printing state
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                        }
                    }
                }
            }
        )
        orchestrator.events.harvest()

        # Transition to completed (alternative spelling)
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "completed"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_COMPLETED

    def test_detect_print_cancelled(self) -> None:
        """Print printing -> cancelled generates printCancelled event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set printing state
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                        }
                    }
                }
            }
        )
        orchestrator.events.harvest()

        # Transition to cancelled
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "cancelled"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_CANCELLED

    def test_detect_print_failed(self) -> None:
        """Print printing -> error generates printFailed event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set printing state
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                        }
                    }
                }
            }
        )
        orchestrator.events.harvest()

        # Transition to error
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "error",
                            "message": "Thermal runaway",
                        }
                    }
                }
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_FAILED

    def test_no_event_on_same_state(self) -> None:
        """No event when state doesn't change."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set printing state
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "printing"}}}}
        )
        orchestrator.events.harvest()

        # Same state again
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "printing"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 0

    def test_no_event_for_unmapped_transition(self) -> None:
        """No event for state transitions not in mapping."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set complete state
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "complete"}}}}
        )
        orchestrator.events.harvest()

        # Transition to standby (not a significant event)
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "standby"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 0

    def test_detect_print_started_from_complete(self) -> None:
        """Print complete -> printing generates printStarted event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set complete state (previous print finished)
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "complete"}}}}
        )
        orchestrator.events.harvest()

        # Start new print
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "new_print.gcode",
                        }
                    }
                }
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_STARTED
        assert "new_print.gcode" in events[0].message

    def test_detect_print_started_from_cancelled(self) -> None:
        """Print cancelled -> printing generates printStarted event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set cancelled state
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "cancelled"}}}}
        )
        orchestrator.events.harvest()

        # Start new print
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "retry.gcode",
                        }
                    }
                }
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_STARTED

    def test_detect_print_started_from_error(self) -> None:
        """Print error -> printing generates printStarted event."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set error state
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "error"}}}}
        )
        orchestrator.events.harvest()

        # Start new print after recovery
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "recovered.gcode",
                        }
                    }
                }
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_STARTED

    def test_detect_print_completed_from_paused(self) -> None:
        """Edge case: paused -> complete generates printCompleted event.

        This is an unusual transition but can happen if firmware auto-completes
        a paused print. We handle it defensively.
        """
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set paused state
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "paused",
                            "filename": "test.gcode",
                        }
                    }
                }
            }
        )
        orchestrator.events.harvest()

        # Directly complete from paused (edge case)
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "complete"}}}}
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_COMPLETED

    def test_print_state_callback_invoked(self) -> None:
        """Print state callback is invoked on state change."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        callback_states: list[str] = []

        def on_state_change(state: str) -> None:
            callback_states.append(state)

        orchestrator.set_print_state_callback(on_state_change)

        # Set printing state
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "standby"}}}}
        )
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "printing"}}}}
        )
        orchestrator.ingest(
            {"result": {"status": {"print_stats": {"state": "paused"}}}}
        )

        assert callback_states == ["standby", "printing", "paused"]

    def test_reset_clears_state_tracking(self) -> None:
        """reset() clears state tracking fields."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set some state
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "ready"},
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                        },
                    }
                }
            }
        )
        orchestrator.events.harvest()

        # Reset
        orchestrator.reset()

        # After reset, same state should generate new events
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                        }
                    }
                }
            }
        )

        events = orchestrator.events.harvest()
        # Should get a printStarted because _last_print_state was reset to None
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_STARTED

    def test_detect_print_completed_via_job_status(self) -> None:
        """Print completion detected via job_status when print_stats.state lags.

        This tests the scenario where:
        1. A print is running (print_stats.state = 'printing')
        2. notify_history_changed arrives with job.status = 'completed'
        3. print_stats.state still shows 'printing' (timing lag)
        4. We should generate printCompleted event based on job_status
        """
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set printing state
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                            "print_duration": 3600,
                        }
                    }
                }
            }
        )
        orchestrator.events.harvest()  # Clear printStarted event

        # Job finishes via notify_history_changed, but print_stats.state still 'printing'
        # This is the timing gap scenario
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_history_changed",
                "params": [
                    {
                        "action": "finished",
                        "job": {
                            "job_id": "0001AB",
                            "filename": "test.gcode",
                            "status": "completed",
                        },
                    }
                ],
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_COMPLETED

    def test_detect_print_completed_full_flow(self) -> None:
        """Print completion detected via full flow with action:added then action:finished.
        
        This tests the exact production scenario where:
        1. action:added arrives (no status field)
        2. print_stats.state = 'printing' (job is running)
        3. action:finished arrives with status = 'completed'
        4. We should generate printCompleted event
        """
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Step 1: Print starts - action:added with NO status field (like production)
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_history_changed",
                "params": [
                    {
                        "action": "added",
                        "job": {
                            "job_id": "0001AB",
                            "filename": "test.gcode",
                            # Note: NO "status" field here!
                        },
                    }
                ],
            }
        )
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                            "print_duration": 100,
                        }
                    }
                }
            }
        )
        
        initial_events = orchestrator.events.harvest()
        # Should have printStarted event
        assert len(initial_events) == 1
        assert initial_events[0].event_name == EventName.PRINT_STARTED

        # Step 2: Print finishes - action:finished with status = 'completed'
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_history_changed",
                "params": [
                    {
                        "action": "finished",
                        "job": {
                            "job_id": "0001AB",
                            "filename": "test.gcode",
                            "status": "completed",
                        },
                    }
                ],
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_COMPLETED

    def test_second_print_after_completion(self) -> None:
        """Second print should work correctly after first print completes.
        
        BUG REPRODUCTION: After first print completes, history_event retains
        status=completed. When second print starts with action:added (no status),
        deep_merge keeps the old status=completed, causing:
        1. job_status=completed instead of None during second print
        2. No printCompleted event when second print finishes (status unchanged)
        """
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # ========== FIRST PRINT ==========
        # action:added for first print
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_history_changed",
                "params": [
                    {
                        "action": "added",
                        "job": {"job_id": "0001", "filename": "first.gcode"},
                    }
                ],
            }
        )
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "first.gcode",
                        }
                    }
                }
            }
        )
        orchestrator.events.harvest()  # Clear printStarted

        # action:finished for first print
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_history_changed",
                "params": [
                    {
                        "action": "finished",
                        "job": {
                            "job_id": "0001",
                            "filename": "first.gcode",
                            "status": "completed",
                        },
                    }
                ],
            }
        )
        first_complete_events = orchestrator.events.harvest()
        assert len(first_complete_events) == 1
        assert first_complete_events[0].event_name == EventName.PRINT_COMPLETED

        # Simulate print_stats.state transitioning to complete after job finishes
        # This happens when Moonraker confirms the print is done
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "complete",
                            "filename": "first.gcode",
                        }
                    }
                }
            }
        )
        # No new events expected from state change alone
        orchestrator.events.harvest()

        # ========== SECOND PRINT ==========
        # action:added for second print (NO status field!)
        # The fix ensures status is cleared when action changes
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_history_changed",
                "params": [
                    {
                        "action": "added",
                        "job": {"job_id": "0002", "filename": "second.gcode"},
                    }
                ],
            }
        )
        # print_stats.state transitions from complete -> printing
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "second.gcode",
                        }
                    }
                }
            }
        )
        second_start_events = orchestrator.events.harvest()
        assert len(second_start_events) == 1
        assert second_start_events[0].event_name == EventName.PRINT_STARTED

        # action:finished for second print
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_history_changed",
                "params": [
                    {
                        "action": "finished",
                        "job": {
                            "job_id": "0002",
                            "filename": "second.gcode",
                            "status": "completed",
                        },
                    }
                ],
            }
        )

        # This is where the bug manifests:
        # If history_event retains status=completed from first print,
        # job_status=completed throughout second print,
        # so status:completed -> status:completed is no change, no event!
        second_complete_events = orchestrator.events.harvest()
        assert len(second_complete_events) == 1, (
            "Should generate printCompleted for second print! "
            "If this fails, history_event merge is keeping stale status."
        )
        assert second_complete_events[0].event_name == EventName.PRINT_COMPLETED

    def test_detect_print_cancelled_via_job_status(self) -> None:
        """Print cancellation detected via job_status when print_stats.state lags."""
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Set printing state
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                        }
                    }
                }
            }
        )
        orchestrator.events.harvest()

        # Job cancelled via notify_history_changed
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_history_changed",
                "params": [
                    {
                        "action": "finished",
                        "job": {
                            "job_id": "0001AB",
                            "filename": "test.gcode",
                            "status": "cancelled",
                        },
                    }
                ],
            }
        )

        events = orchestrator.events.harvest()
        assert len(events) == 1
        assert events[0].event_name == EventName.PRINT_CANCELLED

    def test_emergency_stop_recovery_no_extra_events(self) -> None:
        """Emergency stop recovery should NOT produce extra print events.

        Scenario:
        1. Print is running (printing)
        2. User triggers emergency stop -> klippy shutdown
        3. User runs FIRMWARE_RESTART -> klippy ready
        4. Moonraker reports print_stats.state = standby (or error)
        
        Expected events:
        - klippyShutdown (step 2)
        - printFailed (step 2, printing -> error transition)
        - klippyReady (step 3)
        
        NOT expected:
        - Extra printStarted or printFailed events during recovery
        """
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)

        # Step 1: Print is running
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "ready"},
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                        },
                    }
                }
            }
        )
        initial_events = orchestrator.events.harvest()
        assert len(initial_events) == 1
        assert initial_events[0].event_name == EventName.PRINT_STARTED

        # Step 2: Emergency stop - klippy shutdown
        # The state_store sets print_stats.state = error internally
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_klippy_shutdown",
                "params": [{"message": "Emergency stop triggered"}],
            }
        )
        shutdown_events = orchestrator.events.harvest()
        
        # Should have klippyShutdown and printFailed
        event_names = {e.event_name for e in shutdown_events}
        assert EventName.KLIPPY_SHUTDOWN in event_names
        assert EventName.PRINT_FAILED in event_names
        assert len(shutdown_events) == 2

        # Step 3: User runs FIRMWARE_RESTART -> klippy ready
        # First notify_klippy_state might arrive
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_klippy_state",
                "params": ["ready"],
            }
        )
        
        # Then the HTTP query result arrives (simulating TelemetryPublisher behavior)
        # Moonraker reports standby after recovery
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "ready"},
                        "print_stats": {
                            "state": "standby",
                            "filename": "",
                        },
                    }
                }
            }
        )
        
        recovery_events = orchestrator.events.harvest()
        
        # Should ONLY have klippyReady, NO extra print events
        event_names = {e.event_name for e in recovery_events}
        assert EventName.KLIPPY_READY in event_names, (
            "Should have klippyReady event"
        )
        # CRITICAL: No extra print events during recovery
        assert EventName.PRINT_STARTED not in event_names, (
            "Should NOT have spurious printStarted during recovery! "
            f"Got events: {[e.event_name.value for e in recovery_events]}"
        )
        assert len(recovery_events) == 1, (
            f"Should only have klippyReady, got: {[e.event_name.value for e in recovery_events]}"
        )

    def test_no_print_started_during_klippy_shutdown(self) -> None:
        """During klippy shutdown, stale print_stats should NOT trigger printStarted.
        
        BUG REPRODUCTION: When klippy is shutdown, Moonraker's HTTP API may return
        stale print_stats.state="printing" (frozen at shutdown time). This should
        NOT be interpreted as a new print starting.
        
        Real sequence from logs:
        1. klippy shutdown (emergency stop)
        2. Moonraker HTTP returns print_stats.state=printing (stale)
        3. State transition: error -> printing
        4. BUG: printStarted event emitted!
        """
        clock = FakeClock(datetime(2025, 11, 30, 10, 0, 0, tzinfo=timezone.utc))
        orchestrator = TelemetryOrchestrator(clock=clock, cadence=EVENT_DETECTION_TEST_CADENCE)
        
        # Step 1: Initial state - printing
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "ready"},
                        "print_stats": {
                            "state": "printing",
                            "filename": "test.gcode",
                        },
                    }
                }
            }
        )
        orchestrator.events.harvest()  # Clear printStarted
        
        # Step 2: Klippy shutdown (emergency stop)
        orchestrator.ingest(
            {
                "jsonrpc": "2.0",
                "method": "notify_klippy_shutdown",
                "params": [{"message": "Emergency stop"}],
            }
        )
        shutdown_events = orchestrator.events.harvest()
        assert any(e.event_name == EventName.KLIPPY_SHUTDOWN for e in shutdown_events)
        
        # Step 3: While klippy is still shutdown, Moonraker HTTP returns "printing"
        # This simulates the bug scenario where print_stats.state is stale
        orchestrator.ingest(
            {
                "result": {
                    "status": {
                        "webhooks": {"state": "shutdown"},  # Klippy is down
                        "print_stats": {
                            "state": "printing",  # Stale state!
                            "filename": "test.gcode",
                        },
                    }
                }
            }
        )
        
        stale_events = orchestrator.events.harvest()
        
        # CRITICAL: No printStarted should be emitted during shutdown
        assert not any(e.event_name == EventName.PRINT_STARTED for e in stale_events), (
            "Should NOT emit printStarted from stale state during klippy shutdown! "
            f"Got events: {[e.event_name.value for e in stale_events]}"
        )




class TestQueueOverflowVisibility:
    """deque(maxlen) silently evicts the oldest event when full; the collector
    must count drops and warn instead of losing events invisibly (2026-10
    audit — a klippy flap storm could drop P0s without a trace)."""

    @staticmethod
    def _spy_warnings(monkeypatch: pytest.MonkeyPatch) -> list[str]:
        # Spy on the module logger instead of caplog: configure_logging()
        # removes root handlers, so caplog capture depends on test ordering.
        from moonraker_owl.telemetry import events as events_module

        warnings: list[str] = []

        def _spy(msg: str, *args: object, **kwargs: object) -> None:
            warnings.append(msg % args if args else msg)

        monkeypatch.setattr(events_module.LOGGER, "warning", _spy)
        return warnings

    def test_overflow_drops_are_counted_and_warned(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        warnings = self._spy_warnings(monkeypatch)
        collector = EventCollector(max_queue_size=3)

        for _ in range(5):
            collector.record(Event(event_name=EventName.PRINT_STARTED, message="m"))

        assert collector.dropped_overflow_total == 2
        assert any("queue full" in message for message in warnings), (
            "expected a rate-limited overflow warning"
        )

    def test_overflow_warning_is_rate_limited(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        warnings = self._spy_warnings(monkeypatch)
        collector = EventCollector(max_queue_size=1)

        for _ in range(10):
            collector.record(Event(event_name=EventName.KLIPPY_ERROR, message="m"))

        assert len([m for m in warnings if "queue full" in m]) == 1
        assert collector.dropped_overflow_total == 9


def test_orchestrator_enforces_event_cadence_and_burst_limit():
    orchestrator = TelemetryOrchestrator(
        cadence=TelemetryCadenceConfig(
            events_max_per_second=1,
            events_max_per_minute=2,
        )
    )
    for _ in range(3):
        orchestrator.events.record(Event(EventName.PRINT_PAUSED, "test"))

    assert orchestrator.events._config.max_per_second == 1
    assert orchestrator.events._config.max_per_minute == 2
    assert orchestrator.events._config.burst_size == 1
    assert len(orchestrator.events.harvest()) == 1


def test_pending_command_events_are_bounded_during_publish_failure():
    collector = EventCollector(max_queue_size=2)
    for item in range(3):
        collector.record_command_state(command_id=str(item), command_type="print:pause", state="accepted")
    assert collector.dropped_overflow_total == 1
    assert [item["data"]["commandId"] for item in collector.drain()] == ["1", "2"]
