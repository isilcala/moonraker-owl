"""High-level orchestration for the telemetry pipeline."""

from __future__ import annotations

import copy
import logging
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, Optional, Set, TYPE_CHECKING

from ..config import TelemetryCadenceConfig
from ..version import __version__
from .events import EventCollector, RateLimitConfig
from .event_types import Event, EventName, PRINT_STATE_TRANSITIONS
from .selectors import EventsSelector, ObjectsSelector, SensorFilter, SensorsSelector, StatusSelector
from .state_store import MoonrakerStateStore, MoonrakerStoreState
from .trackers import HeaterMonitor, PrintSessionTracker, SessionInfo

if TYPE_CHECKING:
    from ..core.job_registry import PrintJobRegistry

LOGGER = logging.getLogger(__name__)


def _normalize_active_extruder(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    normalized = value.strip()
    return normalized or None


@dataclass
class ChannelPayload:
    channel: str
    payload: Dict[str, Any]
    session_id: Optional[str]
    observed_at: datetime
    forced: bool
    is_delta: bool = False  # When True, NexusService should merge with previous payload


@dataclass
class _CompletedPrint:
    session_id: Optional[str]
    filename: Optional[str]
    job_id: Optional[str]
    observed_at: datetime
    start_time: Optional[float] = None
    end_time: Optional[float] = None


_RENDER_TIMEOUT_SECONDS = 300


class TelemetryOrchestrator:
    """Coordinates store, trackers, and selectors to emit channel payloads.

    The orchestrator is invoked from the telemetry publisher's asyncio event
    loop; callers must treat it as single-threaded unless future refactors add
    explicit locking.
    """

    def __init__(
        self,
        *,
        origin: Optional[str] = None,
        heartbeat_seconds: Optional[int] = None,
        clock=None,
        cadence: Optional[TelemetryCadenceConfig] = None,
        job_registry: Optional["PrintJobRegistry"] = None,
        sensor_filter: Optional[SensorFilter] = None,
    ) -> None:
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._origin = origin or f"moonraker-owl@{__version__}"
        self._job_registry = job_registry

        self._cadence = cadence or TelemetryCadenceConfig()
        heartbeat = (
            heartbeat_seconds
            if heartbeat_seconds is not None
            else self._cadence.status_heartbeat_seconds
        )

        self.store = MoonrakerStateStore(clock=self._clock)
        self.session_tracker = PrintSessionTracker()
        self.heater_monitor = HeaterMonitor()
        self.events = EventCollector(
            rate_config=RateLimitConfig(
                max_per_second=self._cadence.events_max_per_second,
                max_per_minute=self._cadence.events_max_per_minute,
                burst_size=self._cadence.events_max_per_second,
            )
        )

        self.status_selector = StatusSelector(heartbeat_seconds=heartbeat)
        self.sensors_selector = SensorsSelector(sensor_filter=sensor_filter)
        self.objects_selector = ObjectsSelector()
        self.events_selector = EventsSelector(
            max_per_second=self._cadence.events_max_per_second,
            max_per_minute=self._cadence.events_max_per_minute,
        )

        self._sensors_mode = "idle"
        self._sensors_interval_seconds = 30.0
        self._watch_window_expires: Optional[datetime] = None

        # State tracking for event detection
        self._last_klippy_state: Optional[str] = None
        self._last_print_state: Optional[str] = None
        self._last_filename: Optional[str] = None
        self._last_active_extruder: Optional[str] = None  # Track active tool for toolchange events
        self._printing_since: Optional[datetime] = None
        self._last_session_id: Optional[str] = None  # Track session for new-job detection
        self._last_job_status: Optional[str] = None  # Track job_status for terminal events
        self._terminal_event_emitted: bool = False  # Prevent duplicate terminal events

        # Timelapse event deduplication
        self._last_timelapse_filename: Optional[str] = None

        self._pending_renders: deque[_CompletedPrint] = deque(maxlen=8)
        self._poll_generation = 0
        # Track moonraker_job_id while printing (before terminal state)
        self._last_moonraker_job_id: Optional[str] = None

        # Timelapse polling fallback: When render:running is detected but no
        # render:success arrives (moonraker-timelapse plugin bug), we poll for
        # new timelapse files to detect render completion.
        self._timelapse_poll_requested: bool = False
        self._timelapse_poll_started_at: Optional[datetime] = None
        self._timelapse_poll_abandoned: bool = False  # True after timeout, prevents restart
        self._timelapse_known_files: Optional[Set[str]] = None
        # Track the last processed timelapse event timestamp to avoid re-processing
        # the same event on every ingest() call (state store keeps events until replaced)
        self._last_timelapse_event_observed_at: Optional[datetime] = None

        # Deduplication for job update logging
        self._last_job_update_signature: Optional[tuple] = None

        # Callback for print state changes (used by CommandProcessor)
        self._on_print_state_changed: Optional[Callable[[str], None]] = None

        # Callback for timelapse ready (used by TimelapseUploader)
        self._on_timelapse_ready: Optional[Callable[[Dict[str, Any]], None]] = None

    def update_event_rate_limits(self) -> None:
        self.events.update_rate_config(
            RateLimitConfig(
                max_per_second=self._cadence.events_max_per_second,
                max_per_minute=self._cadence.events_max_per_minute,
                burst_size=self._cadence.events_max_per_second,
            )
        )
        self.events_selector.update_rate_limits(
            max_per_second=self._cadence.events_max_per_second,
            max_per_minute=self._cadence.events_max_per_minute,
        )

    def set_timelapse_ready_callback(
        self, callback: Optional[Callable[[Dict[str, Any]], None]]
    ) -> None:
        """Set callback for timelapse ready events.

        This callback is invoked when a timelapse render completes (via
        notification or polling fallback), passing the event data dict.
        Used by TelemetryPublisher to trigger Agent-Initiated HTTP upload.

        Args:
            callback: Function accepting the timelapse event data dict.
        """
        self._on_timelapse_ready = callback

    def set_print_state_callback(
        self, callback: Optional[Callable[[str], None]]
    ) -> None:
        """Set callback for print state changes.

        This callback is invoked whenever the print state changes, allowing
        the CommandProcessor to detect when commands have been executed.

        Args:
            callback: Function accepting the new print state string.
        """
        self._on_print_state_changed = callback

    def set_completed_job_timing(self, session_id: Optional[str], job: Dict[str, Any]) -> None:
        """A latest-history lookup can already refer to a different run."""
        if not session_id or job.get("status") not in ("complete", "completed"):
            return
        match = next((r for r in self._pending_renders if r.session_id == session_id), None)
        if not match or match.filename != job.get("filename"):
            return
        if match.job_id:
            if match.job_id != job.get("job_id"):
                return
        else:
            # A filename alone is insufficient for consecutive runs of the same file.
            end = job.get("end_time")
            if (not isinstance(end, (float, int))
                    or abs(end - match.observed_at.timestamp()) > 5
                    or sum(r.filename == match.filename for r in self._pending_renders) != 1):
                return
            match.job_id = job.get("job_id")
        match.start_time = job.get("start_time")
        match.end_time = job.get("end_time")

    # Note: set_thumbnail_url has been removed.
    # Thumbnail URLs are now pushed via SignalR after upload ACK processing.

    def reset(self, *, snapshot: Optional[MoonrakerStoreState] = None) -> None:
        self.store = MoonrakerStateStore(clock=self._clock)
        if snapshot is not None:
            self.store.restore_state(snapshot)
        self.status_selector.reset()
        self.sensors_selector.reset()
        self.objects_selector.reset()
        if snapshot is None:
            # Full reset (agent restart): drop queued events. A preserved reset
            # (planned token renewal) keeps them — the print state machine is
            # preserved across the restart, so the not-yet-published event
            # backlog must survive too instead of being silently discarded.
            self.events.reset()
            self.session_tracker = PrintSessionTracker()
        self.heater_monitor = HeaterMonitor()
        self._sensors_mode = "idle"
        self._sensors_interval_seconds = 30.0
        self._watch_window_expires = None
        # Reset state tracking but preserve callbacks
        # When snapshot is provided (token renewal), initialize last states from
        # the restored store to prevent spurious events (e.g., print:started when
        # already printing). This is critical for token renewal during a print.
        if snapshot is not None:
            self._last_klippy_state = self.store.klippy_state
            self._last_print_state = self.store.print_state
            self._last_filename = self.store.print_filename
            # Seed the active tool from the restored store so a token renewal during a
            # multi-tool print does not emit a spurious toolchange event.
            _toolhead_snapshot = self.store.get("toolhead")
            self._last_active_extruder = (
                _normalize_active_extruder(_toolhead_snapshot.data.get("extruder"))
                if _toolhead_snapshot is not None
                else None
            )
            # Compute session to get session_id and job_status
            session = self.session_tracker.compute(self.store)
            self._last_session_id = session.session_id
            self._printing_since = self._clock() if self._last_print_state == "printing" else None
            self._last_job_status = (
                session.job_status.lower()
                if isinstance(session.job_status, str)
                else None
            )
            self._last_moonraker_job_id = session.moonraker_job_id or self._last_moonraker_job_id
            # If we're in a terminal state, mark terminal event as already emitted
            # to prevent duplicate events after token renewal
            self._terminal_event_emitted = self._terminal_event_emitted or self._last_print_state in (
                "complete", "completed", "cancelled", "error"
            )
            LOGGER.debug(
                "Restored orchestrator state from snapshot: print_state=%s, "
                "klippy_state=%s, session_id=%s, terminal_emitted=%s",
                self._last_print_state,
                self._last_klippy_state,
                self._last_session_id,
                self._terminal_event_emitted,
            )
            # Preserve timelapse and job correlation state during token renewal
            # This is critical because timelapse renders AFTER print completion,
            # and we need to maintain polling state and job info across reconnection.
            # Note: All timelapse-related fields are preserved (not reset) here.
        else:
            self._last_klippy_state = None
            self._last_print_state = None
            self._last_filename = None
            self._last_active_extruder = None
            self._last_session_id = None
            self._printing_since = None
            self._last_job_status = None
            self._terminal_event_emitted = False
            self._last_moonraker_job_id = None
            self._last_timelapse_filename = None
            self._pending_renders.clear()
            # Reset timelapse polling state
            self._timelapse_poll_requested = False
            self._timelapse_poll_started_at = None
            self._timelapse_poll_abandoned = False  # Allow polling for new jobs
            self._timelapse_known_files = None
            self._last_timelapse_event_observed_at = None
        # Deduplication for job update logging
        self._last_job_update_signature: Optional[tuple] = None
        # Note: _on_print_state_changed is preserved

    def ingest(self, payload: Dict[str, Any]) -> None:
        """Ingest Moonraker payload and detect events.

        This method:
        1. Updates the state store with new data
        2. Refreshes the heater monitor
        3. Detects state changes and generates events

        Args:
            payload: Moonraker websocket message (result or notification)
        """
        self.store.ingest(payload)
        self.heater_monitor.refresh(self.store)

        # Detect state changes and generate events
        self._detect_state_changes()

    @property
    def active_session_id(self) -> Optional[str]:
        if self._terminal_event_emitted or self._last_print_state not in ("printing", "paused"):
            return None
        return self._last_session_id

    def matches_intervention(self, params: dict, captured_at: Optional[datetime] = None) -> bool:
        if not self.active_session_id or self.active_session_id != params.get("agentSessionId"):
            return False
        history_id = params.get("moonrakerJobId")
        if history_id and history_id != self._last_moonraker_job_id:
            return False
        if captured_at is None:
            return self._last_print_state == "paused"
        return (self._last_print_state == "printing" and self._printing_since is not None
                and captured_at >= self._printing_since)

    def set_sensors_mode(
        self, *, mode: str, interval_seconds: float, watch_window_expires: Optional[datetime]
    ) -> None:
        self._sensors_mode = mode
        self._sensors_interval_seconds = interval_seconds
        self._watch_window_expires = watch_window_expires

    def set_telemetry_mode(
        self, *, mode: str, interval_seconds: float, watch_window_expires: Optional[datetime]
    ) -> None:
        """Backward-compatible wrapper for the legacy telemetry channel name."""

        self.set_sensors_mode(mode=mode, interval_seconds=interval_seconds, watch_window_expires=watch_window_expires)

    @property
    def origin(self) -> str:
        return self._origin

    def build_payloads(
        self,
        *,
        forced_channels: Optional[Iterable[str]] = None,
        include_events: bool = True,
    ) -> Dict[str, ChannelPayload]:
        observed_at = self._clock()
        forced: Set[str] = set(forced_channels or ())
        if "telemetry" in forced:
            forced.discard("telemetry")
            forced.add("sensors")
        session = self.session_tracker.compute(self.store)

        # Log job progress at DEBUG level (deduplicated by progress/layer/state changes)
        if session.has_active_job:
            progress_int = int(session.progress_percent) if session.progress_percent is not None else 0
            job_signature = (progress_int, session.layer_current, session.layer_total, session.raw_state, session.session_id)
            if job_signature != self._last_job_update_signature:
                self._last_job_update_signature = job_signature
                if LOGGER.isEnabledFor(logging.DEBUG):
                    layer_info = ""
                    if session.layer_current is not None and session.layer_total is not None:
                        layer_info = f" layer={session.layer_current}/{session.layer_total}"
                    LOGGER.debug(
                        "Job: %d%%%s state=%s session=%s",
                        progress_int,
                        layer_info,
                        session.raw_state,
                        session.session_id[:8] if session.session_id else "none",
                    )
        else:
            # Clear signature when job ends
            self._last_job_update_signature = None

        status_payload = self.status_selector.build(
            self.store,
            session,
            self.heater_monitor,
            observed_at,
        )
        sensors_payload = self.sensors_selector.build(
            self.store,
            mode=self._sensors_mode,
            interval_seconds=self._sensors_interval_seconds,
            watch_window_expires=self._watch_window_expires,
            observed_at=observed_at,
            force_emit="sensors" in forced,
        )
        events_payload = self.events_selector.build(
            events=self.events.drain() if include_events else [],
            observed_at=observed_at,
        )
        objects_payload = self.objects_selector.build(
            self.store,
            observed_at=observed_at,
        )

        frames: Dict[str, ChannelPayload] = {}
        if status_payload:
            cadence = status_payload.setdefault("cadence", {})
            cadence["watchWindowActive"] = self._sensors_mode != "idle"
            frames["status"] = ChannelPayload(
                channel="status",
                payload=status_payload,
                session_id=session.session_id,
                observed_at=observed_at,
                forced="status" in forced,
            )

        if sensors_payload:
            frames["sensors"] = ChannelPayload(
                channel="sensors",
                payload=sensors_payload,
                session_id=session.session_id,
                observed_at=observed_at,
                forced="sensors" in forced,
            )

        if events_payload:
            frames["events"] = ChannelPayload(
                channel="events",
                payload=events_payload,
                session_id=session.session_id,
                observed_at=observed_at,
                forced="events" in forced,
            )

        if objects_payload:
            frames["objects"] = ChannelPayload(
                channel="objects",
                payload=objects_payload.payload,
                session_id=session.session_id,
                observed_at=observed_at,
                forced="objects" in forced,
                is_delta=objects_payload.is_delta,
            )

        # Harvest alert events (P0/P1 lifecycle) and add to events channel.
        # Events channel bypasses cadence controller entirely - it is purely
        # event-driven with rate limiting handled by EventCollector's token bucket.
        alert_events = self.events.harvest() if include_events else []
        if alert_events:
            alert_payload = self._build_alert_events_payload(alert_events)
            # Merge with existing events or create new channel payload
            if "events" in frames:
                # Extend existing events items with alert events
                existing_items = frames["events"].payload.get("items", [])
                existing_items.extend(alert_payload.get("items", []))
                frames["events"].payload["items"] = existing_items
            else:
                frames["events"] = ChannelPayload(
                    channel="events",
                    payload=alert_payload,
                    session_id=session.session_id,
                    observed_at=observed_at,
                    forced=False,  # No need to force - events bypass cadence entirely
                )

        return frames

    def build_transient_status_frame(
        self, status_override: Dict[str, Any]
    ) -> Optional[ChannelPayload]:
        """Build a status frame from a temporary store override.

        Used by ``publish_system_status``: the fabricated override is applied
        to a store snapshot that is restored immediately afterwards, and
        neither ``_detect_state_changes`` nor the event collector is touched.
        A synthetic error state must never emit ``print:failed`` or poison
        ``_last_print_state`` / ``_terminal_event_emitted`` — doing so closed
        real print jobs with a bogus terminal failure and suppressed the
        eventual ``print:completed`` (2026-10 audit).
        """
        snapshot = self.store.export_state()
        try:
            self.store.ingest(status_override)
            session = copy.copy(self.session_tracker).compute(self.store)
            observed_at = self._clock()
            status_payload = self.status_selector.build(
                self.store, session, self.heater_monitor, observed_at
            )
        finally:
            self.store.restore_state(snapshot)

        if not status_payload:
            return None
        cadence = status_payload.setdefault("cadence", {})
        cadence["watchWindowActive"] = self._sensors_mode != "idle"
        return ChannelPayload(
            channel="status",
            payload=status_payload,
            session_id=session.session_id,
            observed_at=observed_at,
            forced=True,
        )

    # -------------------------------------------------------------------------
    # Event Detection Methods
    # -------------------------------------------------------------------------

    def _detect_state_changes(self) -> None:
        """Detect state changes from store and record events.

        This method reads from the already-populated MoonrakerStateStore,
        avoiding duplicate parsing of Moonraker data.
        """
        self._detect_klippy_state_change()
        self._detect_print_state_change()
        self._detect_toolchange()
        self._detect_timelapse_ready()

    def _detect_klippy_state_change(self) -> None:
        """Detect Klippy state transitions and record P0 events.

        Monitors webhooks.state for:
        - ready -> error: klippyError event
        - ready -> shutdown: klippyShutdown event
        - ready -> startup/None: klippyDisconnected event
        - error/shutdown/startup -> ready: klippyReady event

        Includes debouncing to prevent rapid duplicate events during
        Moonraker's state oscillations (e.g., shutdown -> error -> shutdown).
        """
        klippy_state = self.store.klippy_state
        state_message = self.store.klippy_state_message or ""

        if klippy_state == self._last_klippy_state:
            return

        old_state = self._last_klippy_state
        self._last_klippy_state = klippy_state

        LOGGER.info("Klippy state changed: %s -> %s", old_state, klippy_state)

        event: Optional[Event] = None

        if klippy_state == "error":
            event = Event(
                event_name=EventName.KLIPPY_ERROR,
                message=(
                    f"Klippy error: {state_message}"
                    if state_message
                    else "Klippy entered error state"
                ),
                data={"stateMessage": state_message} if state_message else {},
            )
        elif klippy_state == "shutdown":
            event = Event(
                event_name=EventName.KLIPPY_SHUTDOWN,
                message=(
                    f"Klippy shutdown: {state_message}"
                    if state_message
                    else "Klippy shutdown"
                ),
                data={"stateMessage": state_message} if state_message else {},
            )
        elif old_state == "ready" and klippy_state in ("startup", None):
            event = Event(
                event_name=EventName.KLIPPY_DISCONNECTED,
                message="Klippy disconnected",
                data={"previousState": old_state} if old_state else {},
            )
        elif klippy_state == "ready" and old_state in ("error", "shutdown", "startup"):
            # Klippy has recovered from an error/shutdown/startup state
            event = Event(
                event_name=EventName.KLIPPY_READY,
                message="Klippy ready",
                data={"previousState": old_state} if old_state else {},
            )

        if event:
            self.events.record(event)

    def _detect_toolchange(self) -> None:
        """Detect active-tool transitions and record a P1 toolchange event.

        Fires when ``toolhead.extruder`` changes between two known tools (e.g.
        ``extruder`` -> ``extruder1``) so the cloud timeline reflects tool changes
        on multi-toolhead machines. This is intentionally scoped to an *active*
        print session: idle-time manual tool selection and Klippy recovery/shutdown
        are not timeline-worthy print events and are a common source of false
        positives. The initial discovery (None -> first tool) is suppressed, and
        single-nozzle printers never transition, so this stays silent on
        conventional machines. See proposal multi-toolhead-klipper-support.md.
        """
        toolhead_snapshot = self.store.get("toolhead")
        if toolhead_snapshot is None:
            return
        active = _normalize_active_extruder(toolhead_snapshot.data.get("extruder"))
        if active is None:
            return

        previous = self._last_active_extruder
        self._last_active_extruder = active

        # Suppress the initial discovery (None -> first tool) and no-op repeats.
        if previous is None or previous == active:
            return

        # Only emit a print:toolchange when Klippy is healthy *and* the print is active.
        # Recovery / shutdown often rewrites toolhead.extruder, which is not a user-visible
        # toolchange in the print timeline.
        if self.store.klippy_state != "ready":
            return
        if self.store.print_state not in ("printing", "paused"):
            return

        self.events.record(
            Event(
                event_name=EventName.PRINT_TOOLCHANGE,
                message=f"Tool changed: {previous} \u2192 {active}",
                data={"from": previous, "to": active},
            )
        )

    def _detect_print_state_change(self) -> None:
        previous = self._last_print_state
        current = self.store.print_state
        self._last_print_state = current
        session = self.session_tracker.compute(self.store)
        if self.store.print_filename:
            self._last_filename = self.store.print_filename
        if current != "printing":
            self._printing_since = None
        elif previous != current or session.session_id != self._last_session_id:
            self._printing_since = self._clock()
        if session.session_id and session.session_id != self._last_session_id:
            if self._terminal_event_emitted and session.history_action == "added":
                previous = None
            self._last_session_id = session.session_id
            self._last_moonraker_job_id = None
        if session.moonraker_job_id:
            self._last_moonraker_job_id = session.moonraker_job_id

        # History can finish a job before print_stats catches up. Both paths
        # share the same deduplication, command confirmation and event context.
        old_status, self._last_job_status = self._last_job_status, session.job_status
        event_name = None
        if (session.job_status != old_status
                and old_status in {None, "in_progress", "printing", "paused"}):
            event_name = {
                "completed": EventName.PRINT_COMPLETED,
                "complete": EventName.PRINT_COMPLETED,
                "cancelled": EventName.PRINT_CANCELLED,
                "canceled": EventName.PRINT_CANCELLED,
                "error": EventName.PRINT_FAILED,
            }.get(session.job_status)

        if current != previous and current:
            self._notify_print_state(current)
        if event_name == EventName.PRINT_CANCELLED and current != "cancelled":
            self._notify_print_state("cancelled")
        if event_name is None:
            event_name = PRINT_STATE_TRANSITIONS.get((previous, current))
        if not event_name:
            return
        if event_name in {EventName.PRINT_STARTED, EventName.PRINT_RESUMED}:
            if self.store.klippy_state in ("shutdown", "error"):
                return
        if event_name == EventName.PRINT_STARTED:
            self._terminal_event_emitted = False
            self._last_filename = session.job_name

        terminal = event_name in {
            EventName.PRINT_COMPLETED, EventName.PRINT_CANCELLED, EventName.PRINT_FAILED,
        }
        if terminal:
            if self._terminal_event_emitted:
                return
            self._terminal_event_emitted = True
            if event_name == EventName.PRINT_COMPLETED:
                now = self._clock()
                while self._pending_renders and (
                    now - self._pending_renders[0].observed_at
                ).total_seconds() >= _RENDER_TIMEOUT_SECONDS:
                    self._pending_renders.popleft()
                self._pending_renders.append(_CompletedPrint(
                    self._last_session_id, self._last_filename, self._last_moonraker_job_id, now,
                ))
                self._begin_timelapse_poll(now)

        self.events.record(Event(
            event_name=event_name,
            message=self._build_print_event_message(event_name),
            session_id=self._last_session_id if terminal else session.session_id,
            data=self._build_print_event_data(event_name, session),
        ))

    def _notify_print_state(self, state: str) -> None:
        if self._on_print_state_changed:
            try:
                self._on_print_state_changed(state)
            except Exception:
                LOGGER.exception("Error in print state callback")

    def _build_print_event_message(self, event_name: EventName) -> str:
        """Build human-readable event message."""
        name = self._last_filename or "Unknown file"
        messages = {
            EventName.PRINT_STARTED: f"Print started: {name}",
            EventName.PRINT_COMPLETED: f"Print completed: {name}",
            EventName.PRINT_FAILED: f"Print failed: {name}",
            EventName.PRINT_CANCELLED: f"Print cancelled: {name}",
            EventName.PRINT_PAUSED: f"Print paused: {name}",
            EventName.PRINT_RESUMED: f"Print resumed: {name}",
        }
        return messages.get(event_name, f"Print event: {name}")

    def _build_print_event_data(
        self,
        event_name: EventName,
        session: SessionInfo,
    ) -> Dict[str, Any]:
        """Build event-specific data payload using session info."""
        print_stats = self.store.get("print_stats")
        print_data = print_stats.data if print_stats else {}

        # Diagnostic: log print_stats snapshot for terminal events
        terminal_events = {
            EventName.PRINT_COMPLETED,
            EventName.PRINT_FAILED,
            EventName.PRINT_CANCELLED,
        }
        if event_name in terminal_events:
            filament_raw = print_data.get("filament_used")
            LOGGER.info(
                "Building %s event: filament_used=%s, print_stats_keys=%s, "
                "elapsed=%s, session_id=%s",
                event_name.value,
                filament_raw,
                list(print_data.keys()) if print_data else "[]",
                session.elapsed_seconds,
                session.session_id,
            )

        base_data: Dict[str, Any] = {}
        if self._last_filename:
            base_data["filename"] = self._last_filename
        
        # Always include moonrakerJobId if available (critical for job correlation)
        if self._last_moonraker_job_id:
            base_data["moonrakerJobId"] = self._last_moonraker_job_id

        if event_name == EventName.PRINT_STARTED:
            if session.remaining_seconds is not None:
                base_data["estimatedDuration"] = session.remaining_seconds
            # Note: hasThumbnail is added by TelemetryPublisher after async metadata fetch
            return base_data

        if event_name == EventName.PRINT_COMPLETED:
            if session.elapsed_seconds is not None:
                base_data["printDuration"] = session.elapsed_seconds
            filament_used = print_data.get("filament_used")
            if filament_used is not None:
                base_data["filamentUsedMm"] = filament_used
            # For completed prints, always report 100% progress regardless of what
            # Moonraker reports. The print_stats.state transition to "complete"
            # is the authoritative signal that the print finished successfully.
            base_data["progressPercent"] = 100.0
            # P1-21: stable end-reason code consumed by NexusService PrintJobEventHandler.
            base_data["endReason"] = "completed"
            return base_data

        if event_name == EventName.PRINT_FAILED:
            if session.elapsed_seconds is not None:
                base_data["printDuration"] = session.elapsed_seconds
            if session.progress_percent is not None:
                base_data["progressPercent"] = session.progress_percent
            filament_used = print_data.get("filament_used")
            if filament_used is not None:
                base_data["filamentUsedMm"] = filament_used
            error_message = print_data.get("message", "")
            if error_message:
                base_data["error"] = error_message
            # P1-21: classify failure reason. Klippy shutdown/error is the most reliable
            # diagnostic source. Fallback to print_stats.message, then "unknown".
            klippy_state = self.store.klippy_state
            if klippy_state == "shutdown":
                base_data["endReason"] = "error:klippy_shutdown"
            elif klippy_state == "error":
                base_data["endReason"] = "error:klippy_error"
            elif error_message:
                # Compact, machine-friendly: collapse internal whitespace, cap length.
                compact = " ".join(error_message.split())
                base_data["endReason"] = f"error:{compact[:120]}"
            else:
                base_data["endReason"] = "error:unknown"
            return base_data

        if event_name == EventName.PRINT_CANCELLED:
            if session.elapsed_seconds is not None:
                base_data["printDuration"] = session.elapsed_seconds
            if session.progress_percent is not None:
                base_data["progressPercent"] = session.progress_percent
            filament_used = print_data.get("filament_used")
            if filament_used is not None:
                base_data["filamentUsedMm"] = filament_used
            # P1-21: cancelled jobs default to "cancelled". If print_stats.message
            # carries a more specific reason (e.g. UI-initiated vs gcode M0 abort),
            # propagate it as a suffix.
            cancel_reason = print_data.get("message", "")
            if cancel_reason:
                compact = " ".join(cancel_reason.split())
                base_data["endReason"] = f"cancelled:{compact[:120]}"
            else:
                base_data["endReason"] = "cancelled"
            return base_data

        if event_name in (EventName.PRINT_PAUSED, EventName.PRINT_RESUMED):
            if session.progress_percent is not None:
                base_data["progressPercent"] = session.progress_percent
            return base_data

        return base_data

    def _detect_timelapse_ready(self) -> None:
        event = self.store.get("timelapse_event")
        if not event or event.observed_at == self._last_timelapse_event_observed_at:
            return
        self._last_timelapse_event_observed_at = event.observed_at
        data = event.data
        if data.get("action") != "render":
            return
        if data.get("status") in ("started", "running"):
            if not self._timelapse_poll_abandoned and not self._timelapse_poll_requested:
                self._begin_timelapse_poll(self._clock())
        elif data.get("status") == "success":
            self._emit_timelapse(
                data.get("filename"), data.get("printfile"), data.get("previewimage"),
            )

    def _begin_timelapse_poll(self, now: datetime) -> None:
        self._poll_generation += 1
        self._timelapse_poll_requested = True
        self._timelapse_poll_started_at = now
        self._timelapse_poll_abandoned = False
        self._timelapse_known_files = None

    @property
    def timelapse_poll_generation(self) -> int:
        return self._poll_generation

    def should_poll_timelapse(self) -> bool:
        if not self._timelapse_poll_requested or self._timelapse_poll_started_at is None:
            return False
        elapsed = (self._clock() - self._timelapse_poll_started_at).total_seconds()
        if elapsed >= _RENDER_TIMEOUT_SECONDS:
            LOGGER.warning("Timelapse polling timed out after %.0f seconds", elapsed)
            self._timelapse_poll_requested = False
            self._timelapse_poll_started_at = None
            self._timelapse_poll_abandoned = True
            return False
        return True

    def check_new_timelapse_file(self, current_files: Set[str]) -> Optional[str]:
        """Capture a fresh baseline on the first poll of each render."""
        if self._timelapse_known_files is None:
            self._timelapse_known_files = current_files
            return None
        new_files = current_files - self._timelapse_known_files
        videos = [f for f in new_files if f.lower().endswith(".mp4")]
        return videos[0] if len(videos) == 1 else None

    def emit_timelapse_from_polling(self, filename: str) -> None:
        self._emit_timelapse(filename)

    def _emit_timelapse(
        self, filename: Optional[str], print_file: Optional[str] = None,
        preview: Optional[str] = None,
    ) -> None:
        if filename and filename == self._last_timelapse_filename:
            return
        matches = [r for r in self._pending_renders if not print_file or r.filename == print_file]
        if self._pending_renders and len(matches) != 1:
            LOGGER.warning("Cannot uniquely match video %s to a completed print", filename)
            return
        completed = matches[0] if matches else None
        if completed and filename:
            self._pending_renders.remove(completed)
        if not self._pending_renders or not filename:
            self._timelapse_poll_requested = False
            self._timelapse_poll_started_at = None
            self._timelapse_poll_abandoned = False
        if not filename or (not completed and self.active_session_id):
            return

        self._last_timelapse_filename = filename
        if self._timelapse_known_files is not None:
            self._timelapse_known_files.add(filename)
        data: Dict[str, Any] = {"filename": filename}
        if preview:
            data["previewImage"] = preview
        if completed:
            print_file = completed.filename
            if completed.job_id:
                data["moonrakerJobId"] = completed.job_id
                if self._job_registry:
                    mapping = self._job_registry.find_by_moonraker_job_id(completed.job_id)
                    if mapping:
                        data["printJobId"] = mapping.print_job_id
            if completed.start_time is not None:
                data["printStartTime"] = completed.start_time
            if completed.end_time is not None:
                data["printEndTime"] = completed.end_time
        if print_file:
            data["printFile"] = print_file
        if self._on_timelapse_ready is not None:
            try:
                self._on_timelapse_ready(data)
            except Exception:
                LOGGER.exception("Timelapse ready callback failed")

    def _build_alert_events_payload(
        self, events: list[Event]
    ) -> Dict[str, Any]:
        """Build events channel payload from Event objects."""
        return {"items": [e.to_dict() for e in events]}
