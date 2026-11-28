"""Selectors that compose channel payloads for the telemetry pipeline."""

from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Dict, FrozenSet, List, Optional, Sequence

from ..config import extruder_index, is_core_sensor, is_extruder_object

from .state_engine import PrinterContext, resolve_printer_state
from .state_store import MoonrakerStateStore, SectionSnapshot
from .trackers import HeaterMonitor, SessionInfo, heater_is_heating


LOGGER = logging.getLogger(__name__)


def _normalize_dual_carriage_mode(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    normalized = value.strip().upper()
    return normalized or None


def _build_toolhead_payload(
    store: MoonrakerStateStore,
) -> Optional[Dict[str, Any]]:
    """Build the optional ``toolhead`` status block (active tool).

    Reports which extruder is currently selected (``toolhead.extruder``) so the
    cloud can highlight the active tool on multi-toolhead machines (IDEX,
    multi-extruder, toolchangers). Single-nozzle printers simply report
    ``activeExtruder: "extruder"`` / ``activeToolIndex: 0``. On IDEX machines a
    ``dualCarriageMode`` (PRIMARY/COPY/MIRROR/INACTIVE) is added from the Klipper
    ``dual_carriage`` object. See proposal multi-toolhead-klipper-support.md.

    Only ``toolhead.extruder`` is consumed, so high-frequency toolhead position
    updates do not alter the status contract hash (no status spam).
    """
    toolhead_snapshot = store.get("toolhead")
    if toolhead_snapshot is None:
        return None
    active_extruder = toolhead_snapshot.data.get("extruder")
    if not isinstance(active_extruder, str) or not active_extruder:
        return None

    payload: Dict[str, Any] = {"activeExtruder": active_extruder}
    if is_extruder_object(active_extruder):
        payload["activeToolIndex"] = extruder_index(active_extruder)

    dual_carriage_mode = _resolve_dual_carriage_mode(store)
    if dual_carriage_mode is not None:
        payload["dualCarriageMode"] = dual_carriage_mode

    return payload


def _resolve_dual_carriage_mode(
    store: MoonrakerStateStore,
) -> Optional[str]:
    """Resolve the IDEX dual-carriage duplication mode, if any.

    Reads the Klipper ``dual_carriage`` status object. Standard IDEX kinematics
    (cartesian / hybrid_corexy / hybrid_corexz) expose ``carriage_0`` and
    ``carriage_1`` mode strings; ``generic_cartesian`` exposes a ``carriages``
    map. The dual carriage (carriage 1) is the one that can enter COPY/MIRROR
    duplication, so we report its mode. Values are PRIMARY | COPY | MIRROR |
    INACTIVE (Klipper Status Reference). Returns ``None`` when the machine has
    no dual carriage — graceful degradation for non-IDEX printers.
    """
    snapshot = store.get("dual_carriage")
    if snapshot is None:
        return None
    data = snapshot.data

    # Standard IDEX kinematics: carriage_1 is the dual carriage.
    mode = data.get("carriage_1")
    if isinstance(mode, str) and mode:
        return mode.upper()

    # generic_cartesian: a {carriage_name: mode} map. COPY / MIRROR are explicit,
    # but PRIMARY / INACTIVE are ambiguous without knowing which carriage is the
    # dual carriage. Use the active extruder as a tie-breaker for the common two-
    # carriage IDEX case; otherwise prefer omission over a false PRIMARY.
    carriages = data.get("carriages")
    if isinstance(carriages, dict):
        modes_by_name = {
            name: normalized
            for name, value in carriages.items()
            if isinstance(name, str)
            for normalized in [_normalize_dual_carriage_mode(value)]
            if normalized is not None
        }
        modes = set(modes_by_name.values())
        for special in ("COPY", "MIRROR"):
            if special in modes:
                return special

        if modes == {"PRIMARY"}:
            return "PRIMARY"
        if modes == {"INACTIVE"}:
            return "INACTIVE"

        if modes == {"PRIMARY", "INACTIVE"}:
            toolhead_snapshot = store.get("toolhead")
            active_extruder = (
                toolhead_snapshot.data.get("extruder")
                if toolhead_snapshot is not None
                else None
            )
            if isinstance(active_extruder, str):
                normalized_extruder = active_extruder.strip().lower()
                if normalized_extruder == "extruder":
                    return "INACTIVE"
                if normalized_extruder == "extruder1":
                    return "PRIMARY"
    return None


class StatusSelector:
    def __init__(self, *, heartbeat_seconds: int = 60) -> None:
        self._heartbeat_seconds = heartbeat_seconds
        self._last_contract_hash: Optional[str] = None
        self._last_updated: Optional[datetime] = None
        self._last_emitted_at: Optional[datetime] = None

    def update_heartbeat_seconds(self, heartbeat_seconds: int) -> None:
        self._heartbeat_seconds = heartbeat_seconds
        self._last_contract_hash = None

    def reset(self) -> None:
        self._last_contract_hash = None
        self._last_updated = None
        self._last_emitted_at = None

    def build(
        self,
        store: MoonrakerStateStore,
        session: SessionInfo,
        heater_monitor: HeaterMonitor,
        observed_at: datetime,
    ) -> Optional[Dict[str, Any]]:
        print_stats_snapshot = store.get("print_stats")
        display_status_snapshot = store.get("display_status")
        printer_snapshot = store.get("printer")
        state = session.raw_state
        if state is None and print_stats_snapshot is not None:
            state = print_stats_snapshot.data.get("state")

        # Check if klippy is in shutdown state
        is_shutdown = False
        shutdown_message: Optional[str] = None
        if printer_snapshot is not None:
            is_shutdown = printer_snapshot.data.get("is_shutdown", False)
            if is_shutdown:
                shutdown_message = printer_snapshot.data.get("state_message")

        context = PrinterContext(
            observed_at=observed_at,
            idle_state=session.idle_timeout_state,
            timelapse_paused=session.timelapse_paused,
            # has_active_job is only used for UI display, not state determination
            has_active_job=session.has_active_job,
        )

        phase = resolve_printer_state(state, context)

        # Override phase to Error when klippy is shutdown.
        # This ensures UI displays error state regardless of what print_stats.state
        # says, since Moonraker may send stale print_stats updates after shutdown.
        if is_shutdown:
            phase = "Error"

        # Note: We follow Mainsail's pattern of trusting print_stats.state directly.
        # Unlike previous implementation, we do NOT override phase based on job_status
        # from notify_history_changed. Instead, we query print_stats on history events
        # (both action:added and action:finished) to get the authoritative state.
        # This avoids complex override logic and race conditions between history events
        # and state updates.

        lifecycle: Dict[str, Any] = {
            "phase": phase,
            "isHeating": heater_monitor.is_actively_heating(),
            "hasActiveJob": session.has_active_job,
            "isShutdown": is_shutdown,
        }

        # Reason priority: shutdown message > session message > display message
        if is_shutdown and shutdown_message:
            lifecycle["reason"] = shutdown_message
        elif session.message:
            lifecycle["reason"] = session.message
        elif display_status_snapshot is not None:
            candidate = display_status_snapshot.data.get("message")
            if isinstance(candidate, str):
                cleaned = candidate.strip()
                if cleaned and _should_use_display_message(cleaned, session):
                    lifecycle["reason"] = cleaned

        status: Dict[str, Any] = {
            "lifecycle": lifecycle,
        }

        toolhead_payload = _build_toolhead_payload(store)
        if toolhead_payload:
            status["toolhead"] = toolhead_payload

        estimated_remaining = session.remaining_seconds
        if estimated_remaining is None and print_stats_snapshot is not None:
            total_duration = _to_float(print_stats_snapshot.data.get("total_duration"))
            elapsed_duration = _to_float(
                print_stats_snapshot.data.get("print_duration")
            )
            if (
                total_duration is not None
                and elapsed_duration is not None
                and total_duration >= elapsed_duration
            ):
                estimated_remaining = max(int(total_duration - elapsed_duration), 0)

        job_payload = _build_job_payload(session)
        if job_payload:
            status["job"] = job_payload
            if estimated_remaining is not None:
                progress_section = job_payload.setdefault("progress", {})
                progress_section["estimatedTimeRemainingSeconds"] = estimated_remaining

        print_params = _build_print_parameters(store)
        if print_params:
            status["printParameters"] = print_params

        status["cadence"] = {
            "heartbeatSeconds": self._heartbeat_seconds,
            "watchWindowActive": False,
        }

        contract_hash = self._build_contract_hash(status)
        heartbeat_due = self._last_emitted_at is None or (
            observed_at - self._last_emitted_at
        ) >= timedelta(seconds=self._heartbeat_seconds)
        has_meaningful_change = contract_hash != self._last_contract_hash

        if not has_meaningful_change and not heartbeat_due:
            return None

        if has_meaningful_change:
            self._last_contract_hash = contract_hash
            self._last_updated = observed_at

        last_updated = self._last_updated or observed_at

        status["lastUpdated"] = last_updated.replace(microsecond=0).isoformat()
        self._last_emitted_at = observed_at

        return status

    def _build_contract_hash(self, payload: Dict[str, Any]) -> str:
        time_keys = {
            "elapsedSeconds",
            "estimatedTimeRemainingSeconds",
            "lastUpdated",
        }

        def sanitize(value: Any) -> Any:
            if isinstance(value, dict):
                result: Dict[str, Any] = {}
                for key, inner in value.items():
                    if key in time_keys:
                        continue
                    result[key] = sanitize(inner)
                return result
            if isinstance(value, list):
                return [sanitize(item) for item in value]
            return value

        sanitized = sanitize(payload)
        return json.dumps(sanitized, sort_keys=True, default=str)


@dataclass
class _SensorState:
    value: Optional[float]
    target: Optional[float]
    status: str
    last_updated: datetime


class SensorFilter:
    """Decides which Moonraker sensor objects should be reported.

    Resolution order (per-sensor):
    1. Denylist always wins — if a sensor is denied, it is excluded.
    2. Core sensors (extruder*, heater_bed, fan) are included by default.
    3. If allowlist is non-empty, only core + allowed sensors pass.
    4. If allowlist is empty, only core sensors pass (custom sensors require
       explicit opt-in via the allowlist).

    Hard caps (applied to the final list):
    - ``max_custom_sensors`` limits how many non-core sensors are reported.
    - ``max_sensor_count`` limits the total number of sensors (core + custom).
    Core sensors are never dropped by hard caps; only custom sensors are
    truncated when limits are exceeded.
    """

    def __init__(
        self,
        *,
        allowlist: Sequence[str] = (),
        denylist: Sequence[str] = (),
        max_custom_sensors: int = 0,
        max_sensor_count: int = 6,
    ) -> None:
        self._allowlist: FrozenSet[str] = frozenset(allowlist)
        self._denylist: FrozenSet[str] = frozenset(denylist)
        self._use_allowlist = len(self._allowlist) > 0
        self._max_custom_sensors = max_custom_sensors
        self._max_sensor_count = max_sensor_count
        self._last_dropped_count: int = 0

    def is_allowed(self, sensor_name: str) -> bool:
        """Return True if the sensor should be reported."""
        if sensor_name in self._denylist:
            return False
        if is_core_sensor(sensor_name):
            return True
        if self._use_allowlist:
            return sensor_name in self._allowlist
        # Empty allowlist = core sensors only (explicit opt-in required)
        return False

    def apply_hard_cap(
        self, sensors: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Enforce tier-based hard caps on the collected sensor list.

        Separates sensors into core (always kept) and custom, then truncates
        custom sensors to ``max_custom_sensors``.  If the total still exceeds
        ``max_sensor_count``, further custom sensors are dropped.

        Custom sensors are kept in their original (alphabetical) order so the
        result is deterministic.
        """

        core: List[Dict[str, Any]] = []
        custom: List[Dict[str, Any]] = []
        for sensor in sensors:
            source_object = sensor.get("sourceObject", "")
            if is_core_sensor(source_object):
                core.append(sensor)
            else:
                custom.append(sensor)

        # Cap 1: limit custom sensors
        custom = custom[: self._max_custom_sensors]

        # Cap 2: limit total count (drop excess custom sensors)
        total_budget = max(self._max_sensor_count - len(core), 0)
        custom = custom[:total_budget]

        result = core + custom
        dropped = len(sensors) - len(result)
        if dropped != self._last_dropped_count:
            if dropped > 0:
                LOGGER.debug(
                    "Hard cap dropped %d sensors (max_custom=%d, max_total=%d)",
                    dropped,
                    self._max_custom_sensors,
                    self._max_sensor_count,
                )
            elif self._last_dropped_count > 0:
                LOGGER.debug("Hard cap no longer dropping sensors")
            self._last_dropped_count = dropped
        return result


class SensorsSelector:
    def __init__(self, *, sensor_filter: Optional[SensorFilter] = None) -> None:
        self._sensor_state: Dict[str, _SensorState] = {}
        self._last_contract_hash: Optional[str] = None
        self._sensor_filter = sensor_filter or SensorFilter()
        self._pin_pwm_config: Dict[str, bool] = {}

    def update_pin_pwm_config(self, config: Dict[str, bool]) -> None:
        """Set the PWM capability map for output pins.

        Keys are Moonraker object names (e.g. 'output_pin caselight').
        Values indicate whether the pin supports PWM (True) or is binary (False).
        Klipper default is ``pwm: false`` (binary).
        """
        self._pin_pwm_config = config

    def update_sensor_filter(self, sensor_filter: SensorFilter) -> None:
        """Replace the active sensor filter and invalidate cached state.

        Called when cloud config changes the allowlist/denylist so that
        subsequent :meth:`build` calls use the new filter immediately.
        """
        self._sensor_filter = sensor_filter
        # Force next build() to emit even if sensor values haven't changed,
        # because the set of reported sensors may have changed.
        self._last_contract_hash = None

    def reset(self) -> None:
        self._sensor_state.clear()
        self._last_contract_hash = None

    def build(
        self,
        store: MoonrakerStateStore,
        *,
        mode: str,
        interval_seconds: float,
        watch_window_expires: Optional[datetime],
        observed_at: datetime,
        force_emit: bool = False,
    ) -> Optional[Dict[str, Any]]:
        sensors = self._collect_sensors(store)
        cadence: Dict[str, Any] = {
            "mode": mode,
            "intervalSeconds": interval_seconds,
        }
        if watch_window_expires is not None:
            cadence["watchWindowExpires"] = watch_window_expires.replace(
                microsecond=0
            ).isoformat()

        payload = {
            "cadence": cadence,
            "sensors": sensors,
        }

        # Only hash the sensors data for deduplication.
        # Cadence metadata (mode, intervalSeconds, watchWindowExpires) changes frequently
        # and should not trigger re-emission if sensor values haven't changed.
        contract_hash = json.dumps(sensors, sort_keys=True, default=str)
        if not force_emit and contract_hash == self._last_contract_hash:
            return None

        self._last_contract_hash = contract_hash
        return payload

    def _collect_sensors(self, store: MoonrakerStateStore) -> List[Dict[str, Any]]:
        sensors: List[Dict[str, Any]] = []
        seen_channels: set[str] = set()

        for section in store.iter_sections():
            channel = _get_channel_name(section.name)
            if channel is None:
                continue

            if not self._sensor_filter.is_allowed(section.name):
                continue

            payload, state = self._build_sensor_payload(channel, section)
            sensors.append(payload)
            self._sensor_state[channel] = state
            seen_channels.add(channel)

        for channel in list(self._sensor_state.keys()):
            if channel not in seen_channels:
                self._sensor_state.pop(channel)

        sensors.sort(key=lambda entry: entry["channel"])
        sensors = self._sensor_filter.apply_hard_cap(sensors)
        return sensors

    def _build_sensor_payload(
        self,
        channel: str,
        section: SectionSnapshot,
    ) -> tuple[Dict[str, Any], _SensorState]:
        sensor_type = _infer_sensor_type(section.name)
        unit = _infer_unit(sensor_type)

        value: Optional[float] = None
        target: Optional[float] = None

        if _is_fan_type(sensor_type):
            # Fan speed is 0.0-1.0, convert to percent (0-100)
            value = _round_fan_speed(section.data.get("speed"))
        elif sensor_type == "led":
            value = _extract_led_brightness(section.data)
        elif sensor_type == "filamentSensor":
            detected = section.data.get("filament_detected")
            value = 1.0 if detected else 0.0
        elif sensor_type == "outputPin":
            raw = section.data.get("value")
            value = _round_fan_speed(raw)  # 0.0-1.0 → 0-100%
            is_pwm = self._pin_pwm_config.get(section.name, False)
        else:
            # Temperature-based sensors
            raw_value = section.data.get("temperature")
            if raw_value is None:
                raw_value = section.data.get("value")
            value = _round_sensor_value(sensor_type, raw_value)
            target = _round_sensor_value(sensor_type, section.data.get("target"))

        status = _normalise_sensor_state(section.data.get("state"))

        previous = self._sensor_state.get(channel)
        signature = (value, target, status)
        if previous and (previous.value, previous.target, previous.status) == signature:
            last_updated = previous.last_updated
        else:
            last_updated = section.observed_at
            previous = _SensorState(
                value=value,
                target=target,
                status=status,
                last_updated=last_updated,
            )

        payload: Dict[str, Any] = {
            "channel": channel,
            "type": sensor_type,
            "unit": unit,
            "value": value,
            "sourceObject": section.name,
            **({"target": target} if target is not None else {}),
            "status": status,
            "lastUpdated": last_updated.replace(microsecond=0).isoformat(),
        }

        if sensor_type == "heater":
            # Per-tool heating flag (proposal G8): lets the UI show which
            # specific nozzle/bed is warming up, not just an aggregate.
            payload["isHeating"] = heater_is_heating(value, target)

        if sensor_type == "outputPin":
            payload["pwm"] = is_pwm  # noqa: F821 — assigned in outputPin branch above

        return payload, previous


class EventsSelector:
    """Selector for the events channel payload (command ack events).

    This selector builds the events channel payload from command state events
    (drained from EventCollector._pending). These are system events for UI
    feedback, not user-facing business events.

    Note: The cadence values (max_per_second, max_per_minute) are metadata
    included in the payload for consumer information only.

    Rate limiting strategy for events channel:
    - Command ack events: No rate limiting (frequency limited by user interaction)
    - P0/P1 business events: Token bucket in EventCollector.harvest()
    - Events channel bypasses cadence controller entirely

    Both event types are merged in TelemetryOrchestrator.build_payloads()
    and share the same MQTT topic, distinguished by eventName field.
    """

    def __init__(self, *, max_per_second: int = 1, max_per_minute: int = 20) -> None:
        self._max_per_second = max(0, max_per_second)
        self._max_per_minute = max(0, max_per_minute)

    def update_rate_limits(self, *, max_per_second: int, max_per_minute: int) -> None:
        self._max_per_second = max(0, max_per_second)
        self._max_per_minute = max(0, max_per_minute)

    def build(
        self,
        *,
        events: List[Dict[str, Any]],
        observed_at: datetime,
    ) -> Optional[Dict[str, Any]]:
        if not events:
            return None

        return {
            "cadence": {
                "maxPerSecond": self._max_per_second,
                "maxPerMinute": self._max_per_minute,
            },
            "items": events,
        }


def _build_print_parameters(
    store: MoonrakerStateStore,
) -> Optional[Dict[str, Any]]:
    """Build printParameters section from gcode_move data.

    Always emitted when gcode_move data is available (not gated by active job).
    Speed/flow factors are reported as integer percentages (e.g. 1.0 → 100).
    Z offset is reported in mm with 3 decimal precision.
    """
    gcode_move = store.get("gcode_move")
    if gcode_move is None:
        return None

    params: Dict[str, Any] = {}

    speed_factor = _to_float(gcode_move.data.get("speed_factor"))
    if speed_factor is not None:
        params["speedPercent"] = int(round(speed_factor * 100))

    extrude_factor = _to_float(gcode_move.data.get("extrude_factor"))
    if extrude_factor is not None:
        params["flowPercent"] = int(round(extrude_factor * 100))

    homing_origin = gcode_move.data.get("homing_origin")
    if isinstance(homing_origin, (list, tuple)) and len(homing_origin) > 2:
        z_val = _to_float(homing_origin[2])
        if z_val is not None:
            params["zOffsetMm"] = round(z_val, 3)

    return params if params else None


def _build_job_payload(session: SessionInfo) -> Optional[Dict[str, Any]]:
    """Build job payload for status channel.

    Returns None when session_id is None (no active job).
    This ensures UI clears job info when print ends.
    """
    if not session.session_id:
        return None

    payload: Dict[str, Any] = {
        "sessionId": session.session_id,
    }

    # Include moonrakerJobId (raw value like "0003BB") for backend matching.
    # This allows NexusService to match thumbnail updates using the same ID
    # stored in the PrintJob database record, without requiring Agent-side
    # mapping of cloud PrintJobIds.
    if session.moonraker_job_id:
        payload["moonrakerJobId"] = session.moonraker_job_id

    if session.job_name:
        payload["name"] = session.job_name

    if session.progress_percent is not None:
        payload["progressPercent"] = max(
            0,
            min(100, int(math.floor(session.progress_percent))),
        )

    layers: Dict[str, int] = {}
    if session.layer_current is not None:
        layers["current"] = session.layer_current
    if session.layer_total is not None:
        layers["total"] = session.layer_total
    if layers:
        payload["layers"] = layers

    payload["progress"] = {
        "elapsedSeconds": session.elapsed_seconds or 0,
        "estimatedTimeRemainingSeconds": session.remaining_seconds or 0,
    }

    if session.message:
        payload["message"] = session.message

    # Note: thumbnailUrl is no longer sent in status telemetry.
    # Thumbnail URLs are now pushed via dedicated SignalR notifications
    # after upload is confirmed through the ACK mechanism.

    return payload


def _should_use_display_message(message: str, session: SessionInfo) -> bool:
    normalized = message.lower()
    redundant = {"printing", "resuming", "pausing", "paused", "idle", "ready", "busy"}
    terminal_states = {
        "cancelled",
        "canceled",
        "completed",
        "complete",
        "error",
        "failed",
        "aborted",
    }

    if normalized.startswith("klippy ready"):
        return False

    if not session.has_active_job and normalized in redundant:
        return False

    if session.raw_state in terminal_states and normalized in redundant:
        return False

    if session.job_status in terminal_states and normalized in redundant:
        return False

    if session.idle_timeout_state in {"idle", "ready"} and normalized in redundant:
        return False

    return True


# ── Sensor type registry ─────────────────────────────────────────────────
#
# Single source of truth for mapping Moonraker object names to sensor
# metadata (type, unit, value field).  All helper functions below derive
# their answers from this registry, eliminating the growing if-chain
# anti-pattern and ensuring fan variants are never silently dropped.
#
# Each entry is (prefix, exact_match, sensor_type, unit, value_field).
# Order matters — first match wins.

_SENSOR_TYPE_REGISTRY: tuple[tuple[str, bool, str, str, str], ...] = (
    # Heaters (temperature-based, controllable target)
    ("heater_bed",          True,  "heater",         "celsius", "temperature"),
    ("heater_generic ",     False, "heater",         "celsius", "temperature"),
    ("extruder",            False, "heater",         "celsius", "temperature"),
    # Temperature sensors (read-only)
    ("temperature_sensor ", False, "sensor",         "celsius", "temperature"),
    # Temperature-controlled fans (temperature-based, controllable target)
    ("temperature_fan ",    False, "temperatureFan", "celsius", "temperature"),
    # User-controllable fans (speed-based)
    ("fan_generic ",        False, "fan",            "percent", "speed"),
    # Auto-controlled fans (speed-based, NOT user-controllable)
    ("heater_fan ",         False, "controllerFan",  "percent", "speed"),
    ("controller_fan ",     False, "controllerFan",  "percent", "speed"),
    # Part cooling fan (speed-based, controllable via M106/M107)
    ("fan",                 True,  "fan",            "percent", "speed"),
    # LED devices (brightness-based, controllable)
    ("neopixel ",           False, "led",            "brightness", "color_data"),
    ("dotstar ",            False, "led",            "brightness", "color_data"),
    ("led ",                False, "led",            "brightness", "color_data"),
    # Filament sensors (boolean, read-only)
    ("filament_switch_sensor ", False, "filamentSensor", "boolean", "filament_detected"),
    ("filament_motion_sensor ", False, "filamentSensor", "boolean", "filament_detected"),
    # Output pins (float 0-1, controllable)
    ("output_pin ",         False, "outputPin",      "percent", "value"),
)

_EXCLUDED_OBJECTS: frozenset[str] = frozenset({"temperatures", "toolhead"})

_FAN_TYPES: frozenset[str] = frozenset({"fan", "controllerFan"})
_PERCENT_TYPES: frozenset[str] = frozenset({"fan", "controllerFan", "outputPin"})


def _match_registry_entry(
    name: str,
) -> Optional[tuple[str, bool, str, str, str]]:
    """Return the first matching registry entry for *name*, or None."""
    for entry in _SENSOR_TYPE_REGISTRY:
        prefix, exact, *_ = entry
        if exact:
            if name == prefix:
                return entry
        else:
            if name.startswith(prefix):
                return entry
    return None


def _get_channel_name(name: str) -> Optional[str]:
    """Get the channel name from a Moonraker object name.

    Returns the original Moonraker object name as the channel identifier,
    or None if this object type should be excluded from sensors.

    The UI layer is responsible for formatting these names for display.
    """
    if name in _EXCLUDED_OBJECTS:
        return None
    entry = _match_registry_entry(name)
    return name if entry is not None else None


def _infer_sensor_type(name: str) -> str:
    """Infer sensor type from Moonraker object name.

    Types returned:
    - 'heater': extruder, heater_bed, heater_generic (can set target)
    - 'temperatureFan': temperature_fan (can set target temperature)
    - 'sensor': temperature_sensor (read-only temperature)
    - 'fan': part cooling fan / fan_generic (speed-based, controllable)
    - 'controllerFan': heater_fan / controller_fan (speed-based, NOT user-controllable)
    """
    entry = _match_registry_entry(name)
    return entry[2] if entry else "sensor"


def _is_fan_type(sensor_type: str) -> bool:
    """Check if sensor type is a fan (speed-based, not temperature-based)."""
    return sensor_type in _FAN_TYPES


def _infer_unit(sensor_type: str) -> str:
    """Determine the unit based on sensor type."""
    if sensor_type in _PERCENT_TYPES:
        return "percent"
    if sensor_type == "led":
        return "brightness"
    if sensor_type == "filamentSensor":
        return "boolean"
    return "celsius"


def _normalise_sensor_state(status: Any) -> str:
    if isinstance(status, str) and status:
        return status
    return "ok"


def _round_sensor_value(sensor_type: str, value: Any) -> Optional[float]:
    numeric = _to_float(value)
    if numeric is None:
        return None
    # All temperature sensors floor to whole numbers (204.9 -> 204)
    return float(math.floor(numeric))


def _round_fan_speed(value: Any) -> Optional[float]:
    """Round fan speed to integer percentage (0-100)."""
    numeric = _to_float(value)
    if numeric is None:
        return None
    # Convert 0.0-1.0 to 0-100 and round to nearest integer (0.505 -> 51%)
    return float(round(numeric * 100))


def _extract_led_brightness(data: Any) -> Optional[float]:
    """Extract overall brightness (0-100%) from LED color_data.

    Klipper's neopixel/dotstar/led objects expose `color_data` as a list
    of per-LED RGBW tuples: [[R, G, B, W], ...].  We average the white
    channel (index 3) across all LEDs and convert 0.0-1.0 to 0-100%.
    If no white channel exists (RGB-only), we use the max of RGB per LED
    and average across LEDs.
    """
    color_data = data.get("color_data") if isinstance(data, dict) else None
    if not isinstance(color_data, list) or len(color_data) == 0:
        return None

    total = 0.0
    count = 0
    for led in color_data:
        if not isinstance(led, (list, tuple)) or len(led) < 3:
            continue
        if len(led) >= 4:
            brightness = _to_float(led[3])  # white channel
        else:
            brightness = max(
                _to_float(led[0]) or 0.0,
                _to_float(led[1]) or 0.0,
                _to_float(led[2]) or 0.0,
            )
        if brightness is not None:
            total += brightness
            count += 1

    if count == 0:
        return None
    return float(round((total / count) * 100))


def _to_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


# =============================================================================
# ObjectsSelector - Exclude Object Channel (ADR-0016)
# =============================================================================


@dataclass
class ObjectDefinition:
    """A single object definition from Klipper's exclude_object module."""

    name: str
    center: Optional[List[float]] = None
    polygon: Optional[List[List[float]]] = None


@dataclass
class ObjectsPayloadResult:
    """Result from ObjectsSelector.build() with payload and delta flag.
    
    The is_delta flag indicates whether the payload is a delta update
    (missing definitions) that requires NexusService to merge with
    the previous full payload.
    """
    payload: Dict[str, Any]
    is_delta: bool


class ObjectsSelector:
    """Selector for the objects channel payload (ADR-0016: Exclude Object).

    Builds the objects channel payload from Moonraker's exclude_object state.
    This channel provides object definitions, exclusion status, and current
    object for the exclude object UI feature.

    Only produces output when:
    1. exclude_object is configured in Klipper
    2. Objects are defined (during active print with labeled objects)

    The channel uses kind="full" for updates and kind="reset" on print end.
    
    Bandwidth optimization:
    - First publish includes full definitions (with polygon data)
    - Subsequent publishes omit definitions unless they change
    - Client should cache definitions and use cached version when omitted
    """

    def __init__(self) -> None:
        self._previous_payload: Optional[Dict[str, Any]] = None
        self._has_published: bool = False
        self._definitions_sent: bool = False
        self._last_definitions: Optional[List[Dict[str, Any]]] = None

    def reset(self) -> None:
        """Reset selector state (e.g., on print end or reconnection)."""
        self._previous_payload = None
        self._has_published = False
        self._definitions_sent = False
        self._last_definitions = None

    def build(
        self,
        store: MoonrakerStateStore,
        *,
        observed_at: datetime,
    ) -> Optional[ObjectsPayloadResult]:
        """Build objects channel payload from exclude_object state.

        Args:
            store: Moonraker state store with current printer state.
            observed_at: Observation timestamp.

        Returns:
            ObjectsPayloadResult with payload and is_delta flag, or None if no objects defined or no change.
            When is_delta=True, the payload omits definitions and NexusService should merge with previous.
        """
        exclude_obj_snapshot = store.get("exclude_object")

        # No exclude_object data - feature not configured or no objects
        if exclude_obj_snapshot is None:
            # Only log at TRACE level (below DEBUG) - this is very frequent
            return None

        data = exclude_obj_snapshot.data
        objects = data.get("objects", [])

        # No objects defined - don't publish
        if not objects:
            return None

        # Build definitions list

        # Build definitions list
        definitions: List[Dict[str, Any]] = []
        for obj in objects:
            if not isinstance(obj, dict):
                continue
            name = obj.get("name")
            if not name:
                continue

            definition: Dict[str, Any] = {"name": name}
            center = obj.get("center")
            if center and isinstance(center, (list, tuple)) and len(center) >= 2:
                definition["center"] = [float(center[0]), float(center[1])]
            polygon = obj.get("polygon")
            if polygon and isinstance(polygon, list):
                definition["polygon"] = [
                    [float(p[0]), float(p[1])]
                    for p in polygon
                    if isinstance(p, (list, tuple)) and len(p) >= 2
                ]
            definitions.append(definition)

        # Get excluded objects and current object
        excluded = data.get("excluded_objects", [])
        if not isinstance(excluded, list):
            excluded = []
        current = data.get("current_object")
        if current is not None and not isinstance(current, str):
            current = str(current) if current else None

        # Check if definitions changed since last send
        definitions_changed = (
            self._last_definitions is None
            or definitions != self._last_definitions
        )

        # Build payload - only include definitions on first send or when changed
        # This reduces bandwidth as polygon data can be large
        payload: Dict[str, Any] = {
            "excluded": excluded,
            "current": current,
        }

        # Include definitions if:
        # 1. First time sending (not yet sent)
        # 2. Definitions actually changed
        include_definitions = not self._definitions_sent or definitions_changed
        if include_definitions:
            payload["definitions"] = definitions

        # For change detection, we need to compare the "canonical" payload
        # (with definitions) to properly detect excluded/current changes
        canonical_payload = {
            "definitions": definitions,
            "excluded": excluded,
            "current": current,
        }

        # Check if we should publish (change detection)
        if not self.should_publish(self._previous_payload, canonical_payload):
            return None

        # Log what we're publishing
        if include_definitions:
            LOGGER.info(
                "[ObjectsSelector] Publishing objects channel (full): %d definitions, %d excluded, current=%s",
                len(definitions), len(excluded), current
            )
        else:
            LOGGER.info(
                "[ObjectsSelector] Publishing objects channel (delta): %d excluded, current=%s",
                len(excluded), current
            )

        # Update state for next comparison
        self._previous_payload = canonical_payload
        self._has_published = True
        is_delta = not include_definitions
        if include_definitions:
            self._definitions_sent = True
            self._last_definitions = definitions

        return ObjectsPayloadResult(payload=payload, is_delta=is_delta)

    def should_publish(
        self,
        previous: Optional[Dict[str, Any]],
        current: Optional[Dict[str, Any]],
    ) -> bool:
        """Determine if objects channel should be published.

        Publishes when:
        - Objects appear for the first time (print start with labeled objects)
        - excluded list changes (user excluded an object)
        - current object changes (printing moved to different object)

        Args:
            previous: Previous payload (None if never published).
            current: Current payload (None if no objects).

        Returns:
            True if channel should be published.
        """
        # First appearance of objects
        if previous is None and current is not None:
            return True

        # Objects cleared (will be handled by reset, but detect anyway)
        if previous is not None and current is None:
            return True

        # No objects on either side
        if previous is None and current is None:
            return False

        # Check for meaningful changes
        # Note: definitions rarely change, but excluded/current change during print
        return (
            previous.get("excluded") != current.get("excluded")
            or previous.get("current") != current.get("current")
            or previous.get("definitions") != current.get("definitions")
        )

    def needs_reset(self, had_objects: bool, has_objects: bool) -> bool:
        """Determine if a reset should be published.

        Args:
            had_objects: Whether objects were previously published.
            has_objects: Whether objects are currently available.

        Returns:
            True if reset should be published.
        """
        return had_objects and not has_objects
