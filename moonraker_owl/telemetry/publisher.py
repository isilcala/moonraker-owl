"""TelemetryPublisher �?consumes Moonraker updates and forwards
telemetry envelopes to MQTT.

Extracted from ``telemetry/__init__.py`` to reduce module size.
The package ``__init__`` re-exports all public symbols from here.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import gzip
import inspect
import json
import logging
import math
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    Iterable,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Set,
    Tuple,
    TYPE_CHECKING,
)

from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from .. import constants
from ..adapters import MQTTConnectionError
from ..config import OwlConfig
from ..core import deep_merge
from ..identifiers import uuid7
from ..serialization import json_default
from ..tracing import create_traceparent
from .cadence import (
    ChannelCadenceController,
)
from .moonraker_bridge import (
    TelemetrySource,
    discover_moonraker_sensors,
    fetch_output_pin_pwm_config,
    is_heater_object,
    heater_has_target,
)
from .orchestrator import ChannelPayload, TelemetryOrchestrator
from .polling import DEFAULT_POLL_SPECS, PollSpec, PollingScheduler
from .selectors import SensorFilter
from .telemetry_state import TelemetryHasher

if TYPE_CHECKING:
    from ..core.job_registry import PrintJobRegistry

LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Public utilities & exceptions
# ---------------------------------------------------------------------------


class TelemetryConfigurationError(RuntimeError):
    """Raised when required telemetry configuration values are missing."""


# ---------------------------------------------------------------------------
# Internal dataclasses
# ---------------------------------------------------------------------------


@dataclass
class _ChannelPublishState:
    sequence: int = 0


@dataclass
class _RateRequest:
    mode: str
    interval_seconds: float
    requested_at: datetime
    duration_seconds: Optional[int]
    expires_at: Optional[datetime]


@dataclass
class _PendingChannel:
    forced: bool = False
    respect_cadence: bool = False

    def merge(self, *, forced: bool, respect_cadence: bool) -> None:
        self.forced = self.forced or forced
        self.respect_cadence = self.respect_cadence or respect_cadence

    def clone(self) -> "_PendingChannel":
        return _PendingChannel(
            forced=self.forced,
            respect_cadence=self.respect_cadence,
        )


class MQTTClientLike(Protocol):
    def publish(
        self,
        topic: str,
        payload: bytes,
        qos: int = 1,
        retain: bool = False,
        *,
        properties=None,
    ) -> None: ...


class TelemetryPublisher:
    """Consumes Moonraker updates and forwards telemetry envelopes to MQTT."""

    def __init__(
        self,
        config: OwlConfig,
        source: TelemetrySource,
        mqtt: MQTTClientLike,
        *,
        queue_size: int = 500,
        poll_specs: Optional[Iterable[PollSpec]] = None,
        job_registry: Optional["PrintJobRegistry"] = None,
    ) -> None:
        self._config = config
        self._source = source
        self._mqtt = mqtt
        self._job_registry = job_registry

        (
            self._tenant_id,
            self._device_id,
            self._printer_id,
        ) = _resolve_printer_identity(config)

        self._cadence = config.telemetry_cadence

        self._base_topic = constants.MQTTTopics.resolve(
            constants.MQTTTopics.BASE, self._device_id
        )
        _topics = constants.MQTTTopics.for_device(self._device_id)
        self._channel_topics: Dict[str, str] = {
            "status": _topics.status,
            "sensors": _topics.sensors,
            "events": _topics.events,
            "objects": _topics.objects,
        }
        self._channel_qos = {
            "status": 1,
            "sensors": 0,
            "events": 2,
            "objects": 1,
        }
        self._channel_state: Dict[str, _ChannelPublishState] = {
            name: _ChannelPublishState() for name in self._channel_topics
        }
        self._hasher = TelemetryHasher()
        self._cadence_controller = ChannelCadenceController(
            monotonic=time.monotonic,
            hasher=self._hasher,
        )
        self._status_error_snapshot_active = False
        self._status_listeners: list[Callable[[Dict[str, Any]], Any]] = []

        self._min_interval = 0.05
        self._idle_interval = max(0.1, config.telemetry.sensors_interval_seconds)
        self._watch_interval = 1.0
        self._sensors_interval = self._idle_interval
        # Note: events channel does NOT use cadence controller.
        # Rate limiting for events is handled by EventCollector's token bucket algorithm.
        # See EventCollector.harvest() and RateLimitConfig in events.py.
        self._include_fields = _normalise_fields(config.include_fields)
        self._exclude_fields = _normalise_fields(config.exclude_fields)
        self._subscription_objects: dict[str, Optional[list[str]]] = (
            build_subscription_manifest(self._include_fields, self._exclude_fields)
        )
        self._static_manifest_keys = frozenset(self._subscription_objects)
        self._source.set_subscription_objects(self._subscription_objects)

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=max(queue_size, 1))
        self._event = asyncio.Event()
        self._stop_event = asyncio.Event()

        # Declarative polling for objects not covered by subscriptions; the
        # scheduler owns exponential backoff + rate-limited failure logging.
        self._poll_scheduler = PollingScheduler(
            fetch_state=self._source.fetch_printer_state,
            enqueue=self._enqueue,
            stop_event=self._stop_event,
            poll_specs=poll_specs or DEFAULT_POLL_SPECS,
            subscribed_objects=set(self._subscription_objects),
        )
        self._poll_scheduler.build_poll_groups(build_subscription_manifest)
        # Visibility for the intake queue: count dropped snapshots and rate-limit
        # the warning so an overloaded agent reports backpressure without spamming.
        self._queue_dropped_total = 0
        self._queue_dropped_since_warn = 0
        self._last_queue_drop_warn: float = 0.0
        self._queue_drop_warn_interval: float = 30.0
        self._worker: Optional[asyncio.Task[None]] = None
        self._callback_registered = False
        self._pending_payload: Optional[Dict[str, Any]] = None
        self._pending_timer_handle: Optional[asyncio.TimerHandle] = None
        self._pending_channels: Dict[str, _PendingChannel] = {}
        self._force_full_channels_after_reset: Set[str] = set()
        self._active_rate_request: Optional[_RateRequest] = None
        self._last_printer_state: Optional[str] = None
        self._resubscribe_task: Optional[asyncio.Task[None]] = None
        # Serializes start()/stop() so concurrent lifecycle calls cannot leak a
        # worker (two racing start() calls would each build a worker consuming
        # the same queue, and stop() would only cancel one of them).
        self._lifecycle_lock = asyncio.Lock()
        # Strong references for fire-and-forget background tasks — the event
        # loop only holds weak refs, so untracked tasks can be GC'd mid-flight.
        # Drained and cancelled on stop().
        self._background_tasks: set[asyncio.Task[None]] = set()
        # Cache the last listener state we logged so debug output only fires on transitions.
        self._last_listener_state: Optional[Tuple[Optional[str], Optional[str], Optional[str]]] = None
        self._klippy_ready_applied = False
        # Debounce klippy ready queries to prevent rapid-fire during emergency recovery
        self._last_klippy_ready_query_time: float = 0.0
        self._klippy_ready_query_cooldown: float = 0.5  # 500ms cooldown

        # Track last known printer status for determining heartbeat interval
        # (Printing/Paused use shorter interval than Idle)
        self._last_status_status = "Idle"
        self._last_payload_snapshot: Optional[Dict[str, Any]] = None
        self._status_idle_interval = self._cadence.status_idle_interval_seconds
        self._status_active_interval = (
            self._cadence.status_active_interval_seconds
        )
        self._status_min_interval = self._cadence.status_min_interval_seconds
        self._sensors_min_interval = self._cadence.sensors_min_interval_seconds
        self._sensors_force_publish_seconds = self._cadence.sensors_force_publish_seconds
        self._watch_window_expires: Optional[datetime] = None
        self._current_mode = "idle"
        self._bootstrapped = False

        self._sensor_filter = SensorFilter(
            allowlist=config.telemetry.sensor_allowlist,
            denylist=config.telemetry.sensor_denylist,
            max_custom_sensors=config.telemetry.max_custom_sensors,
            max_sensor_count=config.telemetry.max_sensor_count,
        )
        self._orchestrator = TelemetryOrchestrator(
            clock=lambda: datetime.now(timezone.utc),
            cadence=self._cadence,
            job_registry=self._job_registry,
            sensor_filter=self._sensor_filter,
        )
        self._orchestrator.set_sensors_mode(
            mode="idle",
            interval_seconds=self._idle_interval,
            watch_window_expires=None,
        )

        # Timeout for fetching GCode metadata when enriching printStarted events
        self._thumbnail_fetch_timeout_ms = self._cadence.thumbnail_fetch_timeout_ms

        # Agent-Initiated thumbnail uploader (replaces cloud-initiated command flow)
        self._thumbnail_uploader: Optional[Any] = None

        # Emit an initial cadence log to capture baseline configuration.
        self.apply_sensors_rate(
            mode="idle",
            interval_seconds=self._idle_interval,
            duration_seconds=None,
            requested_at=datetime.now(timezone.utc),
        )

        # Timelapse polling task for fallback detection
        self._timelapse_poll_task: Optional[asyncio.Task[None]] = None
        self._timelapse_poll_interval: float = self._cadence.timelapse_poll_interval_seconds

        # Agent-Initiated timelapse uploader (replaces cloud-initiated command flow)
        self._timelapse_uploader: Optional[Any] = None

    def set_thumbnail_uploader(self, uploader: Any) -> None:
        """Set the ThumbnailUploader for Agent-Initiated HTTP upload.

        When set, printStarted thumbnail detection triggers the uploader's
        schedule_upload() method instead of only storing info for the
        cloud-initiated command flow.
        """
        self._thumbnail_uploader = uploader

    def set_timelapse_uploader(self, uploader: Any) -> None:
        """Set the TimelapseUploader for Agent-Initiated HTTP upload.

        When set, the orchestrator's timelapse-ready callback will invoke
        the uploader's schedule_upload() method instead of only emitting
        the TIMELAPSE_READY MQTT event.

        Args:
            uploader: TimelapseUploader instance (or None to disable).
        """
        self._timelapse_uploader = uploader
        if uploader is not None:
            self._orchestrator.set_timelapse_ready_callback(self._on_timelapse_ready)
        else:
            self._orchestrator.set_timelapse_ready_callback(None)

    def _on_timelapse_ready(self, data: Dict[str, Any]) -> None:
        """Callback invoked by orchestrator when timelapse is ready.

        Routes the timelapse event data to the TimelapseUploader for
        Agent-Initiated HTTP upload. The TIMELAPSE_READY MQTT event is
        still emitted separately for cloud visibility.
        """
        uploader = self._timelapse_uploader
        if uploader is None:
            LOGGER.warning("TimelapseUploader not configured — skipping upload")
            return

        filename = data.get("filename")
        if not filename:
            LOGGER.warning("Timelapse ready callback missing filename")
            return

        preview_image = data.get("previewImage")
        has_preview = bool(preview_image)

        uploader.schedule_upload(
            file_name=filename,
            moonraker_job_id=data.get("moonrakerJobId"),
            print_start_time=data.get("printStartTime"),
            print_end_time=data.get("printEndTime"),
            has_preview=has_preview,
            preview_filename=preview_image,
        )

    async def start(self, *, preserve_print_state: bool = False) -> None:
        """Start the telemetry publisher.
        
        Args:
            preserve_print_state: If True, preserve the StateStore's print state
                across restart. This is used during token renewal reconnection
                to avoid spurious print:started events when the print is still
                in progress.
        """
        async with self._lifecycle_lock:
            worker = self._worker
            if worker is not None and not worker.done():
                LOGGER.debug("Telemetry publisher already running; start() no-op")
                return
            await self._dispose_worker(remove_callback=True)

            self._loop = asyncio.get_running_loop()
            self._stop_event.clear()
            self._reset_runtime_state(preserve_print_state=preserve_print_state)

            # Discover available heaters and sensors before subscribing
            await self._discover_and_subscribe_sensors()

            await self._prime_initial_state()

            callback_registered = False
            try:
                await self._source.start(self._handle_moonraker_update)
            except ValueError as exc:
                message = str(exc)
                if "callback already registered" not in message.lower():
                    raise
                # Normal re-entry scenario - callback already registered
                callback_registered = True
            else:
                callback_registered = True

            self._callback_registered = callback_registered

            self._worker = asyncio.create_task(self._run())
            self._poll_scheduler.start()
            self._start_timelapse_poller()

    async def _discover_and_subscribe_sensors(self) -> bool:
        """Discover available heaters/sensors and update subscriptions.

        Delegates Moonraker-specific naming logic to
        :func:`discover_moonraker_sensors` in ``moonraker_bridge``.

        Returns ``True`` if the subscription object set changed (so the caller —
        or this method — can trigger a WebSocket resubscribe). When a change is
        detected the resubscribe is issued automatically so newly-discovered
        sensors begin reporting without waiting for an external trigger (P1-13).
        """
        try:
            heater_info = await self._source.fetch_available_heaters()
        except (OSError, asyncio.TimeoutError) as exc:
            LOGGER.warning("Failed to discover heaters/sensors: %s", exc)
            return False

        registered: list[str] | None = None
        try:
            registered = await self._source.fetch_registered_objects()
        except (OSError, asyncio.TimeoutError) as exc:
            LOGGER.debug("Failed to fetch registered objects: %s", exc)

        objects_before = set(self._subscription_objects)

        added = discover_moonraker_sensors(
            self._source,
            heater_info,
            self._subscription_objects,
            self._sensor_filter,
            registered_objects=registered,
            static_objects=self._static_manifest_keys,
        )

        changed = added or set(self._subscription_objects) != objects_before
        if added:
            LOGGER.debug(
                "Discovered %d sensors: %s",
                len(added),
                ", ".join(added),
            )
        if changed:
            self._source.set_subscription_objects(self._subscription_objects)

        # Fetch PWM config for output pins so the sensor payload includes it
        pin_objects = [
            obj for obj in self._subscription_objects
            if obj.startswith("output_pin ")
        ]
        if pin_objects:
            pin_config = await fetch_output_pin_pwm_config(
                self._source, pin_objects
            )
            if pin_config:
                self._orchestrator.sensors_selector.update_pin_pwm_config(pin_config)

        # Auto-resubscribe when the object set changed so Moonraker starts
        # delivering updates for the newly-tracked sensors immediately (P1-13).
        if changed and hasattr(self._source, "resubscribe"):
            try:
                await self._source.resubscribe()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - defensive logging
                LOGGER.warning(
                    "Failed to resubscribe after sensor discovery change: %s", exc
                )

        return bool(changed)

    async def stop(self) -> None:
        async with self._lifecycle_lock:
            self._stop_event.set()
            self._event.set()

            await self._poll_scheduler.stop()
            await self._cancel_timelapse_poller()

            await self._dispose_worker(remove_callback=True)
            # Removed: Agent no longer sets retained flag, Nexus snapshot provides authoritative state
            self._cancel_pending_timer()
            self._pending_channels.clear()
            resubscribe_task = self._resubscribe_task
            if resubscribe_task is not None:
                resubscribe_task.cancel()
                self._resubscribe_task = None
            await self._cancel_background_tasks()

    async def request_print_state_query(self) -> None:
        """Request an immediate print_stats query to refresh state.

        This method is called by CommandProcessor after executing print control
        commands (pause, resume, cancel) to ensure the state store is updated
        with the actual print_stats.state.

        Moonraker may not push state changes via WebSocket for these commands
        (the notify_status_update may omit print_stats.state if Moonraker
        considers it unchanged at the protocol level). By actively querying,
        we ensure the orchestrator sees the state transition and can complete
        pending commands waiting for state confirmation.

        This implements the ADR-0003 query-on-notification pattern for commands.
        """
        try:
            LOGGER.debug("Querying print_stats after print control command")
            snapshot = await self._source.fetch_printer_state(
                {"print_stats": None}  # None = all fields
            )
            await self._enqueue(snapshot)
        except asyncio.CancelledError:
            raise
        except (OSError, asyncio.TimeoutError) as exc:
            LOGGER.debug("Failed to query print_stats after command: %s", exc)

    @property
    def topic(self) -> str:
        return self._channel_topics["sensors"]

    async def _dispose_worker(self, *, remove_callback: bool = False) -> None:
        worker = self._worker
        if worker is not None:
            if not worker.done():
                worker.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await worker
            self._worker = None

        if remove_callback and self._callback_registered:
            self._source.remove_callback(self._handle_moonraker_update)
            self._callback_registered = False

    async def _prime_initial_state(self) -> None:
        try:
            snapshot = await self._source.fetch_printer_state(
                self._subscription_objects
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            LOGGER.warning("Fetching initial Moonraker state failed: %s", exc)
            return

        await self._enqueue(snapshot)

    async def _handle_moonraker_update(self, payload: Dict[str, Any]) -> None:
        try:
            # Query-on-notification for print_stats (ADR-0003 pattern).
            # Moonraker's notify_status_update does NOT reliably push state changes.
            # Testing confirmed that Moonraker sometimes omits state=printing entirely,
            # jumping directly from standby to error. The notify_history_changed event
            # (action:added) is the only reliable indicator of print start.
            await self._query_print_stats_on_job_start(payload)

            # Query print_stats on klippy ready to get actual state after recovery.
            # The state_store does NOT reset print_stats to standby (to avoid spurious
            # printStarted events), so we must query to refresh the actual state.
            await self._query_print_stats_on_klippy_ready(payload)
        finally:
            # Enqueue the raw notification LAST on the normal path: the queried
            # snapshot then reaches the worker first, so terminal events carry
            # the final print_duration/filament_used (the terminal event is
            # emitted exactly once — a snapshot merged afterwards can never
            # correct it). The finally guarantees the enqueue even when this
            # callback is cancelled mid-query (dispatcher timeout on a slow
            # Moonraker, most likely at print completion): the job_status
            # terminal signal — the most reliable end-of-print source — is
            # never lost, at the acceptable cost of slightly stale stats on
            # that rare path.
            await self._enqueue(payload)

    async def _query_print_stats_on_job_start(self, payload: Dict[str, Any]) -> None:
        """Query print_stats on history events (job start/finish).

        Moonraker optimizes WebSocket notifications by omitting unchanged fields.
        When job lifecycle changes occur via notify_history_changed, the
        print_stats.state may not be pushed via notify_status_update.

        This implements the ADR-0003 query-on-notification pattern for print_stats.
        Following Mainsail's pattern, we query print_stats to get the authoritative
        state rather than inferring it from history_event status.

        Queried on both:
        - action:added - new print started, ensures we get 'printing' state
        - action:finished - print ended, ensures we get terminal state
        """
        method = payload.get("method")
        if method != "notify_history_changed":
            return

        params = payload.get("params")
        if not isinstance(params, list) or not params:
            return

        entry = params[0] if isinstance(params[0], dict) else {}
        action = entry.get("action")

        # Query on job start (action:added) and job finish (action:finished)
        # This ensures print_stats.state is always fresh after lifecycle events
        if action not in ("added", "finished"):
            return

        LOGGER.debug("History event (action:%s), querying print_stats for full state", action)

        try:
            # Query print_stats to get complete state including 'state' field
            snapshot = await self._source.fetch_printer_state(
                {"print_stats": None}  # None = all fields
            )
            # Enqueue the queried state to update store with correct print_stats.state
            await self._enqueue(snapshot)
        except asyncio.CancelledError:
            raise
        except (OSError, asyncio.TimeoutError) as exc:
            LOGGER.debug("Failed to query print_stats on history event: %s", exc)

    async def _query_print_stats_on_klippy_ready(self, payload: Dict[str, Any]) -> None:
        """Query print_stats when klippy becomes ready to get actual state.

        After klippy ready (e.g., emergency stop recovery), we must query for
        the actual print_stats.state rather than inferring it. The state_store
        does NOT reset print_stats to 'standby' on klippy ready to avoid
        causing spurious printStarted events when recovering from emergency stop.

        This ensures we get the actual state:
        - If print was cancelled/errored: we'll get 'error' or 'cancelled'
        - If printer is idle: we'll get 'standby'

        Includes debouncing to prevent rapid-fire queries during emergency
        recovery when multiple klippy ready events may arrive in quick succession.
        """
        method = payload.get("method")
        if not isinstance(method, str):
            return

        normalized_method = method.strip().lower()
        if normalized_method not in {"notify_klippy_ready", "notify_klippy_state"}:
            return

        # For notify_klippy_state, only query if state is "ready"
        if normalized_method == "notify_klippy_state":
            params = payload.get("params")
            if isinstance(params, list) and params:
                state = params[0] if isinstance(params[0], str) else None
                if not state or state.lower() != "ready":
                    return

        # Debounce: skip if we've queried recently
        current_time = time.monotonic()
        if current_time - self._last_klippy_ready_query_time < self._klippy_ready_query_cooldown:
            LOGGER.debug(
                "Skipping klippy ready query (within %.0fms cooldown)",
                self._klippy_ready_query_cooldown * 1000,
            )
            return

        self._last_klippy_ready_query_time = current_time
        LOGGER.debug("Klippy ready, querying print_stats for actual state")

        try:
            # Query print_stats and history to get complete state
            snapshot = await self._source.fetch_printer_state(
                {"print_stats": None, "webhooks": None}
            )
            await self._enqueue(snapshot)
        except asyncio.CancelledError:
            raise
        except (OSError, asyncio.TimeoutError) as exc:
            LOGGER.debug("Failed to query print_stats on klippy ready: %s", exc)

    async def _enqueue(self, payload: Dict[str, Any]) -> None:
        if self._stop_event.is_set():
            return

        # NOTE: Moonraker callbacks execute on the asyncio event loop thread; stateful
        # collaborators rely on this single-threaded access. Revisit if we add
        # background workers that mutate shared state.
        if self._queue.full():
            try:
                self._queue.get_nowait()
                self._queue_dropped_total += 1
                self._queue_dropped_since_warn += 1
                self._warn_queue_drops()
            except asyncio.QueueEmpty:
                pass

        await self._queue.put(payload)
        self._event.set()

    def _warn_queue_drops(self) -> None:
        """Emit a rate-limited WARNING when the intake queue is shedding load.

        Dropping the oldest raw snapshot is safe (``_gather_payloads`` merges
        latest-wins), but a sustained drop rate signals the worker cannot keep
        up, so surface it instead of hiding it behind a debug log.
        """

        now = time.monotonic()
        if now - self._last_queue_drop_warn < self._queue_drop_warn_interval:
            return
        LOGGER.warning(
            "Telemetry intake queue saturated (maxsize=%d): dropped %d snapshot(s) "
            "in last %.0fs, %d total since start",
            self._queue.maxsize,
            self._queue_dropped_since_warn,
            self._queue_drop_warn_interval,
            self._queue_dropped_total,
        )
        self._last_queue_drop_warn = now
        self._queue_dropped_since_warn = 0

    def queue_stats(self) -> Dict[str, int]:
        """Return intake-queue counters for health reporting."""

        return {
            "depth": self._queue.qsize(),
            "maxsize": self._queue.maxsize,
            "dropped_total": self._queue_dropped_total,
        }

    def _track_background_task(self, task: asyncio.Task[None]) -> None:
        """Hold a strong reference to a fire-and-forget task until it completes."""
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    async def _cancel_background_tasks(self) -> None:
        """Cancel all tracked fire-and-forget tasks (called from stop())."""
        # Snapshot: done_callbacks discard from the live set as tasks finish.
        tasks = list(self._background_tasks)
        self._background_tasks = set()

        for task in tasks:
            task.cancel()

        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task

    def _start_timelapse_poller(self) -> None:
        """Start the timelapse polling fallback task."""
        if self._timelapse_poll_task is not None:
            return
        self._timelapse_poll_task = asyncio.create_task(self._timelapse_poll_loop())

    async def _cancel_timelapse_poller(self) -> None:
        """Cancel the timelapse polling task."""
        if self._timelapse_poll_task is None:
            return
        self._timelapse_poll_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._timelapse_poll_task
        self._timelapse_poll_task = None

    async def _timelapse_poll_loop(self) -> None:
        """Poll for timelapse render completion when notify_timelapse_event is unreliable.

        moonraker-timelapse sometimes fails to send the render:success notification.
        When we detect render:running, we start polling the timelapse file list
        to detect when a new .mp4 file appears.
        """
        baseline_captured = False

        while not self._stop_event.is_set():
            try:
                # Check if polling is requested
                if not self._orchestrator.should_poll_timelapse():
                    baseline_captured = False
                    await asyncio.sleep(self._timelapse_poll_interval)
                    continue

                # First poll: capture baseline of existing files
                if not baseline_captured:
                    try:
                        files = await self._source.list_timelapse_files()
                        known_files = {f.get("path", "") for f in files if f.get("path")}
                        self._orchestrator.set_known_timelapse_files(known_files)
                        baseline_captured = True
                        LOGGER.debug(
                            "Timelapse polling baseline: %d files",
                            len(known_files),
                        )
                    except (OSError, asyncio.TimeoutError) as exc:
                        LOGGER.debug("Failed to get timelapse baseline: %s", exc)
                        await asyncio.sleep(self._timelapse_poll_interval)
                        continue

                # Subsequent polls: check for new files
                try:
                    files = await self._source.list_timelapse_files()
                    current_files = {f.get("path", "") for f in files if f.get("path")}

                    new_video = self._orchestrator.check_new_timelapse_file(current_files)
                    if new_video:
                        # Emit the TIMELAPSE_READY event
                        self._orchestrator.emit_timelapse_from_polling(new_video)
                        # Signal event processing
                        self._event.set()
                        baseline_captured = False  # Reset for next timelapse

                except (OSError, asyncio.TimeoutError) as exc:
                    LOGGER.debug("Timelapse poll failed: %s", exc)

                await asyncio.sleep(self._timelapse_poll_interval)

            except asyncio.CancelledError:
                raise
            except Exception:
                LOGGER.exception("Timelapse poll loop error")
                await asyncio.sleep(self._timelapse_poll_interval)

    async def _run(self) -> None:
        loop = self._loop or asyncio.get_running_loop()
        last_sent = 0.0

        pending: Optional[Dict[str, Any]] = None
        pending_overrides: Dict[str, _PendingChannel] = {}

        while not self._stop_event.is_set():
            if pending is None:
                if self._pending_payload is not None:
                    pending = copy.deepcopy(self._pending_payload)
                    pending_overrides = {
                        channel: entry.clone()
                        for channel, entry in self._pending_channels.items()
                    }
                    self._pending_payload = None
                    self._pending_channels.clear()
                    self._cancel_pending_timer()
                else:
                    # Check if any channel needs a heartbeat
                    heartbeat_channels = self._cadence_controller.get_channels_needing_heartbeat()
                    if heartbeat_channels and self._last_payload_snapshot is not None:
                        # Use the last known payload for heartbeat
                        pending = copy.deepcopy(self._last_payload_snapshot)
                        pending_overrides = {
                            channel: _PendingChannel(forced=True)
                            for channel in heartbeat_channels
                        }
                    else:
                        # Wait for events or heartbeat timeout
                        heartbeat_delay = self._cadence_controller.get_next_heartbeat_delay()
                        try:
                            if heartbeat_delay is not None and heartbeat_delay > 0:
                                await asyncio.wait_for(
                                    self._event.wait(),
                                    timeout=heartbeat_delay
                                )
                            else:
                                await self._event.wait()
                        except asyncio.TimeoutError:
                            # Heartbeat timeout - check again at top of loop
                            continue
                        self._event.clear()
                        pending = self._gather_payloads()
                        pending_overrides = {}
                        if pending is None:
                            continue
            else:
                # Check if heartbeat is due while we have pending data
                heartbeat_channels = self._cadence_controller.get_channels_needing_heartbeat()
                if heartbeat_channels:
                    for channel in heartbeat_channels:
                        if channel not in pending_overrides:
                            pending_overrides[channel] = _PendingChannel(forced=True)
                        else:
                            pending_overrides[channel].forced = True

            while not self._stop_event.is_set():
                now = loop.time()
                elapsed = now - last_sent
                if last_sent == 0.0 or elapsed >= self._min_interval:
                    break

                remaining = self._min_interval - elapsed
                try:
                    await asyncio.wait_for(self._event.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    break

                self._event.clear()
                pending = self._gather_payloads(pending)
                if pending is None:
                    pending_overrides = {}
                    break

            if pending is None:
                continue

            pending = self._gather_payloads(pending)
            if pending is None:
                pending_overrides = {}
                continue

            try:
                await self._process_payload(
                    pending,
                    overrides=pending_overrides,
                )
            except Exception:  # pragma: no cover - defensive logging
                LOGGER.exception("Telemetry pipeline failed")

            last_sent = loop.time()
            pending = self._gather_payloads()
            pending_overrides = {}

    def _gather_payloads(
        self, base: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        merged: Optional[Dict[str, Any]] = copy.deepcopy(base) if base else None

        while True:
            try:
                payload = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break

            if merged is None:
                merged = copy.deepcopy(payload)
            else:
                _merge_payload_dicts(merged, payload)

        return merged

    async def _process_payload(
        self,
        payload: Dict[str, Any],
        *,
        overrides: Optional[Dict[str, _PendingChannel]] = None,
    ) -> None:
        self._maybe_expire_watch_window()

        self._orchestrator.ingest(payload)
        listener_snapshot = copy.deepcopy(payload)
        aggregated_status = self._orchestrator.store.as_dict()
        if aggregated_status:
            listener_snapshot.setdefault("result", {})["status"] = copy.deepcopy(
                aggregated_status
            )
        self._notify_status_listeners(listener_snapshot)

        self._handle_klippy_state(payload, aggregated_status)

        has_status = bool(aggregated_status)
        if not self._bootstrapped:
            if has_status:
                self._bootstrapped = True
                LOGGER.info(
                    "Telemetry pipeline bootstrapped after receiving initial Moonraker status"
                )

        if self._bootstrapped and has_status:
            self._last_payload_snapshot = copy.deepcopy(payload)
        elif not self._bootstrapped:
            self._last_payload_snapshot = None

        overrides = overrides or {}
        forced_channels_set = {
            channel
            for channel, entry in overrides.items()
            if entry.forced
        }
        forced_channels_set.update(self._force_full_channels_after_reset)

        frames = self._orchestrator.build_payloads(forced_channels=forced_channels_set)
        if not frames:
            return

        include_raw = bool(self._config.telemetry.include_raw_payload)
        raw_json: Optional[str] = None
        if include_raw:
            raw_json = json.dumps(payload, default=json_default)

        deferred = False
        min_delay: Optional[float] = None

        skipped_pre_bootstrap = False

        for channel, frame in frames.items():
            topic = self._channel_topics.get(channel)
            if topic is None:
                continue

            if not self._bootstrapped and channel != "events":
                skipped_pre_bootstrap = True
                continue

            if channel in self._force_full_channels_after_reset:
                frame.forced = True

            # Events channel bypasses cadence controller entirely.
            # It is purely event-driven with rate limiting handled by EventCollector.
            if channel == "events":
                # Enrich printStarted events with hasThumbnail before publishing
                await self._enrich_print_events(frame.payload)
            else:
                # Status and sensors channels use cadence controller
                override = overrides.get(channel)
                override_forced = override.forced if override else False
                override_respect_cadence = override.respect_cadence if override else False
                force_due_to_reset = channel in self._force_full_channels_after_reset

                decision = self._cadence_controller.evaluate(
                    channel,
                    frame.payload,
                    explicit_force=frame.forced or override_forced or force_due_to_reset,
                    respect_cadence=override_respect_cadence,
                    allow_force_publish=(channel == "sensors"),
                )

                if not decision.should_publish:
                    if decision.delay_seconds is not None:
                        deferred = True
                        if min_delay is None or decision.delay_seconds < min_delay:
                            min_delay = decision.delay_seconds
                        pending_entry = self._pending_channels.get(channel)
                        if pending_entry is None:
                            pending_entry = _PendingChannel()
                            self._pending_channels[channel] = pending_entry
                        enforce_cadence = decision.reason in {"cadence", "forced-rate"}
                        pending_entry.merge(
                            forced=enforce_cadence,
                            respect_cadence=enforce_cadence,
                        )
                    else:
                        self._pending_channels.pop(channel, None)
                    continue

                self._pending_channels.pop(channel, None)

            envelope = self._wrap_envelope(
                channel,
                frame,
                include_raw=include_raw,
                raw_json=raw_json,
            )

            if channel == "status":
                status_body = envelope.get("payload")
                if isinstance(status_body, dict):
                    lifecycle = status_body.get("lifecycle")
                    if isinstance(lifecycle, dict):
                        state_value = lifecycle.get("phase")
                    else:
                        state_value = None
                    if isinstance(state_value, str):
                        normalized_state = state_value.strip()
                        if normalized_state:
                            old_status = self._last_status_status
                            self._last_status_status = state_value
                            state_lower = normalized_state.lower()
                            if state_lower == "error":
                                self._status_error_snapshot_active = True
                            elif self._status_error_snapshot_active:
                                self._status_error_snapshot_active = False
                            # If printer state changed (e.g., Idle -> Printing), 
                            # refresh the channel schedule to update max_interval
                            if old_status != state_value:
                                self._refresh_channel_schedules()

            # Agent never uses retained messages - Nexus snapshot provides authority
            self._publish(channel, topic, envelope, retain=False)
            self._force_full_channels_after_reset.discard(channel)

        if deferred:
            self._store_pending_payload(payload)
            if min_delay is not None:
                self._schedule_cadence_check(min_delay)

        if not self._bootstrapped and skipped_pre_bootstrap:
            self._orchestrator.status_selector.reset()
            self._orchestrator.sensors_selector.reset()

    async def _enrich_print_events(self, events_payload: Dict[str, Any]) -> None:
        """Enrich printStarted events with moonrakerJobId, hasThumbnail, and file metadata.

        This method:
        1. Fetches moonrakerJobId from History API (critical for job correlation)
        2. Fetches GCode metadata to find the thumbnail path
        3. Sets file metadata (gcode_start_byte, gcode_end_byte) for accurate progress calculation
        4. Sets hasThumbnail=true if thumbnail is available
        5. Triggers Agent-Initiated thumbnail upload if uploader is configured

        The moonrakerJobId fetch is critical because WebSocket notifications
        (notify_history_changed) may arrive after print state changes.
        We follow Obico's pattern of querying History API for reliable job correlation.

        Args:
            events_payload: The events channel payload containing an "items" list.
        """
        # Events payload uses "items" key (see EventsSelector.build)
        events = events_payload.get("items")
        if not isinstance(events, list):
            return

        for event in events:
            if not isinstance(event, dict):
                continue

            event_name = event.get("eventName")
            if event_name != "print:started":
                continue

            data = event.get("data")
            if not isinstance(data, dict):
                continue

            filename = data.get("filename")
            if not filename:
                continue

            # === CRITICAL: Fetch moonrakerJobId from History API ===
            # This is more reliable than waiting for notify_history_changed
            # because print state change may be detected before the WebSocket
            # notification arrives. Follows Obico's pattern.
            if not data.get("moonrakerJobId"):
                await self._fetch_and_set_moonraker_job_id(data)

            # Fetch metadata with timeout to get thumbnail paths and file byte ranges
            timeout_seconds = self._thumbnail_fetch_timeout_ms / 1000.0
            try:
                metadata = await asyncio.wait_for(
                    self._source.fetch_gcode_metadata(filename),
                    timeout=timeout_seconds,
                )
                if not metadata:
                    LOGGER.debug(
                        "No metadata found for %s, skipping thumbnail and file metadata",
                        filename,
                    )
                    continue

                # Set file metadata for accurate progress and ETA calculation
                # (Mainsail file-relative progress + Mainsail ETA algorithm)
                gcode_start_byte = metadata.get("gcode_start_byte")
                gcode_end_byte = metadata.get("gcode_end_byte")
                # Slicer metadata for ETA calculation (Mainsail-compatible)
                filament_total = metadata.get("filament_total")  # mm
                slicer_estimated_time = metadata.get("estimated_time")  # seconds
                # Convert estimated_time to int if present (slicer may return float)
                if slicer_estimated_time is not None:
                    try:
                        slicer_estimated_time = int(slicer_estimated_time)
                    except (ValueError, TypeError):
                        slicer_estimated_time = None
                self._orchestrator.session_tracker.set_file_metadata(
                    filename=filename,
                    gcode_start_byte=gcode_start_byte,
                    gcode_end_byte=gcode_end_byte,
                    filament_total=filament_total,
                    slicer_estimated_time=slicer_estimated_time,
                )

                thumbnails = metadata.get("thumbnails", [])
                if not thumbnails:
                    LOGGER.debug(
                        "No thumbnails in metadata for %s",
                        filename,
                    )
                    continue

                # Select the largest thumbnail (best quality)
                thumbnails_sorted = sorted(
                    thumbnails,
                    key=lambda t: t.get("width", 0) * t.get("height", 0),
                    reverse=True,
                )
                best_thumb = thumbnails_sorted[0]
                thumb_path = best_thumb.get("relative_path")

                if not thumb_path:
                    LOGGER.debug(
                        "Thumbnail entry missing relative_path for %s",
                        filename,
                    )
                    continue

                # Set hasThumbnail flag in event payload
                data["hasThumbnail"] = True

                # Trigger Agent-Initiated thumbnail upload if uploader is configured
                uploader = self._thumbnail_uploader
                if uploader is not None:
                    moonraker_job_id = data.get("moonrakerJobId")
                    uploader.schedule_upload(
                        relative_path=thumb_path,
                        gcode_filename=filename,
                        moonraker_job_id=moonraker_job_id,
                    )
                else:
                    LOGGER.warning(
                        "ThumbnailUploader not configured — skipping upload for %s",
                        filename,
                    )

                LOGGER.info(
                    "Found thumbnail for printStarted event: filename=%s, size=%dx%d, path=%s",
                    filename,
                    best_thumb.get("width", 0),
                    best_thumb.get("height", 0),
                    thumb_path,
                )

            except asyncio.TimeoutError:
                LOGGER.debug(
                    "Timeout fetching metadata for %s (timeout=%dms)",
                    filename,
                    self._thumbnail_fetch_timeout_ms,
                )
            except (OSError, KeyError, ValueError) as exc:
                LOGGER.warning(
                    "Error fetching metadata for %s: %s",
                    filename,
                    exc,
                )

        # Also handle print completion events to fetch timing for timelapse correlation
        for event in events:
            if not isinstance(event, dict):
                continue

            event_name = event.get("eventName")
            # Handle completed, cancelled, and failed events
            if event_name not in ("print:completed", "print:cancelled", "print:failed"):
                continue

            # Fetch job timing from history API for timelapse correlation
            await self._fetch_and_set_job_timing_for_timelapse()

    async def _fetch_and_set_moonraker_job_id(
        self, event_data: Dict[str, Any]
    ) -> None:
        """Fetch moonrakerJobId from History API and add it to event data.

        This method queries Moonraker's history API to get the most recent job,
        which should be the currently starting print. This is more reliable than
        waiting for notify_history_changed because:

        1. print_stats.state changes (triggering PRINT_STARTED) may arrive before
           notify_history_changed WebSocket notification
        2. The history API provides immediate access to job_id

        This follows Obico's pattern in moonraker_obico/moonraker_conn.py:
        find_most_recent_job() which queries /server/history/list?order=desc&limit=1

        Args:
            event_data: The event data dict to mutate with moonrakerJobId
        """
        timeout_seconds = self._thumbnail_fetch_timeout_ms / 1000.0
        try:
            job = await asyncio.wait_for(
                self._source.fetch_most_recent_job(),
                timeout=timeout_seconds,
            )
            if job and job.get("job_id"):
                job_id = job["job_id"]
                event_data["moonrakerJobId"] = job_id
                LOGGER.info(
                    "Enriched printStarted with moonrakerJobId=%s (filename=%s)",
                    job_id,
                    event_data.get("filename"),
                )
                
                # Also update the orchestrator's tracking for timelapse correlation
                self._orchestrator._last_moonraker_job_id = job_id
            else:
                LOGGER.debug(
                    "No job found in history for printStarted event (filename=%s)",
                    event_data.get("filename"),
                )
        except asyncio.TimeoutError:
            LOGGER.debug(
                "Timeout fetching moonrakerJobId from history (timeout=%.1fs)",
                timeout_seconds,
            )
        except (OSError, KeyError, ValueError) as exc:
            LOGGER.warning(
                "Error fetching moonrakerJobId from history: %s",
                exc,
            )

    async def _fetch_and_set_job_timing_for_timelapse(self) -> None:
        """Fetch job timing from History API for timelapse correlation.

        When a print completes (completed, cancelled, or failed), this method
        fetches the job's start_time and end_time from Moonraker's history API.
        These timestamps are stored in the orchestrator and included in the
        timelapse:ready event for time-window based job matching on the cloud side.

        This is critical for the timelapse upload refactor (ADR proposal):
        - The timelapse:ready event includes printStartTime and printEndTime
        - Cloud uses these for time-window matching when printJobId is unavailable
        - Moonraker's history API provides exact timestamps for reliable correlation
        """
        timeout_seconds = self._thumbnail_fetch_timeout_ms / 1000.0
        try:
            job = await asyncio.wait_for(
                self._source.fetch_most_recent_job(),
                timeout=timeout_seconds,
            )
            if job:
                start_time = job.get("start_time")  # Unix timestamp
                end_time = job.get("end_time")  # Unix timestamp
                
                # Set timing in orchestrator for timelapse event enrichment
                self._orchestrator.set_completed_job_timing(start_time, end_time)
                
                LOGGER.info(
                    "Fetched job timing for timelapse: start_time=%.2f, end_time=%.2f, "
                    "filename=%s",
                    start_time or 0,
                    end_time or 0,
                    job.get("filename"),
                )
            else:
                LOGGER.debug(
                    "No job found in history for print completion timing"
                )
        except asyncio.TimeoutError:
            LOGGER.debug(
                "Timeout fetching job timing from history (timeout=%.1fs)",
                timeout_seconds,
            )
        except (OSError, KeyError, ValueError) as exc:
            LOGGER.warning(
                "Error fetching job timing from history: %s",
                exc,
            )

    def _maybe_expire_watch_window(self, *, now: Optional[datetime] = None) -> None:
        if self._current_mode == "idle":
            return

        expires_at = self._watch_window_expires
        if expires_at is None:
            return

        current_time = now or datetime.now(timezone.utc)
        if current_time < expires_at:
            return

        LOGGER.debug("Watch window expired, reverting to idle")
        self.apply_sensors_rate(
            mode="idle",
            interval_seconds=self._idle_interval,
            duration_seconds=None,
            requested_at=current_time,
        )

    def refresh_base_config(self) -> None:
        """Re-read Tier C values from OwlConfig and reconfigure cadence.

        Call this after :func:`apply_cloud_config` has mutated the shared
        ``OwlConfig`` so that derived fields and channel schedules pick up
        the new cloud-managed values.
        """
        cfg = self._config
        new_idle_interval = max(0.1, cfg.telemetry.sensors_interval_seconds)

        self._idle_interval = new_idle_interval
        self._status_idle_interval = cfg.telemetry_cadence.status_idle_interval_seconds
        self._status_active_interval = cfg.telemetry_cadence.status_active_interval_seconds
        self._status_min_interval = cfg.telemetry_cadence.status_min_interval_seconds
        self._sensors_min_interval = cfg.telemetry_cadence.sensors_min_interval_seconds
        self._sensors_force_publish_seconds = cfg.telemetry_cadence.sensors_force_publish_seconds
        self._thumbnail_fetch_timeout_ms = cfg.telemetry_cadence.thumbnail_fetch_timeout_ms
        self._timelapse_poll_interval = cfg.telemetry_cadence.timelapse_poll_interval_seconds
        self._include_fields = _normalise_fields(cfg.include_fields)
        self._exclude_fields = _normalise_fields(cfg.exclude_fields)
        self._subscription_objects = build_subscription_manifest(
            self._include_fields, self._exclude_fields
        )
        self._source.set_subscription_objects(self._subscription_objects)
        self._poll_scheduler.update_subscribed_objects(
            set(self._subscription_objects), build_subscription_manifest
        )
        self._orchestrator.status_selector.update_heartbeat_seconds(
            cfg.telemetry_cadence.status_heartbeat_seconds
        )
        self._orchestrator.update_event_rate_limits()

        # If in idle mode, propagate the new idle interval to sensors
        if self._current_mode == "idle":
            self._sensors_interval = new_idle_interval

        # Update sensor filter from config
        self._sensor_filter = SensorFilter(
            allowlist=cfg.telemetry.sensor_allowlist,
            denylist=cfg.telemetry.sensor_denylist,
            max_custom_sensors=cfg.telemetry.max_custom_sensors,
            max_sensor_count=cfg.telemetry.max_sensor_count,
        )
        # Propagate new filter to the SensorsSelector so collected telemetry
        # reflects the updated allowlist immediately (not just on restart).
        self._orchestrator.sensors_selector.update_sensor_filter(
            self._sensor_filter
        )

        self._refresh_channel_schedules()

        # Reset cadence state so the next evaluation forces a fresh publish.
        # This is critical when the backend returns after being offline:
        # the agent published to the broker (QoS 0) while the backend was
        # down, keeping state.last_publish recent and state.hash current.
        # Without a reset, dedup suppresses all sensor publishes until
        # force_publish_seconds (300 s) elapses — the UI shows "online"
        # (status uses max_interval heartbeat) but "No telemetry data".
        for channel in ("sensors", "status"):
            self._cadence_controller.reset_channel(channel)

        # Re-queue the last known payload so the run-loop publishes
        # immediately instead of waiting for the next poll cycle (~30 s).
        if self._last_payload_snapshot is not None:
            snapshot = copy.deepcopy(self._last_payload_snapshot)
            if self._pending_payload is None:
                self._pending_payload = snapshot
            else:
                _merge_payload_dicts(self._pending_payload, snapshot)
            for ch in ("sensors", "status"):
                entry = self._pending_channels.get(ch)
                if entry is None:
                    self._pending_channels[ch] = _PendingChannel(
                        forced=True, respect_cadence=False,
                    )
                else:
                    entry.merge(forced=True, respect_cadence=False)
            self._event.set()

        # Re-discover sensors so newly-allowed objects get subscribed.
        # This is async; schedule it on the event loop without blocking.
        self._schedule_sensor_rediscovery()

        LOGGER.info(
            "Base config refreshed: idle_interval=%.1fs",
            new_idle_interval,
        )

    def get_current_sensors_state(
        self,
    ) -> tuple[str, float, Optional[datetime]]:
        """Return the current sensors cadence state.

        Returns:
            A tuple of (mode, interval, watch_window_expires).
        """
        return (self._current_mode, self._sensors_interval, self._watch_window_expires)

    def get_current_print_filename(self) -> Optional[str]:
        """Return the current print filename from the orchestrator's state store.

        Returns:
            The filename of the current/last print, or None if not available.
        """
        return self._orchestrator.store.print_filename

    def extend_watch_window(
        self,
        *,
        duration_seconds: int,
        requested_at: Optional[datetime] = None,
    ) -> Optional[datetime]:
        """Extend the current watch window without reconfiguring cadence.

        This is an optimization for repeated sensors:set-rate commands that
        request the same mode and interval. Instead of reconfiguring the
        entire cadence pipeline, we simply extend the expiration time.

        Args:
            duration_seconds: New duration from requested_at.
            requested_at: Base timestamp for computing expiration.

        Returns:
            The new expiration datetime, or None if not in watch mode.
        """
        if self._current_mode != "watch":
            return None

        requested_at = requested_at or datetime.now(timezone.utc)
        new_expires = requested_at + timedelta(seconds=duration_seconds)
        old_expires = self._watch_window_expires

        self._watch_window_expires = new_expires
        self._orchestrator.set_sensors_mode(
            mode=self._current_mode,
            interval_seconds=self._sensors_interval,
            watch_window_expires=new_expires,
        )

        if LOGGER.isEnabledFor(logging.DEBUG):
            LOGGER.debug(
                "Extended watch window: %s -> %s (duration=%ds)",
                old_expires.isoformat() if old_expires else "<none>",
                new_expires.isoformat(),
                duration_seconds,
            )

        return new_expires

    def apply_sensors_rate(
        self,
        *,
        mode: str,
        interval_seconds: float,
        duration_seconds: Optional[int],
        requested_at: Optional[datetime] = None,
    ) -> Optional[datetime]:
        mode = (mode or "idle").strip().lower() or "idle"
        interval_seconds = max(0.0, interval_seconds)
        # Audit A-09: enforce an agent-side floor so a malicious or
        # buggy cloud cannot send `control:set-telemetry-rate` with
        # mode=watch, intervalSeconds=0.001 and DoS Moonraker. We
        # only floor the *watch* mode \u2014 idle cadence is operator-
        # configured via TOML (`telemetry.sensors_interval_seconds`)
        # and legitimately runs as fast as 100 ms in tests/dev. The
        # cloud-side dispatcher already rate-limits; this is
        # defense-in-depth at the trust boundary.
        if (
            mode == "watch"
            and interval_seconds > 0
            and interval_seconds < self._sensors_min_interval
        ):
            LOGGER.warning(
                "sensors watch interval %.3fs clamped to floor %.3fs",
                interval_seconds,
                self._sensors_min_interval,
            )
            interval_seconds = self._sensors_min_interval
        requested_at = requested_at or datetime.now(timezone.utc)
        normalized_duration = (
            duration_seconds if duration_seconds and duration_seconds > 0 else None
        )
        expires_at: Optional[datetime] = None
        if normalized_duration is not None:
            expires_at = requested_at + timedelta(seconds=normalized_duration)

        interval = interval_seconds
        if mode == "watch":
            interval = max(
                min(interval or self._watch_interval, self._watch_interval),
                self._sensors_min_interval,
            )
        else:
            interval = interval or self._idle_interval

        interval = interval or self._idle_interval

        previous_mode = self._current_mode
        previous_interval = self._sensors_interval

        self._sensors_interval = interval
        self._watch_window_expires = expires_at
        if interval > 0:
            self._sensors_force_publish_seconds = max(300.0, interval * 5)
        self._current_mode = mode
        self._refresh_channel_schedules()
        self._orchestrator.set_sensors_mode(
            mode=mode,
            interval_seconds=interval,
            watch_window_expires=expires_at,
        )

        if mode != previous_mode:
            LOGGER.info(
                "Telemetry mode: %s -> %s (interval=%.1fs)",
                previous_mode,
                mode,
                interval,
            )
        elif interval != previous_interval:
            LOGGER.info(
                "Telemetry interval changed: %.2fs -> %.2fs (mode=%s)",
                previous_interval,
                interval,
                mode,
            )

        for channel in ("sensors", "status"):
            self._cadence_controller.reset_channel(channel)

        self._event.set()
        self._active_rate_request = _RateRequest(
            mode=mode,
            interval_seconds=interval_seconds,
            requested_at=requested_at,
            duration_seconds=normalized_duration,
            expires_at=expires_at,
        )
        return expires_at

    def _refresh_channel_schedules(self) -> None:
        sensors_interval = (
            self._sensors_interval if self._sensors_interval and self._sensors_interval > 0 else None
        )
        # Force cadence only tails the watch profile; once we drop back to idle we allow
        # forced publishes to follow the broader idle cadence rather than remaining at 1 Hz.
        if self._current_mode == "watch":
            sensors_forced_interval = max(
                self._watch_interval, self._sensors_min_interval
            )
        else:
            sensors_forced_interval = (
                sensors_interval if sensors_interval and sensors_interval > 0 else None
            )
        sensors_force_publish = (
            self._sensors_force_publish_seconds
            if self._sensors_force_publish_seconds and self._sensors_force_publish_seconds > 0
            else None
        )

        # Status channel uses max_interval for heartbeat guarantee.
        # The interval varies based on printer state (active=15s, idle=60s).
        # We use the current printer state to determine the appropriate max_interval.
        if "status" in self._channel_topics:
            status_max_interval = (
                self._status_active_interval
                if self._last_status_status in {"Printing", "Paused"}
                else self._status_idle_interval
            )
            self._cadence_controller.configure(
                "status",
                interval=self._status_min_interval,  # Defensive rate cap
                max_interval=status_max_interval,
                forced_interval=None,
                force_publish_seconds=None,
            )

        if "sensors" in self._channel_topics:
            self._cadence_controller.configure(
                "sensors",
                interval=sensors_interval,
                max_interval=None,  # Sensors uses force_publish_seconds instead
                forced_interval=sensors_forced_interval,
                force_publish_seconds=sensors_force_publish,
            )
            LOGGER.debug(
                "[CadenceConfig] sensors channel: interval=%.2fs, forced_interval=%.2fs, force_publish=%.1fs",
                sensors_interval or 0.0,
                sensors_forced_interval or 0.0,
                sensors_force_publish or 0.0,
            )

        # Objects channel: event-driven like events, but uses cadence controller
        # for minimum interval protection. No max_interval (heartbeat not needed).
        if "objects" in self._channel_topics:
            self._cadence_controller.configure(
                "objects",
                interval=1.0,  # Minimum 1 second between publishes
                max_interval=None,  # No heartbeat - purely change-driven
                forced_interval=None,
                force_publish_seconds=None,
            )

        # Note: events channel is NOT configured in cadence controller.
        # It is purely event-driven with rate limiting handled by EventCollector.

    def record_command_state(
        self,
        *,
        command_id: str,
        command_type: str,
        state: str,
        session_id: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._orchestrator.events.record_command_state(
            command_id=command_id,
            command_type=command_type,
            state=state,
            session_id=session_id,
            details=details,
        )
        self._event.set()

    def set_print_state_callback(
        self, callback: Optional[Callable[[str], None]]
    ) -> None:
        """Set callback for print state changes.

        This allows the CommandProcessor to be notified when print state
        changes, enabling state-based command completion ACKs.

        Args:
            callback: Function accepting the new print state string,
                     or None to remove the callback.
        """
        self._orchestrator.set_print_state_callback(callback)

    def _wrap_envelope(
        self,
        channel: str,
        frame: ChannelPayload,
        *,
        include_raw: bool,
        raw_json: Optional[str],
    ) -> Dict[str, Any]:
        state = self._channel_state[channel]
        state.sequence += 1

        # Use "delta" kind when payload is a delta update (e.g., objects channel without definitions)
        # NexusService will merge delta payloads with the previous full payload
        payload_kind = "delta" if frame.is_delta else "full"

        document: Dict[str, Any] = {
            "$v": 1,
            "$type": f"telemetry.{channel}",
            "$id": str(uuid7()),
            "$ts": frame.observed_at.replace(microsecond=0).isoformat(),
            "$origin": self._orchestrator.origin,
            "$seq": state.sequence,
            "kind": payload_kind,
            "sessionId": frame.session_id,
            "deviceId": self._device_id,
            "payload": frame.payload,
        }

        if self._tenant_id:
            document["tenantId"] = self._tenant_id
        if self._printer_id:
            document["printerId"] = self._printer_id
        if include_raw and raw_json is not None:
            document["raw"] = raw_json

        return document

    def _publish(
        self,
        channel: str,
        topic: str,
        document: Dict[str, Any],
        *,
        retain: bool = False,
    ) -> None:
        payload_bytes = json.dumps(document, default=json_default).encode("utf-8")
        properties = Properties(PacketTypes.PUBLISH)

        # Add W3C Trace Context for distributed tracing
        # NexusService will parse this to continue the trace
        traceparent = create_traceparent()
        properties.UserProperty = [("traceparent", traceparent)]

        # Apply compression if configured for this channel
        compression_config = self._config.compression
        should_compress = (
            compression_config.enabled
            and channel in compression_config.channels
            and len(payload_bytes) >= compression_config.min_size_bytes
        )

        if should_compress:
            compressed = gzip.compress(payload_bytes, compresslevel=6)
            # Only use compressed if it's actually smaller
            if len(compressed) < len(payload_bytes):
                properties.ContentType = "application/gzip"
                payload_bytes = compressed

        try:
            self._mqtt.publish(
                topic,
                payload_bytes,
                qos=self._channel_qos.get(channel, 1),
                retain=retain,
                properties=properties,
                buffer_on_failure=True,
                coalesce=(channel != "events"),
            )
        except MQTTConnectionError as exc:
            LOGGER.warning("Telemetry publish failed: %s", exc)
        except Exception:  # pragma: no cover - defensive logging
            LOGGER.exception(
                "Unexpected error publishing telemetry for channel %s", channel
            )

    def _store_pending_payload(self, payload: Dict[str, Any]) -> None:
        if self._pending_payload is None:
            self._pending_payload = copy.deepcopy(payload)
        else:
            _merge_payload_dicts(self._pending_payload, payload)

    def _schedule_cadence_check(self, delay: float) -> None:
        if self._loop is None:
            return
        if delay <= 0:
            self._event.set()
            return

        handle = self._pending_timer_handle
        if handle is not None and not handle.cancelled():
            current_remaining = handle.when() - self._loop.time()
            if current_remaining <= delay + 1e-6:
                return
            handle.cancel()

        def _trigger() -> None:
            self._pending_timer_handle = None
            self._event.set()

        self._pending_timer_handle = self._loop.call_later(delay, _trigger)

    def _cancel_pending_timer(self) -> None:
        if self._pending_timer_handle is not None:
            self._pending_timer_handle.cancel()
            self._pending_timer_handle = None

    def _reset_runtime_state(self, *, preserve_print_state: bool = False) -> None:
        """Reset runtime state for restart.
        
        Args:
            preserve_print_state: If True, preserve the StateStore's state
                to avoid spurious print:started events during token renewal.
        """
        previous_snapshot = copy.deepcopy(self._last_payload_snapshot)
        
        # Export state store snapshot before reset if we need to preserve it
        store_snapshot = None
        if preserve_print_state:
            store_snapshot = self._orchestrator.store.export_state()

        resubscribe_task = self._resubscribe_task
        if resubscribe_task is not None:
            resubscribe_task.cancel()
            self._resubscribe_task = None

        # Reset orchestrator, optionally restoring state store
        self._orchestrator.reset(snapshot=store_snapshot)
        self._orchestrator.set_sensors_mode(
            mode="idle",
            interval_seconds=self._idle_interval,
            watch_window_expires=None,
        )
        self._current_mode = "idle"
        self._sensors_interval = self._idle_interval
        self._sensors_force_publish_seconds = self._cadence.sensors_force_publish_seconds
        self._watch_window_expires = None
        self._bootstrapped = False
        self._cadence_controller.reset_all()
        self._refresh_channel_schedules()
        self._pending_payload = None
        self._pending_channels.clear()
        self._last_payload_snapshot = None
        self._last_status_status = "Idle"
        self._status_error_snapshot_active = False
        self._last_printer_state = None
        # Removed: Agent no longer sets retained flag on reset
        if self._queue is not None:
            while True:
                try:
                    self._queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
        self._reapply_rate_request()
        self._force_full_channels_after_reset.clear()
        self._force_full_channels_after_reset.update({"status", "sensors"})

        if previous_snapshot is not None:
            self._pending_payload = copy.deepcopy(previous_snapshot)
            self._pending_channels["status"] = _PendingChannel(
                forced=True,
                respect_cadence=False,
            )
            self._pending_channels["sensors"] = _PendingChannel(
                forced=True,
                respect_cadence=False,
            )
            self._last_payload_snapshot = copy.deepcopy(previous_snapshot)
            self._event.set()
        self._klippy_ready_applied = False

    def _reapply_rate_request(self, *, now: Optional[datetime] = None) -> None:
        request = self._active_rate_request
        if request is None:
            return

        current_time = now or datetime.now(timezone.utc)

        remaining_seconds: Optional[int]
        if request.expires_at is None:
            remaining_seconds = None
        else:
            remaining = (request.expires_at - current_time).total_seconds()
            if remaining <= 0:
                self._active_rate_request = None
                return
            remaining_seconds = math.ceil(remaining)

        LOGGER.debug(
            "Reapplying telemetry cadence: mode=%s remaining=%ss",
            request.mode,
            remaining_seconds if remaining_seconds is not None else "indefinite",
        )

        self.apply_sensors_rate(
            mode=request.mode,
            interval_seconds=request.interval_seconds,
            duration_seconds=remaining_seconds,
            requested_at=current_time,
        )

    async def publish_system_status(
        self,
        *,
        printer_state: str,
        message: Optional[str] = None,
    ) -> None:
        """Publish a system-level status update (e.g., error state).

        This is used to communicate system-level errors like Moonraker unavailability.
        Agent never uses retained messages - Nexus snapshot provides authority.
        """
        if self._stop_event.is_set():
            return

        normalized_state = (printer_state or "").strip().lower() or "error"
        detail = (message or "Moonraker unavailable").strip() or "Moonraker unavailable"

        status_payload: Dict[str, Any] = {
            "result": {
                "status": {
                    "print_stats": {
                        "state": normalized_state,
                        "message": detail,
                    },
                    "display_status": {
                        "message": detail,
                    },
                    "webhooks": {
                        "state": normalized_state,
                    },
                }
            }
        }

        # Bypass the ingest pipeline: the fabricated state is not real printer
        # data, so it must never reach event detection (which would emit a
        # bogus print:failed and wedge _terminal_event_emitted), the klippy
        # handler, status listeners, or the cadence scheduler. Only the store
        # snapshot is borrowed to render the frame, then restored.
        frame = self._orchestrator.build_transient_status_frame(status_payload)
        if frame is None:
            return

        topic = self._channel_topics.get("status")
        if topic is None:
            return

        # Route through the cadence controller (forced) so it records the
        # published error content; otherwise the genuine recovery status —
        # unchanged since bootstrap — would be suppressed until the next
        # heartbeat and the cloud would keep showing a stale error.
        decision = self._cadence_controller.evaluate(
            "status",
            frame.payload,
            explicit_force=True,
            respect_cadence=False,
            allow_force_publish=False,
        )
        if not decision.should_publish:
            return

        envelope = self._wrap_envelope(
            "status",
            frame,
            include_raw=False,
            raw_json=None,
        )
        # Agent never uses retained messages - Nexus snapshot provides authority
        self._publish("status", topic, envelope, retain=False)

    def register_status_listener(
        self,
        listener: Callable[[Dict[str, Any]], Any],
    ) -> None:
        if listener in self._status_listeners:
            return
        self._status_listeners.append(listener)

    def unregister_status_listener(
        self,
        listener: Callable[[Dict[str, Any]], Any],
    ) -> None:
        with contextlib.suppress(ValueError):
            self._status_listeners.remove(listener)

    def _notify_status_listeners(self, payload: Dict[str, Any]) -> None:
        if not self._status_listeners:
            return

        if LOGGER.isEnabledFor(logging.DEBUG):
            status = payload.get("result", {}).get("status", {})

            def _read_state(section: Any) -> Optional[str]:
                if isinstance(section, Mapping):
                    value = section.get("state")
                    if isinstance(value, str):
                        return value
                return None

            webhooks_state = _read_state(status.get("webhooks"))
            printer_state = _read_state(status.get("printer"))
            print_state = _read_state(status.get("print_stats"))
            listener_state = (webhooks_state, printer_state, print_state)
            if listener_state != self._last_listener_state:
                # Only surface changes so steady-state polling does not spam the log stream.
                LOGGER.debug(
                    "Dispatching status listeners: webhooks=%s printer=%s print_stats=%s",
                    webhooks_state,
                    printer_state,
                    print_state,
                )
                self._last_listener_state = listener_state
        else:
            self._last_listener_state = None

        listeners = tuple(self._status_listeners)
        for listener in listeners:
            try:
                outcome = listener(payload)
            except Exception:  # pragma: no cover - defensive logging
                LOGGER.warning("Status listener raised unexpected exception", exc_info=True)
                continue

            if inspect.isawaitable(outcome):
                self._schedule_listener_awaitable(outcome)

    def _handle_klippy_state(
        self,
        payload: Dict[str, Any],
        aggregated_status: Dict[str, Any],
    ) -> None:
        previous_state = self._last_printer_state
        new_state = previous_state
        ready_signal = False
        reset_ready_flag = False

        printer_section = aggregated_status.get("printer")
        if isinstance(printer_section, Mapping):
            state_value = printer_section.get("state")
            if isinstance(state_value, str):
                normalized = state_value.strip().lower()
                if normalized:
                    new_state = normalized

        method = payload.get("method")
        if isinstance(method, str):
            normalized_method = method.strip().lower()
            if normalized_method == "notify_klippy_ready":
                new_state = "ready"
                ready_signal = True
            elif normalized_method == "notify_klippy_state":
                candidate = _extract_state_from_params(payload.get("params"))
                if candidate:
                    new_state = candidate
                    if candidate == "ready":
                        ready_signal = True
                    elif candidate in {"startup", "shutdown", "error"}:
                        reset_ready_flag = True
            elif normalized_method in {
                "notify_klippy_shutdown",
                "notify_klippy_disconnected",
            }:
                reset_ready_flag = True

        if new_state == previous_state and not ready_signal:
            return

        self._last_printer_state = new_state
        if reset_ready_flag and new_state != "ready":
            self._klippy_ready_applied = False

        if new_state == "ready":
            if not ready_signal and self._klippy_ready_applied:
                return
            if self._klippy_ready_applied and ready_signal:
                return
            # On a Klippy reboot the websocket keeps running but loses subscriptions; refresh them lazily.
            LOGGER.debug("Klippy ready, refreshing subscriptions")
            self._klippy_ready_applied = True
            self._schedule_resubscribe("klippy-ready")
            # Force immediate status publish so UI updates from "Offline" to "Ready"
            # without waiting for cadence controller throttle to expire.
            self._force_full_channels_after_reset.add("status")
        elif ready_signal:
            self._klippy_ready_applied = False

    def _schedule_sensor_rediscovery(self) -> None:
        """Schedule async sensor re-discovery after a config filter change.

        Re-runs discovery to pick up sensors newly allowed by the updated
        SensorFilter, then re-sends the Moonraker WebSocket subscription
        so the printer starts reporting data for the new objects.
        """
        loop = self._loop
        if loop is None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return

        async def _run() -> None:
            try:
                await self._discover_and_subscribe_sensors()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOGGER.warning(
                    "Failed to re-discover sensors after config change: %s", exc
                )
                return

            worker = self._worker
            if worker is not None and not worker.done():
                await self._poll_scheduler.stop()
                self._poll_scheduler.update_subscribed_objects(
                    set(self._subscription_objects), build_subscription_manifest
                )
                self._poll_scheduler.start()

        self._track_background_task(loop.create_task(_run()))

    def _schedule_resubscribe(self, reason: str) -> None:
        if not hasattr(self._source, "resubscribe"):
            return

        loop = self._loop
        if loop is None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return

        existing_task = self._resubscribe_task
        if existing_task is not None and not existing_task.done():
            return

        async def _runner() -> None:
            try:
                await self._source.resubscribe()
            except asyncio.CancelledError:
                raise
            except Exception:  # pragma: no cover - defensive logging
                LOGGER.exception(
                    "Failed to resend Moonraker subscription after %s", reason
                )
            try:
                await self._discover_and_subscribe_sensors()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - defensive logging
                LOGGER.warning(
                    "Failed to re-discover sensors after %s: %s",
                    reason,
                    exc,
                )
            try:
                await self._prime_initial_state()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - defensive logging
                LOGGER.warning(
                    "Failed to refresh Moonraker snapshot after %s: %s",
                    reason,
                    exc,
                )
            finally:
                self._resubscribe_task = None

        # Resubscribe asynchronously so we do not block the main callback pipeline.
        try:
            self._resubscribe_task = loop.create_task(_runner())
        except Exception:  # pragma: no cover - defensive logging
            LOGGER.warning(
                "Unable to schedule Moonraker resubscribe task (%s)", reason,
                exc_info=True,
            )
            self._resubscribe_task = None

    def _schedule_listener_awaitable(self, awaitable: Awaitable[Any]) -> None:
        loop = self._loop
        if loop is None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = None
        if loop is None:
            return

        async def _runner() -> None:
            try:
                await asyncio.shield(awaitable)
            except Exception:  # pragma: no cover - defensive logging
                LOGGER.warning("Status listener awaitable raised", exc_info=True)

        try:
            self._track_background_task(loop.create_task(_runner()))
        except Exception:  # pragma: no cover - defensive logging
            pass  # Task scheduling failed - no recovery possible


def _extract_state_from_params(params: Any) -> Optional[str]:
    if isinstance(params, str):
        normalized = params.strip().lower()
        return normalized or None

    if isinstance(params, Mapping):
        value = params.get("state")
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized:
                return normalized
        candidates = params.values()
    elif isinstance(params, Sequence):
        candidates = params
    else:
        return None

    for entry in candidates:
        result = _extract_state_from_params(entry)
        if result:
            return result
    return None


def _resolve_printer_identity(config: OwlConfig) -> tuple[str, str, str]:
    tenant_id = config.cloud.tenant_id or ""
    device_id = config.cloud.device_id or ""
    printer_id = config.cloud.printer_id or ""

    username = config.cloud.username or ""

    if not device_id and username:
        if ":" in username:
            _, maybe_device = username.split(":", 1)
            device_id = maybe_device
        else:
            device_id = username

    if not tenant_id and username and ":" in username:
        tenant_id = username.split(":", 1)[0]

    if not device_id:
        raise TelemetryConfigurationError(
            "Device ID is required for telemetry publishing. "
            "Please link your device: moonraker-owl link"
        )

    if not printer_id:
        LOGGER.warning(
            "Printer ID missing from configuration; telemetry payload will omit it"
        )

    return tenant_id, device_id, printer_id


def build_subscription_manifest(
    include_fields: Iterable[str], exclude_fields: Iterable[str]
) -> dict[str, Optional[list[str]]]:
    excluded_objects = {
        _normalise_field(field)
        for field in exclude_fields
        if field and "." not in field and "*" not in field
    }

    subscribe_all: set[str] = set()
    attribute_map: dict[str, set[str]] = {}

    for field in include_fields:
        field = _normalise_field(field)
        if not field:
            continue

        base, has_dot, attribute = field.partition(".")
        base = base.strip()
        if not base or base in excluded_objects:
            continue

        if not has_dot:
            subscribe_all.add(base)
            continue

        attribute = attribute.strip()
        if not attribute:
            subscribe_all.add(base)
            continue

        attribute_map.setdefault(base, set()).add(attribute)

    objects: dict[str, Optional[list[str]]] = {}
    for base in sorted(subscribe_all | attribute_map.keys()):
        if base in subscribe_all:
            if heater_has_target(base):
                # Heaters with target: subscribe to temperature and target
                objects[base] = ["temperature", "target"]
            elif is_heater_object(base):
                # Temperature sensors: only temperature (no target)
                objects[base] = ["temperature"]
            else:
                objects[base] = None
        else:
            attrs = attribute_map.get(base, set())
            if heater_has_target(base):
                attrs = attrs | {"temperature", "target"}
            elif is_heater_object(base):
                attrs = attrs | {"temperature"}
            objects[base] = sorted(attrs)

    return objects


def _normalise_fields(fields: Iterable[str]) -> tuple[str, ...]:
    return tuple(
        normalised
        for normalised in (_normalise_field(field) for field in fields)
        if normalised
    )


def _normalise_field(field: str) -> str:
    field = field.strip()
    if len(field) >= 2 and field[0] == field[-1] and field[0] in {'"', "'"}:
        field = field[1:-1].strip()
    return field


def _merge_payload_dicts(target: Dict[str, Any], updates: Dict[str, Any]) -> None:
    """Merge payload dictionaries using shared deep_merge utility."""

    deep_merge(target, updates)


