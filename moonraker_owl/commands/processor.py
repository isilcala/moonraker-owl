"""Command handling pipeline for Moonraker Owl."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, Optional, Union

from ..printer_command_names import PrinterCommandNames
from ..identifiers import uuid7
from ..config import OwlConfig
from ..constants import DEFAULT_IDEMPOTENCY_PATH, MQTTTopics
from ..version import __version__
from ..telemetry import TelemetryPublisher
from ..adapters.s3_upload import S3UploadClient
from ..adapters.camera import CameraClient
from ..adapters.image_preprocessor import ImagePreprocessor
from ..core.idempotency import CommandIdempotencyGuard
from ..core.job_registry import PrintJobRegistry

from .types import (
    CommandMessage,
    CommandProcessingError,
    MoonrakerCommandClient,
    MQTTCommandsClient,
    COMMAND_EXPECTED_STATES,
    _InflightCommand,
    _PendingStateCommand,
)
from .parsing import _build_ack_topic, _extract_command_name, _parse_command, _resolve_identity
from .handlers import (
    ControlCommandsMixin,
    FanCommandsMixin,
    GCodeCommandsMixin,
    HeaterCommandsMixin,
    LedCommandsMixin,
    MetadataCommandsMixin,
    OutputPinCommandsMixin,
    PrintCommandsMixin,
    PrintParamCommandsMixin,
    QueryCommandsMixin,
    TaskCommandsMixin,
    ToolheadCommandsMixin,
)

LOGGER = logging.getLogger(__name__)


class CommandProcessor(
    PrintCommandsMixin,
    HeaterCommandsMixin,
    FanCommandsMixin,
    LedCommandsMixin,
    OutputPinCommandsMixin,
    PrintParamCommandsMixin,
    TaskCommandsMixin,
    ControlCommandsMixin,
    QueryCommandsMixin,
    MetadataCommandsMixin,
    GCodeCommandsMixin,
    ToolheadCommandsMixin,
):
    """Consumes MQTT command messages and forwards them to Moonraker."""

    def __init__(
        self,
        config: OwlConfig,
        moonraker: MoonrakerCommandClient,
        mqtt: MQTTCommandsClient,
        telemetry: Optional[TelemetryPublisher] = None,
        s3_upload: Optional[S3UploadClient] = None,
        camera: Optional[CameraClient] = None,
        image_preprocessor: Optional[ImagePreprocessor] = None,
        job_registry: Optional[PrintJobRegistry] = None,
        metadata_reporter: Optional[Any] = None,
    ) -> None:
        self._config = config
        self._moonraker = moonraker
        self._mqtt = mqtt
        self._telemetry = telemetry
        self._s3_upload = s3_upload
        self._camera = camera
        self._image_preprocessor = image_preprocessor
        self._job_registry = job_registry
        self._metadata_reporter = metadata_reporter

        (
            self._tenant_id,
            self._device_id,
            self._printer_id,
        ) = _resolve_identity(config)

        self._command_topic_prefix = MQTTTopics.resolve(
            MQTTTopics.COMMANDS_PREFIX, self._device_id
        )
        self._command_subscription = f"{self._command_topic_prefix}/#"
        self._handler_registered = False
        self._inflight: Dict[str, _InflightCommand] = {}
        self._control_lock = asyncio.Lock()
        self._acting_interventions: set[str] = set()

        # Idempotency guard for duplicate command detection (ADR-0013 Appendix D)
        # Uses TTL-based expiration instead of fixed-size history.
        # Audit A-08: persisted across process restarts so an in-flight
        # Cold Path retry from the cloud cannot replay a command that
        # already executed before a `systemctl restart` window.
        self._idempotency = CommandIdempotencyGuard(
            ttl_hours=24,
            max_entries=10000,
            cleanup_interval=100,
            state_path=DEFAULT_IDEMPOTENCY_PATH,
        )

        # State-based command completion tracking
        self._pending_state_commands: Dict[str, _PendingStateCommand] = {}
        self._loop: Optional[asyncio.AbstractEventLoop] = None

        # Periodic sweep of expired pending-state commands. Without this,
        # `check_expired_commands` only ran opportunistically and a command
        # whose expected state never arrives would pin its message in memory
        # indefinitely on a low-traffic printer.
        self._cleanup_task: Optional[asyncio.Task[Any]] = None
        self._cleanup_interval_seconds = 10.0
        self._command_tasks: set[asyncio.Task[Any]] = set()
        self._accepting_commands = False

        # Capture concurrency control: prevent overlapping captures (C-01)
        self._capture_semaphore = asyncio.Semaphore(1)
        self._last_capture_time: Optional[float] = None
        self._min_capture_interval = 2.0  # seconds

        # Command dispatch table — maps each command name to the bound handler
        # method on this CommandProcessor (mixed in from *CommandsMixin).
        # Adding a new command means: (1) define the constant in
        # PrinterCommandNames, (2) implement `_execute_*` on a mixin,
        # (3) add an entry here. No other changes required in `_execute`.
        self._dispatch: Dict[
            str,
            Callable[[CommandMessage], Union[Optional[Dict[str, Any]], Awaitable[Optional[Dict[str, Any]]]]],
        ] = {
            # System control
            PrinterCommandNames.SET_TELEMETRY_RATE: self._execute_set_telemetry_rate,
            PrinterCommandNames.METADATA_SYSTEM_REFRESH: self._execute_metadata_system_refresh,
            PrinterCommandNames.TELEMETRY_SNAPSHOT_REFRESH: self._execute_telemetry_snapshot_refresh,

            # Heater control
            PrinterCommandNames.HEATER_SET_TARGET: self._execute_heater_set_target,
            PrinterCommandNames.HEATER_TURN_OFF: self._execute_heater_turn_off,

            # Fan control
            PrinterCommandNames.FAN_SET_SPEED: self._execute_fan_set_speed,

            # LED control
            PrinterCommandNames.SET_LED: self._execute_set_led,

            # Output pin control
            PrinterCommandNames.SET_OUTPUT_PIN: self._execute_set_output_pin,

            # Print parameter control
            PrinterCommandNames.SET_SPEED: self._execute_set_speed,
            PrinterCommandNames.SET_FLOW: self._execute_set_flow,
            PrinterCommandNames.SET_Z_OFFSET: self._execute_set_z_offset,
            PrinterCommandNames.RESET_Z_OFFSET: self._execute_reset_z_offset,

            # Object control (ADR-0016)
            PrinterCommandNames.OBJECT_EXCLUDE: self._execute_object_exclude,

            # GCode macro
            PrinterCommandNames.GCODE_MACRO: self._execute_gcode_macro,

            # Multi-toolhead control (Phase 3, idle-time only)
            PrinterCommandNames.TOOLHEAD_ACTIVATE_TOOL: self._execute_toolhead_activate_tool,
            PrinterCommandNames.IDEX_SET_MODE: self._execute_idex_set_mode,

            # System task commands
            PrinterCommandNames.CAPTURE_IMAGE: self._execute_capture_image,
            PrinterCommandNames.DOWNLOAD_GCODE: self._execute_download_gcode,

            # Job lifecycle
            PrinterCommandNames.JOB_REGISTERED: self._execute_job_registered,

            # Emergency / firmware
            PrinterCommandNames.EMERGENCY_STOP: self._execute_emergency_stop,
            PrinterCommandNames.FIRMWARE_RESTART: self._execute_firmware_restart,

            # Start print
            PrinterCommandNames.START: self._handle_print_start,

            # Cold Path query commands (data retrieval via ACK result)
            PrinterCommandNames.QUERY_FILE_LIST: self._handle_query_file_list,

            # Print control (pause/resume/cancel) — share a single helper that
            # also triggers an immediate print_stats query for state detection.
            PrinterCommandNames.PAUSE: lambda m: self._execute_print_action(m, "pause"),
            PrinterCommandNames.RESUME: lambda m: self._execute_print_action(m, "resume"),
            PrinterCommandNames.CANCEL: lambda m: self._execute_print_action(m, "cancel"),
        }

    async def replace_camera(
        self, camera: Optional[CameraClient], preprocessor: Optional[ImagePreprocessor]
    ) -> None:
        # The capture handler holds this semaphore through preprocessing and
        # upload. Each frame uses one consistent pair of resources.
        try:
            async with self._capture_semaphore:
                previous = self._camera
                self._camera, self._image_preprocessor = camera, preprocessor
        except asyncio.CancelledError:
            if camera is not None:
                await camera.close()
            raise
        if previous is not None:
            try:
                await previous.close()
            except Exception:
                LOGGER.warning("Retired camera close failed", exc_info=True)

    @property
    def _command_timeout_seconds(self) -> float:
        return self._config.commands.ack_timeout_seconds

    def register_command(
        self,
        command_name: str,
        handler: Callable[
            [CommandMessage],
            Union[Optional[Dict[str, Any]], Awaitable[Optional[Dict[str, Any]]]],
        ],
        *,
        override: bool = False,
    ) -> None:
        """Register a handler for *command_name* (plugin extension point).

        Lets out-of-tree code add commands without editing the built-in
        dispatch table. ``handler`` may be sync or async and is normalised by
        ``_execute``. Registering a name that already exists raises
        ``ValueError`` unless ``override=True``, preventing accidental shadowing
        of built-in commands.
        """
        if not command_name:
            raise ValueError("command_name must be a non-empty string")
        if command_name in self._dispatch and not override:
            raise ValueError(
                f"Command '{command_name}' is already registered; "
                "pass override=True to replace it"
            )
        self._dispatch[command_name] = handler

    async def start(self) -> None:
        if self._handler_registered:
            # Idempotent: recovery/restart paths (Moonraker recovery, startup
            # retry) may re-invoke start() on a reused, still-subscribed
            # processor. The old `raise` aborted the caller's restart flow and
            # orphaned the processor, so treat a redundant start as a no-op.
            LOGGER.debug("CommandProcessor.start() ignored; already started")
            return

        self._loop = asyncio.get_running_loop()
        self._mqtt.set_message_handler(self._handle_message)
        try:
            self._mqtt.subscribe(self._command_subscription, qos=1)
        except Exception:
            self._mqtt.set_message_handler(None)
            try:
                self._mqtt.unsubscribe(self._command_subscription)
            except Exception:
                LOGGER.debug("Failed to remove partial subscription", exc_info=True)
            raise
        self._handler_registered = True
        self._accepting_commands = True
        if self._cleanup_task is None or self._cleanup_task.done():
            self._cleanup_task = self._loop.create_task(self._cleanup_loop())
        LOGGER.info("Command processor subscribed to %s", self._command_subscription)

    async def stop(self) -> None:
        self._accepting_commands = False
        if self._handler_registered:
            if self._cleanup_task is not None:
                self._cleanup_task.cancel()
                try:
                    await self._cleanup_task
                except asyncio.CancelledError:
                    pass
                self._cleanup_task = None

            try:
                self._mqtt.unsubscribe(self._command_subscription)
            except Exception:  # pragma: no cover - defensive cleanup
                pass  # Cleanup - ignore unsubscribe errors
            finally:
                self._mqtt.set_message_handler(None)
                self._handler_registered = False

        current = asyncio.current_task()
        tasks = [task for task in self._command_tasks if task is not current]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        # Close the HTTP clients this processor owns (the backend factory
        # creates them specifically for the processor). Both clients recreate
        # their aiohttp session lazily on next use, so closing here is safe
        # for the stop/start recovery path that reuses this instance.
        if self._s3_upload is not None:
            await self._s3_upload.close()
        if self._camera is not None:
            await self._camera.close()

    def _track_command_task(self, task: asyncio.Task[Any]) -> None:
        self._command_tasks.add(task)

        def _on_done(completed: asyncio.Task[Any]) -> None:
            self._command_tasks.discard(completed)
            if completed.cancelled():
                return
            exc = completed.exception()
            if exc is not None:
                LOGGER.error("Command task failed: %s", exc, exc_info=exc)

        task.add_done_callback(_on_done)

    async def _cleanup_loop(self) -> None:
        """Periodically expire stuck pending-state commands."""
        try:
            while True:
                await asyncio.sleep(self._cleanup_interval_seconds)
                try:
                    self.check_expired_commands()
                except Exception:  # pragma: no cover - defensive logging
                    LOGGER.exception("Pending-command cleanup sweep failed")
        except asyncio.CancelledError:
            raise

    async def _handle_message(self, topic: str, payload: bytes) -> None:
        if not self._accepting_commands:
            return
        task = asyncio.current_task()
        if task is not None:
            self._command_tasks.add(task)
        try:
            await self._handle_message_inner(topic, payload)
        except Exception:
            LOGGER.exception("Command message handling failed")
        finally:
            if task is not None:
                self._command_tasks.discard(task)

    async def _handle_message_inner(self, topic: str, payload: bytes) -> None:
        command_name = _extract_command_name(topic, self._device_id)
        if not command_name:
            return

        LOGGER.info(
            "Received command on topic %s: command=%s, payload_size=%d",
            topic, command_name, len(payload)
        )

        try:
            message = _parse_command(payload, command_name)
        except CommandProcessingError as exc:
            LOGGER.warning("Invalid command payload: %s", exc)
            await self._publish_ack(
                command_name,
                exc.command_id,
                "failed",
                stage="dispatch",
                error_code=exc.code or "invalid_payload",
                error_message=str(exc),
            )
            if exc.command_id:
                placeholder = CommandMessage(exc.command_id, command_name, {})
                self._record_command_state(
                    placeholder,
                    "rejected",
                    details={"code": exc.code or "invalid_payload"},
                )
            return

        if message.command_id in self._inflight:
            return
        if await self._replay_duplicate(command_name, message.command_id):
            return

        self._begin_inflight(command_name, message)
        self._record_command_state(message, "dispatched")

        try:
            await self._publish_ack(
                command_name,
                message.command_id,
                "accepted",
                stage="dispatch",
            )
            self._record_command_state(message, "accepted")

            if message.command in COMMAND_EXPECTED_STATES:
                async with self._control_lock:
                    details = await self._execute(message)
            else:
                details = await self._execute(message)
        except CommandProcessingError as exc:
            if message.command_id not in self._inflight:
                return
            await self._publish_ack(
                command_name,
                message.command_id,
                "failed",
                stage="execution",
                error_code=exc.code or "command_failed",
                error_message=str(exc),
            )
            failure_details: Dict[str, Any] = {}
            if exc.code:
                failure_details["code"] = exc.code
            failure_details["message"] = str(exc)
            self._record_command_state(
                message,
                "failed",
                details=failure_details or None,
            )
            self._finish_inflight(message.command_id)
        except Exception:
            if message.command_id not in self._inflight:
                return
            # Catch-all for handler bugs and other unexpected failures. Without
            # this the command leaks from _inflight and every cloud-side retry
            # hits the silent duplicate drop above, with no terminal ACK ever
            # sent (staging audit 2026-10).
            LOGGER.exception(
                "Unexpected error executing command %s (id=%s)",
                message.command,
                message.command_id[:8],
            )
            await self._publish_ack(
                command_name,
                message.command_id,
                "failed",
                stage="execution",
                error_code="internal_error",
                error_message="Unexpected agent error",
            )
            self._record_command_state(
                message,
                "failed",
                details={"code": "internal_error"},
            )
            self._finish_inflight(message.command_id)
        else:
            # Check if this command requires state confirmation
            expected_state = COMMAND_EXPECTED_STATES.get(message.command)
            tracked = self._inflight.get(message.command_id)
            if tracked is None:
                return  # abandoned while awaiting the action
            if expected_state and not (tracked.state_confirmed and self._matches_confirmation(message)):
                # The HTTP call succeeded, but telemetry has not confirmed it yet.
                self._begin_pending_state(command_name, message, expected_state)
                LOGGER.debug(
                    "Command %s awaiting state '%s'",
                    message.command_id[:8],
                    expected_state,
                )
            else:
                # An early confirmation is only valid once the HTTP call succeeds.
                await self._publish_ack(
                    command_name,
                    message.command_id,
                    "completed",
                    stage="execution",
                    result=None if expected_state else details,
                )
                self._record_command_state(message, "completed", details=None if expected_state else details)
                self._finish_inflight(message.command_id)

    def _record_command_state(
        self,
        message: CommandMessage,
        state: str,
        *,
        details: Optional[Dict[str, Any]] = None,
    ) -> None:
        if self._telemetry is None:
            return

        try:
            self._telemetry.record_command_state(
                command_id=message.command_id,
                command_type=message.command,
                state=state,
                details=details,
            )
        except Exception:  # pragma: no cover - defensive
            pass  # Non-critical - telemetry will recover

    def _begin_inflight(self, command_name: str, message: CommandMessage) -> None:
        self._inflight[message.command_id] = _InflightCommand(
            command_name=command_name,
            message=message,
            dispatched_at=datetime.now(timezone.utc),
        )

    def _finish_inflight(self, command_id: str) -> None:
        self._acting_interventions.discard(command_id)
        self._inflight.pop(command_id, None)

    def _begin_pending_state(
        self, command_name: str, message: CommandMessage, expected_state: str
    ) -> None:
        """Begin tracking a command that awaits state confirmation."""
        pending = _PendingStateCommand(
            command_id=message.command_id,
            command_name=command_name,
            message=message,
            expected_state=expected_state,
            accepted_at=datetime.now(timezone.utc),
            timeout_seconds=self._command_timeout_seconds,
        )
        self._pending_state_commands[message.command_id] = pending

    def on_print_state_changed(self, new_state: str) -> None:
        """Called by telemetry when print state changes.

        Checks if any pending commands are now completed because the
        printer has reached their expected state.

        This method is called synchronously from TelemetryOrchestrator.ingest(),
        so we schedule async ACK publishing on the event loop.

        Args:
            new_state: The new print state (e.g., 'paused', 'printing', 'cancelled')
        """
        normalized_state = new_state.lower() if new_state else ""
        # The websocket can beat either the action response or its follow-up
        # state query. Remember that edge without publishing a premature ACK.
        for tracked in self._inflight.values():
            if (COMMAND_EXPECTED_STATES.get(tracked.message.command) == normalized_state
                    and self._matches_confirmation(tracked.message)):
                tracked.state_confirmed = True
        completed_ids: list[str] = []

        for cmd_id, pending in self._pending_state_commands.items():
            if pending.expected_state == normalized_state and self._matches_confirmation(pending.message):
                completed_ids.append(cmd_id)
                LOGGER.debug(
                    "Command %s: state -> '%s'",
                    cmd_id[:8],
                    new_state,
                )

        for cmd_id in completed_ids:
            pending = self._pending_state_commands.pop(cmd_id)
            self._schedule_completion_ack(pending)

    def _schedule_completion_ack(self, pending: _PendingStateCommand) -> None:
        """Schedule async ACK publishing on the event loop."""
        self._schedule_ack(
            pending,
            status="completed",
            error_code=None,
            error_message=None,
            state="completed",
            details=None,
        )

    def check_expired_commands(self) -> None:
        """Check for and fail expired pending commands.

        Should be called periodically (e.g., once per telemetry cycle)
        to detect commands that timed out waiting for state change.
        """
        if not self._pending_state_commands:
            return

        now = datetime.now(timezone.utc)
        expired_ids: list[str] = []

        for cmd_id, pending in self._pending_state_commands.items():
            if pending.is_expired(now):
                expired_ids.append(cmd_id)
                LOGGER.warning(
                    "Command %s timed out waiting for state '%s'",
                    cmd_id[:8],
                    pending.expected_state,
                )

        for cmd_id in expired_ids:
            pending = self._pending_state_commands.pop(cmd_id)
            self._schedule_timeout_ack(pending)

    def _schedule_timeout_ack(self, pending: _PendingStateCommand) -> None:
        """Schedule async timeout ACK publishing on the event loop."""
        self._schedule_ack(
            pending,
            status="failed",
            error_code="state_timeout",
            error_message=f"Timeout waiting for state '{pending.expected_state}'",
            state="timeout",
            details={
                "expectedState": pending.expected_state,
                "timeoutSeconds": pending.timeout_seconds,
            },
        )

    def _schedule_ack(
        self,
        pending: _PendingStateCommand,
        *,
        status: str,
        error_code: Optional[str],
        error_message: Optional[str],
        state: str,
        details: Optional[Dict[str, Any]],
    ) -> None:
        """Schedule async ACK publishing for a pending command."""
        if self._loop is None:
            LOGGER.warning(
                "Cannot send %s ACK for %s: no event loop",
                status,
                pending.command_id[:8],
            )
            return

        async def send_ack() -> None:
            if pending.command_id not in self._inflight:
                return
            try:
                await self._publish_ack(
                    pending.command_name,
                    pending.command_id,
                    status,
                    stage="execution",
                    error_code=error_code,
                    error_message=error_message,
                )
                self._record_command_state(pending.message, state, details=details)
            except Exception:
                LOGGER.exception(
                    "Error sending %s ACK for %s", status, pending.command_id[:8]
                )
            finally:
                self._finish_inflight(pending.command_id)

        def _schedule() -> None:
            if not self._accepting_commands:
                return
            self._track_command_task(self._loop.create_task(send_ack()))

        try:
            self._loop.call_soon(_schedule)
        except RuntimeError:
            # Shutdown race: the loop closed between the pending-state pop
            # and this scheduling call. Swallow it — this runs on the
            # synchronous telemetry ingest path and must not take down the
            # orchestrator with an unrelated failure.
            LOGGER.warning(
                "Cannot send %s ACK for %s: event loop is closed",
                status,
                pending.command_id[:8],
            )
            self._finish_inflight(pending.command_id)

    @property
    def pending_state_count(self) -> int:
        """Get number of commands awaiting state confirmation."""
        return len(self._pending_state_commands)

    async def _replay_duplicate(self, command_name: str, command_id: str) -> bool:
        """Replay a terminal result without executing or renewing its expiry."""
        cached = self._idempotency.get_cached_result(command_id)
        if cached is not None:
            LOGGER.info(
                "Duplicate command %s detected via idempotency guard (processed at %s)",
                command_id,
                cached.processed_at.isoformat(),
            )
            await self._publish_ack(
                command_name,
                command_id,
                cached.status,
                stage=cached.stage,
                error_code=cached.error_code,
                error_message=cached.error_message,
                result=cached.result,
                skipped=True,  # ADR-0013 Appendix D: indicate duplicate detection
            )
            return True

        return False

    @property
    def pending_count(self) -> int:
        return len(self._inflight)

    async def abandon_inflight(self, reason: str) -> None:
        """Abandon all inflight and pending state commands.

        Called during agent shutdown/restart to notify cloud that
        commands will not be completed.
        """
        # Commands pending confirmation are also in flight. Take ownership
        # once so a disconnect cannot publish two terminal ACKs for one ID.
        commands = {**self._inflight, **self._pending_state_commands}
        self._inflight.clear()
        self._acting_interventions.clear()
        self._pending_state_commands.clear()
        for command_id, tracked in commands.items():
            try:
                await self._publish_ack(
                    tracked.command_name, command_id, "failed", stage="execution",
                    error_code="agent_restart", error_message=reason,
                )
                details = {"reason": "agent_restart", "detail": reason}
                if isinstance(tracked, _PendingStateCommand):
                    details["expectedState"] = tracked.expected_state
                self._record_command_state(tracked.message, "abandoned", details=details)
            except Exception:
                LOGGER.exception("Failed to abandon command %s", command_id[:8])

    async def _execute(self, message: CommandMessage) -> Optional[Dict[str, Any]]:
        """Execute a command and return result details.

        Routing is performed via the ``self._dispatch`` table built in
        ``__init__``.  Handlers may be sync or async; both are normalised
        here.  Unknown commands raise ``CommandProcessingError`` with code
        ``unsupported_command`` so the caller emits a "failed" ACK on the
        execution stage.

        See ADR-0013 for command naming and ADR-0039 for Hot/Cold Path
        routing (Hot/Cold Path classification lives in
        ``PrinterCommandNames.HOT_PATH_COMMANDS`` and is enforced cloud-side,
        not here).
        """
        LOGGER.debug(
            "[CommandDispatch] Executing command: %s (id=%s)",
            message.command,
            message.command_id[:8],
        )

        handler = self._dispatch.get(message.command)
        if handler is None:
            LOGGER.warning(
                "Unknown command received: %s (id=%s)",
                message.command,
                message.command_id[:8],
            )
            raise CommandProcessingError(
                f"Unknown command: {message.command}",
                code="unsupported_command",
                command_id=message.command_id,
            )

        result = handler(message)
        if inspect.isawaitable(result):
            result = await result
        return result

    def _matches_confirmation(self, message: CommandMessage) -> bool:
        if message.parameters.get("source") != "sentinel":
            return True
        return (message.command_id in self._acting_interventions and self._telemetry is not None
                and self._telemetry.confirms_intervention(message.parameters))

    async def _guard_intervention(self, message: CommandMessage) -> None:
        params = message.parameters
        try:
            captured = datetime.fromisoformat(params["capturedAt"])
            expires = datetime.fromisoformat(params["expiresAt"])
            if (not params.get("printJobId") or not self._telemetry or
                    not captured <= datetime.now(timezone.utc) < expires or
                    not await self._telemetry.validate_intervention(params, captured) or
                    message.command_id not in self._inflight or datetime.now(timezone.utc) >= expires):
                raise ValueError("stale intervention")
        except (ValueError, KeyError, TypeError, OSError) as exc:
            raise CommandProcessingError("Unverified Sentinel target", code="stale_session",
                                         command_id=message.command_id) from exc
        try:
            self._idempotency.reserve_intervention(message.command_id)
        except OSError as exc:
            raise CommandProcessingError("No durable reservation", code="reservation_failed",
                                         command_id=message.command_id) from exc
        if datetime.now(timezone.utc) >= expires:
            raise CommandProcessingError("Expired intervention", code="expired", command_id=message.command_id)
        self._acting_interventions.add(message.command_id)

    async def _execute_print_action(
        self, message: CommandMessage, action: str
    ) -> Dict[str, Any]:
        """Execute a print control action (pause / resume / cancel).

        Moonraker may not push state changes via WebSocket for these
        commands, so we actively trigger an immediate print_stats query
        to ensure the orchestrator observes the transition.
        """
        if action == "pause" and message.parameters.get("source") == "sentinel":
            await self._guard_intervention(message)
        try:
            await self._moonraker.execute_print_action(action)
        except ValueError as exc:
            raise CommandProcessingError(
                str(exc), code="unsupported_command", command_id=message.command_id
            ) from exc
        except Exception as exc:  # pragma: no cover - networking errors
            raise CommandProcessingError(
                f"Moonraker command failed: {exc}",
                code="moonraker_error",
                command_id=message.command_id,
            ) from exc

        if self._telemetry is not None:
            try:
                await self._telemetry.request_print_state_query()
            except Exception as exc:  # pragma: no cover - non-critical
                LOGGER.debug("Failed to request print state query: %s", exc)

        return {"command": message.command}

    async def _publish_ack(
        self,
        command_name: str,
        command_id: Optional[str],
        status: str,
        *,
        stage: str = "execution",
        error_code: Optional[str] = None,
        error_message: Optional[str] = None,
        result: Optional[Dict[str, Any]] = None,
        skipped: bool = False,
    ) -> None:
        """Publish command acknowledgment to MQTT using $-prefix envelope.

        Best-effort: terminal outcomes are recorded in the idempotency table
        before publishing, and publish failures are logged but never raised,
        so callers can rely on post-ACK bookkeeping always running.

        Args:
            command_name: The command name (e.g., "print:pause").
            command_id: Unique command identifier.
            status: ACK status ("accepted", "completed", "failed").
            stage: Processing stage ("dispatch", "execution").
            error_code: Error code if failed.
            error_message: Error message if failed.
            result: Optional result data from command execution.
            skipped: If True, indicates this is a duplicate command replay (ADR-0013 Appendix D).
        """
        topic = _build_ack_topic(self._device_id, command_name)
        acknowledged_at = datetime.now(timezone.utc).replace(microsecond=0)
        stage_value = stage.lower()
        effective_command_id = command_id or ""

        # Build payload (business data)
        ack_payload: Dict[str, Any] = {
            "commandId": effective_command_id,
            "status": status,
            "stage": stage_value,
        }

        # ADR-0013 Appendix D: Indicate duplicate detection
        if skipped:
            ack_payload["skipped"] = True

        if self._tenant_id:
            ack_payload["tenantId"] = self._tenant_id
        if self._printer_id:
            ack_payload["printerId"] = self._printer_id
        correlation: Dict[str, Any] = {}
        if self._tenant_id:
            correlation["tenantId"] = self._tenant_id
        if self._printer_id:
            correlation["printerId"] = self._printer_id
        if correlation:
            ack_payload["correlation"] = correlation

        if error_code or error_message:
            reason: Dict[str, Any] = {}
            if error_code:
                reason["code"] = error_code
            if error_message:
                reason["message"] = error_message
            if reason:
                ack_payload["reason"] = reason

        # Include execution result data (e.g., capture details, uploaded file info)
        if result is not None:
            ack_payload["result"] = result

        # Build $-prefix envelope (D16) — $ts serves as acknowledgedAt, no separate timestamps object
        document: Dict[str, Any] = {
            "$v": 1,
            "$type": "command.ack",
            "$id": str(uuid7()),
            "$ts": acknowledged_at.isoformat(timespec="seconds"),
            "$origin": f"moonraker-owl@{__version__}",
            "deviceId": self._device_id,
            "payload": ack_payload,
        }

        payload_bytes = json.dumps(document).encode("utf-8")

        # Record the terminal outcome in the idempotency table BEFORE
        # publishing. If the publish then fails (MQTT briefly down), a
        # cloud-side retry is still answered from the cached result via
        # _replay_duplicate instead of falling into the silent inflight-drop
        # path — and the buffered publish goes out on reconnect.
        if stage_value == "execution" and effective_command_id and not skipped:
            self._idempotency.mark_processed(
                effective_command_id,
                status=status,
                stage=stage_value,
                error_code=error_code,
                error_message=error_message,
                result=result,
            )

        try:
            self._mqtt.publish(
                topic,
                payload_bytes,
                qos=1,
                retain=False,
                buffer_on_failure=True,
            )
        except Exception as exc:
            # ACK publishing is best-effort and must never raise: callers rely
            # on it so _finish_inflight and terminal-state recording always
            # run. Disconnected publishes are buffered for replay on
            # reconnect (buffer_on_failure), so reaching here means a real
            # defect — log it loudly.
            LOGGER.warning(
                "Failed to publish %s ACK for command %s: %s",
                status,
                effective_command_id[:8],
                exc,
                exc_info=True,
            )
