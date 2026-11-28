"""Main application entry-point for moonraker-owl."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Awaitable, Callable, Optional

from . import constants
from .adapters import MQTTClient, MQTTConnectionError
from .adapters.s3_upload import S3UploadClient
from .adapters.thumbnail_uploader import ThumbnailUploader
from .adapters.timelapse_uploader import TimelapseUploader
from .backends import MoonrakerBackend
from .cloud_config import CloudConfigManager
from .commands import CommandConfigurationError, CommandProcessor
from .config import OwlConfig, load_config, merge_credentials
from .connection import ConnectionCoordinator, ReconnectReason
from .core import PrinterBackend, PrinterHealthAssessment
from .core.job_registry import PrintJobRegistry
from .disconnect_event_publisher import DisconnectEventPublisher
from .health import HealthReporter, HealthServer
from .health_publisher import HealthPublisher
from .logging import configure_logging
from .metadata import MetadataReporter, MetadataReporterConfig
from .telemetry import (
    TelemetryConfigurationError,
    TelemetryPublisher,
)
from .token_manager import TokenManager

LOGGER = logging.getLogger(__name__)


@dataclass
class AppContext:
    config: OwlConfig


class AgentState(str, Enum):
    COLD_START = "cold_start"
    AWAITING_MQTT = "awaiting_mqtt"
    AWAITING_MOONRAKER = "awaiting_moonraker"
    ACTIVE = "active"
    DEGRADED = "degraded"
    RECOVERING = "recovering"
    STOPPING = "stopping"


_MONITOR_MIN_INTERVAL_SECONDS = 5
"""Floor for the Moonraker health-check loop to avoid hammering the API."""

_ALLOWED_TRANSITIONS: dict[AgentState, set[AgentState]] = {
    AgentState.COLD_START: {
        AgentState.COLD_START,
        AgentState.AWAITING_MQTT,
        AgentState.STOPPING,
    },
    AgentState.AWAITING_MQTT: {
        AgentState.AWAITING_MOONRAKER,
        AgentState.DEGRADED,
        AgentState.STOPPING,
    },
    AgentState.AWAITING_MOONRAKER: {
        AgentState.ACTIVE,
        AgentState.DEGRADED,
        AgentState.STOPPING,
    },
    AgentState.ACTIVE: {
        AgentState.DEGRADED,
        AgentState.RECOVERING,
        AgentState.STOPPING,
    },
    AgentState.DEGRADED: {
        AgentState.COLD_START,
        AgentState.AWAITING_MQTT,
        AgentState.AWAITING_MOONRAKER,
        AgentState.ACTIVE,
        AgentState.DEGRADED,
        AgentState.RECOVERING,
        AgentState.STOPPING,
    },
    AgentState.RECOVERING: {
        # _start_services() can be re-entered from RECOVERING (startup retry
        # loop) and re-runs the full COLD_START -> AWAITING_* -> ACTIVE chain.
        AgentState.COLD_START,
        AgentState.AWAITING_MQTT,
        AgentState.AWAITING_MOONRAKER,
        AgentState.ACTIVE,
        AgentState.DEGRADED,
        AgentState.STOPPING,
    },
    AgentState.STOPPING: set(),
}


class MoonrakerOwlApp:
    """Coordinates application startup and shutdown.

    This class orchestrates the Owl agent lifecycle, managing:
    - MQTT connectivity and authentication
    - Printer backend health monitoring
    - Telemetry publishing and command processing
    - State machine transitions

    The printer backend can be injected for testing or to support
    different printer control systems (Moonraker, OctoPrint, etc.).
    """

    def __init__(
        self,
        config: Optional[OwlConfig] = None,
        *,
        printer_backend: Optional[PrinterBackend] = None,
    ) -> None:
        """Initialize the Owl agent.

        Args:
            config: Application configuration. If None, loads from default path.
            printer_backend: Printer backend implementation. If None, creates
                           MoonrakerBackend from config.
        """
        self._config = config or load_config()
        merge_credentials(self._config)
        self._context = AppContext(config=self._config)
        # Create default backend if not provided
        self._printer_backend: Optional[PrinterBackend] = (
            printer_backend or MoonrakerBackend(self._config.moonraker)
        )
        self._mqtt_client: Optional[MQTTClient] = None
        self._token_manager: Optional[TokenManager] = None
        self._connection_coordinator: Optional[ConnectionCoordinator] = None
        self._telemetry_publisher: Optional[TelemetryPublisher] = None
        self._command_processor: Optional[CommandProcessor] = None
        self._shutdown_event: Optional[asyncio.Event] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._stopping = False
        self._fatal_exit_code: Optional[int] = None
        self._last_disconnect_rc: Optional[int] = None
        self._health = HealthReporter()
        self._health_server: Optional[HealthServer] = None
        self._state = AgentState.COLD_START
        self._state_detail: Optional[str] = None
        self._device_id: Optional[str] = None
        self._base_topic: Optional[str] = None
        self._mqtt_ready = False
        self._telemetry_ready = False
        self._commands_ready = False
        self._moonraker_failures = 0
        self._moonraker_monitor_task: Optional[asyncio.Task[None]] = None
        self._startup_retry_task: Optional[asyncio.Task[None]] = None
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._moonraker_breaker_tripped = False
        self._telemetry_status_listener: Callable[[dict[str, Any]], Awaitable[None]] = (
            self._handle_telemetry_status_update
        )
        self._status_listener_registered = False
        self._moonraker_recovery_lock: Optional[asyncio.Lock] = None
        self._component_restart_lock: Optional[asyncio.Lock] = None
        # Serializes every runtime component (re)start path so telemetry.start()
        # and processor.start() can never run concurrently on the shared
        # publisher/processor instances (see _start_runtime_components).
        self._runtime_start_lock: Optional[asyncio.Lock] = None
        self._connection_recovery_epoch = 0
        self._connection_restore_requested_epoch = 0
        self._connection_restore_completed_epoch = 0
        self._connection_restore_reason: Optional[ReconnectReason] = None
        self._connection_restore_task: Optional[asyncio.Task[None]] = None
        # Track last reconnection reason for state preservation decisions
        self._last_reconnect_reason: Optional[ReconnectReason] = None
        # Sliding window of MQTT-5 rc=142 (session taken over) disconnects,
        # used to hard-back-off and alert on duplicate-agent ping-pong.
        self._session_takeover_times: "deque[float]" = deque()
        # Shared registry for PrintJob ID mapping (populated by job:registered commands)
        self._job_registry = PrintJobRegistry()
        # Metadata reporter for device capability reporting (ADR-0032)
        self._metadata_reporter: Optional[MetadataReporter] = None
        # Periodic MQTT self-health snapshot publisher (audit Q6)
        self._health_publisher: Optional[HealthPublisher] = None
        # Cloud configuration manager (ADR-0040 — Tier C config)
        self._cloud_config_manager: Optional[CloudConfigManager] = None
        # Agent-Initiated timelapse uploader (replaces task:upload-timelapse)
        self._timelapse_uploader: Optional["TimelapseUploader"] = None
        # Agent-Initiated thumbnail uploader (replaces task:upload-thumbnail)
        self._thumbnail_uploader: Optional["ThumbnailUploader"] = None

    @property
    def _moonraker_client(self) -> Any:
        """Backward-compatible access to underlying Moonraker client.

        This property provides access to the MoonrakerClient for components
        that haven't been migrated to use the PrinterBackend abstraction.

        Deprecated: Use self._printer_backend methods instead.
        """
        backend = self._printer_backend
        if backend is None:
            return None
        # MoonrakerBackend exposes .client property
        return getattr(backend, "client", None)

    async def run(self) -> None:
        """Run the main supervisor loop.

        Currently this is a placeholder that will be extended in subsequent phases.
        """

        self._loop = asyncio.get_running_loop()
        self._shutdown_event = asyncio.Event()
        self._moonraker_recovery_lock = asyncio.Lock()
        self._component_restart_lock = asyncio.Lock()
        self._runtime_start_lock = asyncio.Lock()

        LOGGER.info("moonraker-owl starting with config: %s", self._config.path)
        started = await self._start_services()
        if not started:
            LOGGER.warning("Service startup incomplete; running in degraded mode")
            # Start background retry loop for service initialization
            self._startup_retry_task = asyncio.create_task(self._startup_retry_loop())

        try:
            await self._idle_loop()
        except asyncio.CancelledError:
            LOGGER.info("moonraker-owl received shutdown signal")
            raise
        finally:
            await self._stop_services()

    async def _startup_retry_loop(self) -> None:
        """Retry service startup periodically when initial startup fails.

        Uses exponential backoff with a maximum interval. Stops when services
        start successfully or shutdown is requested.
        """
        base_delay = 5.0  # Start with 5 seconds
        max_delay = 60.0  # Cap at 60 seconds
        delay = base_delay

        while not self._stopping:
            LOGGER.info(
                "Retrying service startup in %.1f seconds...", delay
            )
            try:
                await asyncio.sleep(delay)
            except asyncio.CancelledError:
                LOGGER.debug("Startup retry loop cancelled")
                return

            if self._stopping:
                return

            # Another recovery path (Moonraker recovery / connection restored)
            # may have already brought the runtime up. Re-running full startup
            # would race those paths and needlessly restart components, so defer
            # to them once the agent is active.
            if self._state == AgentState.ACTIVE:
                LOGGER.info(
                    "Runtime already active; stopping startup retry loop"
                )
                return

            # Check stopping flag before and after the attempt because
            # _start_services resets _stopping to False internally.
            stopping_before = self._stopping
            try:
                # When the MQTT infrastructure (TokenManager, MQTT client,
                # coordinator + reconnect supervisor) is already up and
                # self-healing, only the runtime portion failed — a boot-order
                # race where Klipper/Moonraker was still starting. Retry just
                # that instead of a full _start_services(), which would tear
                # down and rebuild the whole stack, churn the broker session,
                # and briefly drop the reconnect supervisor.
                coordinator = self._connection_coordinator
                if coordinator is not None and coordinator.is_supervising:
                    if self._state == AgentState.DEGRADED:
                        if self._printer_backend is None:
                            LOGGER.info(
                                "MQTT infrastructure is up but printer backend is missing; "
                                "rebuilding services"
                            )
                            started = await self._start_services()
                        else:
                            LOGGER.info(
                                "MQTT infrastructure already up; retrying runtime "
                                "components only"
                            )
                            started = await self._retry_runtime_components()
                    else:
                        # MQTT is transiently reconnecting (RECOVERING): the
                        # coordinator and connection-restored path own recovery.
                        # Don't tear it down — wait and re-check next iteration.
                        LOGGER.debug(
                            "Infrastructure self-healing in progress; deferring retry"
                        )
                        started = False
                else:
                    LOGGER.info("Attempting to restart services...")
                    started = await self._start_services()
            except Exception:
                # A raising startup attempt must never kill the retry loop;
                # back off and try again.
                LOGGER.exception("Service startup attempt raised; will retry")
                started = False
            if stopping_before:
                self._stopping = True
                return

            if started:
                LOGGER.info("Service startup succeeded on retry")
                return

            # Exponential backoff
            delay = min(delay * 2, max_delay)
            LOGGER.warning(
                "Service startup still incomplete; next retry in %.1f seconds",
                delay,
            )

    async def _retry_runtime_components(self) -> bool:
        """Retry only the runtime portion (telemetry + command processor).

        Used by the startup-retry loop when the MQTT infrastructure is already
        up and self-healing but the runtime failed to start (boot-order race).
        Mirrors the tail of ``_start_services``: on success it promotes the
        agent to ACTIVE and re-triggers metadata reporting, without rebuilding
        the connection stack.
        """
        try:
            runtime_ready = await self._start_runtime_components()
        except Exception:
            LOGGER.exception("Runtime-only retry raised; will retry")
            runtime_ready = False

        if runtime_ready:
            await self._transition_state(AgentState.ACTIVE, detail="runtime ready")
            # Signal MetadataReporter that Moonraker is confirmed reachable.
            if self._metadata_reporter is not None:
                LOGGER.info("Triggering metadata report (runtime ready on retry)")
                self._metadata_reporter.force_report_now()
            return True

        await self._transition_state(
            AgentState.DEGRADED, detail="runtime initialisation incomplete"
        )
        return False

    async def _transition_state(
        self, state: AgentState, *, detail: Optional[str] = None
    ) -> None:
        if state == self._state and detail == self._state_detail:
            return

        allowed = _ALLOWED_TRANSITIONS.get(self._state, set())
        if state not in allowed:
            LOGGER.error(
                "Invalid state transition: %s -> %s (allowed: %s)",
                self._state.value,
                state.value,
                ", ".join(s.value for s in sorted(allowed, key=lambda s: s.value)) or "none",
            )
            return

        previous = self._state
        self._state = state
        self._state_detail = detail

        message_detail = detail or state.value
        LOGGER.info("Agent: %s -> %s", previous.value, state.value)
        await self._health.set_agent_state(
            state.value,
            healthy=state == AgentState.ACTIVE,
            detail=message_detail,
        )

    def _spawn_background(
        self, coro: "Awaitable[None]", *, name: str
    ) -> "asyncio.Task[None]":
        """Create a tracked background task with crash-visible exception handling.

        Fire-and-forget ``asyncio.create_task`` calls drop their references and
        silently swallow exceptions if no one awaits the task. This helper keeps
        a strong reference until completion and logs any unhandled exception so
        background failures are never invisible.
        """

        task = asyncio.ensure_future(coro)
        self._background_tasks.add(task)

        def _on_done(completed: "asyncio.Task[None]") -> None:
            self._background_tasks.discard(completed)
            if completed.cancelled():
                return
            exc = completed.exception()
            if exc is not None:
                LOGGER.error(
                    "Background task '%s' failed: %s", name, exc, exc_info=exc
                )

        task.add_done_callback(_on_done)
        return task

    def _schedule_state_transition(
        self, state: AgentState, *, detail: Optional[str] = None
    ) -> None:
        loop = self._loop
        if loop is None:
            return

        async def _runner() -> None:
            await self._transition_state(state, detail=detail)

        try:
            current_loop = asyncio.get_running_loop()
        except RuntimeError:
            current_loop = None

        if current_loop is loop:
            self._spawn_background(_runner(), name=f"state-transition:{state.value}")
        else:
            asyncio.run_coroutine_threadsafe(_runner(), loop)

    def _schedule_health_update(
        self, name: str, healthy: bool, detail: Optional[str]
    ) -> None:
        loop = self._loop
        if loop is None:
            return

        async def _runner() -> None:
            await self._health.update(name, healthy, detail)

        loop.call_soon_threadsafe(
            lambda: self._spawn_background(_runner(), name=f"health-update:{name}")
        )

    def _command_health_detail(self, baseline: Optional[str] = None) -> Optional[str]:
        processor = self._command_processor
        if processor is None:
            return baseline

        pending = getattr(processor, "pending_count", 0)
        detail_parts: list[str] = []
        if baseline:
            detail_parts.append(baseline)
        if pending > 0:
            detail_parts.append(f"pending_commands={pending}")
        if not detail_parts:
            return None
        return " ".join(detail_parts)

    async def _idle_loop(self) -> None:
        LOGGER.info("moonraker-owl supervisor active; awaiting shutdown signal")
        if self._shutdown_event is None:
            self._shutdown_event = asyncio.Event()
        await self._shutdown_event.wait()

    @classmethod
    def start(cls, config: Optional[OwlConfig] = None) -> None:
        instance = cls(config=config)
        configure_logging(
            instance._config.logging.level,
            log_path=instance._config.logging.path,
            log_network=instance._config.logging.log_network,
            max_bytes=instance._config.logging.max_bytes,
            backup_count=instance._config.logging.backup_count,
        )
        try:
            asyncio.run(instance.run())
        except KeyboardInterrupt:
            LOGGER.info("moonraker-owl received shutdown signal")

        if instance._fatal_exit_code is not None:
            raise SystemExit(instance._fatal_exit_code)

    async def _teardown_partially_started_services(self) -> None:
        """Clean up partially-started services before retrying startup.

        Prevents resource leaks and duplicate MQTT connections when
        ``_start_services()`` is called again after a partial failure.
        The old MQTTClient connecting with the same ``client_id`` causes
        EMQX session-takeover, which triggers a disconnect → reconnect
        storm between the orphaned and new coordinators.
        """
        # 1. Stop coordinator supervisor first so its reconnect loop won't
        #    react to the disconnect we're about to trigger.
        if self._connection_coordinator is not None:
            try:
                await self._connection_coordinator.stop_supervisor()
            except Exception:
                pass
            # Null out BEFORE disconnecting the client so the paho
            # on_disconnect callback (which reads self._connection_coordinator)
            # short-circuits instead of feeding events into the dead coordinator.
            self._connection_coordinator = None

        # 2. Stop the health publisher BEFORE disconnecting MQTT: its periodic
        #    tick publishes to the broker, so leaving it running across the
        #    retry gap just spams "publish failed (rc=4)" warnings.
        if self._health_publisher is not None:
            await self._stop_health_publisher()

        # 3. Disconnect MQTT client (fires on_disconnect callback, but
        #    coordinator is None so _on_mqtt_disconnect is a no-op).
        if self._mqtt_client is not None:
            try:
                await self._mqtt_client.disconnect()
            except Exception:
                pass
            self._mqtt_client = None

        # 4. Stop token-manager renewal loop.
        if self._token_manager is not None:
            try:
                await self._token_manager.stop()
            except Exception:
                pass
            self._token_manager = None

        # 5. Stop remaining optional services that hold sockets / aiohttp
        #    sessions (avoids "Unclosed client session" warnings). These are
        #    HTTP/S3-based, so they are unaffected by the MQTT disconnect.
        if self._metadata_reporter is not None:
            try:
                await self._metadata_reporter.stop()
            except Exception:
                pass
            self._metadata_reporter = None

        if self._cloud_config_manager is not None:
            try:
                await self._cloud_config_manager.stop()
            except Exception:
                pass
            self._cloud_config_manager = None

        if self._timelapse_uploader is not None:
            try:
                await self._timelapse_uploader.stop()
            except Exception:
                pass
            self._timelapse_uploader = None

        if self._thumbnail_uploader is not None:
            try:
                await self._thumbnail_uploader.stop()
            except Exception:
                pass
            self._thumbnail_uploader = None

        # 6. Release the health-server port so the new attempt can bind it.
        await self._stop_health_server()

    def _ensure_printer_backend(self) -> None:
        """Recreate the printer backend if a failure path tore it down.

        The backend owns the local Moonraker connection and must outlive
        cloud-side (MQTT) startup failures, but it is otherwise created only
        in ``__init__``. Without this guard a torn-down backend stranded every
        startup retry: the loop logged "printer backend is missing; rebuilding
        services" forever while ``_start_runtime_components_locked`` bailed on
        the None check, and the agent never returned to ACTIVE (staging
        incident 2026-10: printer flapped Online/Offline every 60s with no
        telemetry until the process was restarted).
        """
        if self._printer_backend is None:
            LOGGER.info("Printer backend missing; recreating from config")
            self._printer_backend = MoonrakerBackend(self._config.moonraker)

    async def _start_services(self) -> bool:
        # Tear down any resources left over from a previous failed attempt
        # to prevent session-takeover storms and port conflicts.
        await self._teardown_partially_started_services()

        self._ensure_printer_backend()

        await self._transition_state(AgentState.COLD_START, detail="initialising")

        device_id = _resolve_device_id(self._config)
        client_id = _build_client_id(device_id)
        self._device_id = device_id
        self._base_topic = (
            constants.MQTTTopics.resolve(constants.MQTTTopics.BASE, device_id)
            if device_id
            else None
        )

        self._stopping = False
        self._last_disconnect_rc = None
        self._mqtt_ready = False
        self._telemetry_ready = False
        self._commands_ready = False

        await self._health.update("mqtt", False, "initialising")
        await self._health.update("moonraker", False, "awaiting mqtt connectivity")
        await self._health.update("telemetry", False, "awaiting mqtt connectivity")
        await self._health.update("commands", False, "awaiting mqtt connectivity")

        # Initialize TokenManager (JWT authentication - required)
        if not self._config.cloud.device_private_key:
            LOGGER.error(
                "Device private key not found. JWT authentication is required. "
                "Please link your device: moonraker-owl link"
            )
            return False

        if not device_id:
            LOGGER.error("Device ID not found in configuration")
            return False

        try:
            LOGGER.info("Initializing TokenManager for JWT authentication")
            self._token_manager = TokenManager(
                device_id=device_id,
                private_key_b64=self._config.cloud.device_private_key,
                base_url=self._config.cloud.base_url,
                on_revoked=self._on_credentials_revoked,
            )
            await self._token_manager.start()
            LOGGER.info("TokenManager initialized successfully")
            # Start the renewal loop immediately (P1-10): a slow initial MQTT
            # connect must never be able to let the freshly-issued token expire
            # before background renewal kicks in. _on_token_renewed null-guards
            # the (not-yet-created) MQTT coordinator, so this is safe here.
            self._token_manager.start_renewal_loop(on_renewed=self._on_token_renewed)
        except Exception as exc:
            LOGGER.error("Failed to initialize TokenManager: %s", exc, exc_info=True)
            # Clean up resources on failure
            if self._token_manager:
                await self._token_manager.stop()
                self._token_manager = None
            return False

        # Start MetadataReporter (ADR-0032) - non-blocking, fire-and-forget
        await self._start_metadata_reporter(device_id)

        # Initialize CloudConfigManager (ADR-0040 — Tier C config)
        # Load LKG cache first (Layer 2, sync, immediate) so runtime
        # components start with best-known Tier C values.
        ccm = CloudConfigManager(
            config=self._config,
            device_id=device_id,
            base_url=self._config.cloud.base_url,
            token_provider=self._token_manager.get_token,
        )
        ccm.register_callback(self._on_cloud_config_changed)
        ccm.load_lkg()
        self._cloud_config_manager = ccm

        self._mqtt_client = MQTTClient(
            self._config.cloud, client_id=client_id, token_manager=self._token_manager
        )
        self._mqtt_client.register_disconnect_handler(self._on_mqtt_disconnect)
        self._mqtt_client.register_connect_handler(self._on_mqtt_connect)

        # Configure Last Will and Testament (LWT) for crash detection (D5)
        # The broker publishes this message if the agent disconnects unexpectedly.
        # Note: $ts/lastUpdated are set at registration time, not crash time.
        lwt_payload = self._build_offline_status_envelope(device_id, "Connection lost (LWT)")
        lwt_topic = constants.MQTTTopics.for_device(str(device_id)).status
        self._mqtt_client.set_last_will(
            topic=lwt_topic,
            payload=json.dumps(lwt_payload).encode("utf-8"),
            qos=1,
            retain=True,
        )
        LOGGER.info("LWT configured on topic %s", lwt_topic)

        # Create ConnectionCoordinator with session expiry from config
        resilience = self._config.resilience
        session_expiry = resilience.session_expiry_seconds
        if session_expiry <= 0:
            session_expiry = None

        self._connection_coordinator = ConnectionCoordinator(
            mqtt_client=self._mqtt_client,
            token_manager=self._token_manager,
            resilience_config=resilience,
            session_expiry=session_expiry,
        )

        # Register callbacks with coordinator
        self._connection_coordinator.register_disconnected_callback(
            self._on_connection_lost
        )
        self._connection_coordinator.register_fatal_supervisor_failure_callback(
            self._on_unrecoverable_connection_supervisor_failure
        )
        self._connection_coordinator.register_reconnected_callback(
            self._on_connection_restored
        )

        # Publish precise per-disconnect events (ADR-0045). Planned token-refresh
        # cycles produce no record, so this only fires for unexpected churn.
        disconnect_event_publisher = DisconnectEventPublisher(
            mqtt_client=self._mqtt_client,
            device_id=device_id,
        )
        self._connection_coordinator.register_disconnect_event_callback(
            disconnect_event_publisher.publish
        )

        await self._transition_state(
            AgentState.AWAITING_MQTT,
            detail="connecting to mqtt broker",
        )

        mqtt_connected = await self._connect_mqtt()
        if not mqtt_connected:
            # The printer backend is local-printer infrastructure and must
            # survive a cloud-side connect failure; tearing it down here once
            # stranded the agent in an unrecoverable degraded loop.
            await self._transition_state(AgentState.DEGRADED, detail="mqtt unavailable")
            return False

        # Subscribe to cloud config notification topics (ADR-0040)
        self._subscribe_config_notifications()

        # Unconditional cloud config fetch after initial MQTT connect (Layer 3)
        if self._cloud_config_manager is not None:
            await self._cloud_config_manager.fetch(force=True)

        await self._transition_state(
            AgentState.AWAITING_MOONRAKER,
            detail="mqtt connected; starting runtime",
        )

        # A transient runtime-component failure (e.g. Klipper not ready yet
        # during a boot-order race) must not abort startup before the reconnect
        # supervisor is running. Otherwise the agent can still reach ACTIVE via a
        # recovery path but with no supervisor, and never reconnect after the
        # next disconnect (staging 2026-08-01: broker kicked the client at token
        # expiry and nothing reconnected). Recovery paths already treat this
        # failure as non-fatal; make initial startup consistent.
        try:
            runtime_ready = await self._start_runtime_components()
        except Exception:
            LOGGER.exception(
                "Runtime component startup failed; continuing to start resilience "
                "infrastructure in degraded mode"
            )
            runtime_ready = False

        await self._start_health_server()
        self._start_moonraker_monitor()

        # Start connection supervisor via ConnectionCoordinator. This is critical
        # reconnect infrastructure and must run even when runtime startup failed.
        self._connection_coordinator.start_supervisor()

        # Start periodic MQTT health-snapshot publisher (audit Q6).
        await self._start_health_publisher(device_id)

        if runtime_ready:
            await self._transition_state(AgentState.ACTIVE, detail="runtime ready")
            # Signal MetadataReporter that Moonraker is confirmed reachable.
            # The reporter waits for this trigger before its first report.
            if self._metadata_reporter is not None:
                LOGGER.info("Triggering metadata report (runtime ready)")
                self._metadata_reporter.force_report_now()
        else:
            await self._transition_state(
                AgentState.DEGRADED, detail="runtime initialisation incomplete"
            )

        return runtime_ready

    async def _start_health_server(self) -> None:
        resilience = self._config.resilience
        if not resilience.health_enabled or resilience.health_port <= 0:
            return

        server = HealthServer(
            self._health,
            resilience.health_host,
            resilience.health_port,
        )
        try:
            await server.start()
        except OSError as exc:
            LOGGER.error("Failed to start health endpoint: %s", exc)
            await self._health.update("health-endpoint", False, str(exc))
        else:
            self._health_server = server
            await self._health.update("health-endpoint", True, None)

    async def _start_metadata_reporter(self, device_id: str) -> None:
        """Start the MetadataReporter for device capability reporting.

        This is a non-blocking operation. The reporter runs in the background
        and does not block MQTT connection or telemetry startup.
        """
        metadata_config = self._config.metadata
        if not metadata_config.enabled:
            LOGGER.info("Metadata reporting disabled by configuration")
            return

        if self._token_manager is None:
            LOGGER.warning("Cannot start MetadataReporter: TokenManager not available")
            return

        reporter_config = MetadataReporterConfig(
            api_base_url=self._config.cloud.base_url,
            moonraker_url=self._config.moonraker.url,
            moonraker_api_key=self._config.moonraker.api_key,
            device_id=device_id,
            refresh_interval_seconds=metadata_config.refresh_interval_hours * 3600,
            initial_retry_delay=metadata_config.initial_retry_delay_seconds,
            max_retry_delay=metadata_config.max_retry_delay_seconds,
            request_timeout=metadata_config.request_timeout_seconds,
        )

        self._metadata_reporter = MetadataReporter(
            config=reporter_config,
            token_provider=self._token_manager.get_token,
        )

        try:
            await self._metadata_reporter.start()
            LOGGER.info("MetadataReporter started (non-blocking)")
        except Exception as exc:
            LOGGER.warning("Failed to start MetadataReporter: %s", exc)
            # Don't fail startup - metadata reporting is optional
            if self._metadata_reporter is not None:
                await self._metadata_reporter.stop()
                self._metadata_reporter = None

    async def _stop_metadata_reporter(self) -> None:
        """Stop the MetadataReporter and clean up resources."""
        if self._metadata_reporter is None:
            return

        try:
            await self._metadata_reporter.stop()
        except Exception as exc:
            LOGGER.warning("Error stopping MetadataReporter: %s", exc)
        finally:
            self._metadata_reporter = None

    async def _start_health_publisher(self, device_id: str) -> None:
        """Start the periodic MQTT self-health snapshot publisher (audit Q6).

        Non-blocking and best-effort: a failure here must never abort startup,
        since health reporting is purely observability.
        """
        resilience = self._config.resilience
        if not resilience.health_report_enabled:
            LOGGER.info("MQTT health reporting disabled by configuration")
            return
        if self._mqtt_client is None:
            LOGGER.warning("Cannot start HealthPublisher: MQTT client not available")
            return

        # Idempotent: the startup-retry loop can call this repeatedly across
        # degraded retries. Stop any previous publisher first so we never orphan
        # a running task.
        await self._stop_health_publisher()

        self._health_publisher = HealthPublisher(
            mqtt_client=self._mqtt_client,
            device_id=device_id,
            moonraker=self._moonraker_client,
            publisher=self._telemetry_publisher,
            token_manager=self._token_manager,
            coordinator=self._connection_coordinator,
            interval_seconds=resilience.health_report_interval_seconds,
        )
        try:
            await self._health_publisher.start()
        except Exception as exc:
            LOGGER.warning("Failed to start HealthPublisher: %s", exc)
            self._health_publisher = None

    async def _stop_health_publisher(self) -> None:
        """Stop the MQTT health publisher and clean up."""
        if self._health_publisher is None:
            return
        try:
            await self._health_publisher.stop()
        except Exception as exc:
            LOGGER.warning("Error stopping HealthPublisher: %s", exc)
        finally:
            self._health_publisher = None

    def _start_moonraker_monitor(self) -> None:
        if (
            self._moonraker_monitor_task is not None
            and not self._moonraker_monitor_task.done()
        ):
            return
        if self._printer_backend is None:
            return
        self._moonraker_monitor_task = asyncio.create_task(self._monitor_moonraker())

    async def _stop_moonraker_monitor(self) -> None:
        if self._moonraker_monitor_task is None:
            return
        self._moonraker_monitor_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._moonraker_monitor_task
        self._moonraker_monitor_task = None

    def _invalidate_camera_discovery_cache(self) -> None:
        """Invalidate camera discovery cache on Moonraker reconnect.

        Call this when Moonraker connection recovers, as webcam configuration
        may have changed while disconnected.
        """
        backend = self._printer_backend
        if backend is None:
            return

        # MoonrakerBackend has invalidate_camera_cache method
        invalidate_method = getattr(backend, "invalidate_camera_cache", None)
        if invalidate_method is not None:
            invalidate_method()

    async def _register_moonraker_failure(
        self,
        reason: str,
        *,
        force_trip: bool = False,
        source: str = "monitor",
    ) -> None:
        detail = reason or "moonraker failure"
        self._moonraker_failures += 1
        await self._health.update("moonraker", False, detail)

        threshold = max(1, self._config.resilience.moonraker_breaker_threshold)
        if force_trip and self._moonraker_failures < threshold:
            self._moonraker_failures = threshold
        if self._moonraker_failures < threshold or self._moonraker_breaker_tripped:
            return

        LOGGER.warning(
            "Moonraker breaker tripped after %d failures%s [%s]: %s",
            self._moonraker_failures,
            " (forced)" if force_trip else "",
            source,
            detail,
        )
        self._moonraker_breaker_tripped = True
        await self._transition_state(
            AgentState.DEGRADED,
            detail="moonraker unavailable",
        )
        await self._publish_moonraker_degraded(detail)
        await self._deactivate_components(
            "moonraker unavailable",
            keep_telemetry=True,
        )

    async def _register_moonraker_recovery(self) -> None:
        self._moonraker_failures = 0
        await self._health.update("moonraker", True, None)

        lock = self._moonraker_recovery_lock
        if lock is None:
            lock = asyncio.Lock()
            self._moonraker_recovery_lock = lock

        async with lock:
            if not self._moonraker_breaker_tripped and self._telemetry_ready:
                return

            # Invalidate camera discovery cache - webcam config may have changed
            # Only do this when actually recovering from a tripped breaker
            self._invalidate_camera_discovery_cache()

            try:
                runtime_ready = await self._restart_components()
            except Exception:  # pragma: no cover - defensive logging
                LOGGER.exception("Failed to restart runtime after Moonraker recovery")
                await self._transition_state(
                    AgentState.DEGRADED,
                    detail="moonraker recovered but restart failed",
                )
                return

            if runtime_ready:
                self._moonraker_breaker_tripped = False
                await self._transition_state(
                    AgentState.ACTIVE,
                    detail="moonraker recovered",
                )
                # Re-report metadata — providers may have been unreachable.
                if self._metadata_reporter is not None:
                    LOGGER.info("Triggering metadata report (moonraker recovered)")
                    self._metadata_reporter.force_report_now()
            else:
                await self._transition_state(
                    AgentState.DEGRADED,
                    detail="moonraker recovered; runtime still initialising",
                )

    async def _publish_moonraker_degraded(self, reason: str) -> None:
        if self._telemetry_publisher is None:
            return

        detail = reason or "Moonraker unavailable"
        try:
            await self._telemetry_publisher.publish_system_status(
                printer_state="error",
                message=detail,
            )
        except Exception:  # pragma: no cover - defensive logging
            pass  # Best-effort degraded status publish

    async def _handle_telemetry_status_update(self, payload: dict[str, Any]) -> None:
        assessment = self._analyse_moonraker_snapshot(payload)
        if not assessment.healthy:
            await self._register_moonraker_failure(
                assessment.detail or "moonraker telemetry failure",
                force_trip=assessment.force_trip,
                source="status-listener",
            )
            return

        if self._moonraker_failures == 0 and not self._moonraker_breaker_tripped:
            return

        await self._register_moonraker_recovery()

    async def _monitor_moonraker(self) -> None:
        """Monitor printer health via PrinterBackend.assess_health()."""
        resilience = self._config.resilience
        interval = max(_MONITOR_MIN_INTERVAL_SECONDS, resilience.heartbeat_interval_seconds)

        while not self._stopping:
            try:
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                break

            if self._stopping:
                break

            if not self._mqtt_ready or self._printer_backend is None:
                self._moonraker_failures = 0
                continue

            assessment = await self._printer_backend.assess_health()
            if not assessment.healthy:
                await self._register_moonraker_failure(
                    assessment.detail or "printer reported error",
                    force_trip=assessment.force_trip,
                )
                continue

            await self._register_moonraker_recovery()

    def _analyse_moonraker_snapshot(
        self, snapshot: dict[str, Any]
    ) -> PrinterHealthAssessment:
        """Analyse a snapshot using the backend's health analysis.

        This method delegates to MoonrakerBackend._analyse_snapshot() if available,
        otherwise returns a generic healthy assessment.
        """
        backend = self._printer_backend
        if backend is None:
            return PrinterHealthAssessment(healthy=True)

        # Try to use backend's analysis method if available
        analyse_method = getattr(backend, "_analyse_snapshot", None)
        if analyse_method is not None:
            return analyse_method(snapshot)

        # Fallback: assume healthy if no analysis available
        return PrinterHealthAssessment(healthy=True)

    async def _connect_mqtt(self) -> bool:
        """Establish initial MQTT connection via ConnectionCoordinator."""
        if self._connection_coordinator is None:
            return False

        # Startup precheck (P1-10): if anything between token issuance and now
        # has pushed the token within its safety buffer, refresh before we
        # attempt to authenticate against the broker.
        if self._token_manager is not None:
            try:
                await self._token_manager.ensure_valid_token()
            except Exception as exc:  # noqa: BLE001 - log and continue to connect
                LOGGER.warning("Token precheck refresh failed: %s", exc)

        try:
            await self._connection_coordinator.connect()
        except MQTTConnectionError as exc:
            await self._health.update("mqtt", False, str(exc))
            LOGGER.error("MQTT connection failed: %s", exc)
            return False

        self._mqtt_ready = True
        await self._health.update("mqtt", True, None)

        return True

    async def _start_runtime_components(
        self, *, preserve_print_state: bool = False
    ) -> bool:
        # Serialize every runtime component (re)start path — initial startup,
        # the startup-retry loop, connection-restored, and Moonraker recovery —
        # through a single lock. Without it two paths can call telemetry.start()
        # / processor.start() on the shared instances concurrently and corrupt
        # the publisher's worker + Moonraker subscription, silently killing
        # telemetry while the printer still appears online (staging incident
        # 2026-07-30: printer online but no telemetry after a boot-order race).
        lock = self._runtime_start_lock
        if lock is None:
            lock = asyncio.Lock()
            self._runtime_start_lock = lock
        async with lock:
            return await self._start_runtime_components_locked(
                preserve_print_state=preserve_print_state
            )

    async def _start_runtime_components_locked(
        self, *, preserve_print_state: bool = False
    ) -> bool:
        self._ensure_printer_backend()
        if self._printer_backend is None or self._mqtt_client is None:
            return False

        telemetry_ready = False
        moonraker_ready = False
        self._telemetry_ready = False
        self._commands_ready = False

        try:
            await self._printer_backend.fetch_state({})
        except Exception as exc:  # pragma: no cover - defensive logging
            LOGGER.warning("Printer backend readiness check failed: %s", exc)
            await self._health.update("moonraker", False, str(exc))
        else:
            moonraker_ready = True
            await self._health.update("moonraker", True, None)

        telemetry = self._telemetry_publisher
        if telemetry is None:
            # Use backend factory if available, otherwise fallback to direct creation
            telemetry = self._printer_backend.create_telemetry_publisher(
                self._config, self._mqtt_client, job_registry=self._job_registry
            )
            self._telemetry_publisher = telemetry
            self._status_listener_registered = False
            # A degraded initial start creates the HealthPublisher with a None
            # publisher; recovery paths that land here recreate telemetry, so
            # rebind the health snapshot to the live publisher (else its queue
            # metrics report zero depth forever).
            if self._health_publisher is not None:
                self._health_publisher.set_publisher(telemetry)

        # Create Agent-Initiated TimelapseUploader (replaces task:upload-timelapse)
        # Must be set BEFORE telemetry.start() so the orchestrator callback is
        # registered before timelapse detection starts.
        if self._timelapse_uploader is None and self._device_id and self._token_manager:
            moonraker_client = self._moonraker_client
            if moonraker_client is not None:
                self._timelapse_uploader = TimelapseUploader(
                    device_id=self._device_id,
                    base_url=self._config.cloud.base_url,
                    token_provider=self._token_manager.get_token,
                    s3_client=S3UploadClient(),
                    moonraker_fetcher=moonraker_client.fetch_timelapse_file,
                    config=self._config,
                )
                telemetry.set_timelapse_uploader(self._timelapse_uploader)
                LOGGER.info("TimelapseUploader initialized (Agent-Initiated upload)")

        # Create Agent-Initiated ThumbnailUploader (replaces task:upload-thumbnail)
        # Must be set BEFORE telemetry.start() so printStarted enrichment can
        # trigger thumbnail uploads immediately.
        if self._thumbnail_uploader is None and self._device_id and self._token_manager:
            moonraker_client = self._moonraker_client
            if moonraker_client is not None:
                self._thumbnail_uploader = ThumbnailUploader(
                    device_id=self._device_id,
                    base_url=self._config.cloud.base_url,
                    token_provider=self._token_manager.get_token,
                    s3_client=S3UploadClient(),
                    moonraker_fetcher=moonraker_client.fetch_thumbnail,
                    config=self._config,
                )
                telemetry.set_thumbnail_uploader(self._thumbnail_uploader)
                LOGGER.info("ThumbnailUploader initialized (Agent-Initiated upload)")

        try:
            await telemetry.start(preserve_print_state=preserve_print_state)
        except TelemetryConfigurationError as exc:
            await self._health.update("telemetry", False, str(exc))
            LOGGER.error("Telemetry disabled: %s", exc)
            self._telemetry_publisher = None
            return False
        except Exception:
            await self._health.update("telemetry", False, "initialisation failure")
            LOGGER.exception("Failed to start telemetry publisher")
            self._telemetry_publisher = None
            raise
        else:
            telemetry_ready = True
            self._telemetry_ready = True
            LOGGER.info("Telemetry publisher started")
            await self._health.update("telemetry", True, None)
            if not self._status_listener_registered:
                try:
                    telemetry.register_status_listener(self._telemetry_status_listener)
                except (AttributeError, Exception):  # pragma: no cover - defensive guard
                    pass  # Status listener optional
                else:
                    self._status_listener_registered = True

        processor = self._command_processor
        if processor is None and self._telemetry_publisher is not None:
            # Use backend factory for command processor
            processor = await self._printer_backend.create_command_processor(
                self._config,
                self._mqtt_client,
                self._telemetry_publisher,
                job_registry=self._job_registry,
                metadata_reporter=self._metadata_reporter,
            )
            self._command_processor = processor

        if processor is not None:
            try:
                await processor.start()
            except CommandConfigurationError as exc:
                LOGGER.warning("Command processor disabled: %s", exc)
                await self._health.update(
                    "commands",
                    False,
                    self._command_health_detail(str(exc)),
                )
                self._command_processor = None
                processor = None
            except Exception as exc:
                LOGGER.exception("Failed to start command processor")
                await self._health.update(
                    "commands",
                    False,
                    self._command_health_detail(str(exc)),
                )
                self._command_processor = None
                processor = None
            else:
                self._commands_ready = True
                await self._health.update(
                    "commands",
                    True,
                    self._command_health_detail(),
                )
                # Wire up print state callback for state-based command completion
                if self._telemetry_publisher is not None:
                    self._telemetry_publisher.set_print_state_callback(
                        processor.on_print_state_changed
                    )
        else:
            await self._health.update(
                "commands",
                False,
                self._command_health_detail("telemetry unavailable"),
            )

        if telemetry_ready and moonraker_ready:
            self._moonraker_breaker_tripped = False

        return telemetry_ready and moonraker_ready

    async def _stop_health_server(self) -> None:
        if self._health_server is None:
            return
        await self._health_server.stop()
        self._health_server = None
        await self._health.update("health-endpoint", False, "shutdown")

    async def _deactivate_components(
        self,
        reason: str,
        *,
        preserve_instances: bool = True,
        keep_telemetry: bool = False,
    ) -> None:
        if self._command_processor is not None:
            # Remove print state callback before stopping
            if self._telemetry_publisher is not None:
                try:
                    self._telemetry_publisher.set_print_state_callback(None)
                except Exception:  # pragma: no cover - defensive cleanup
                    pass
            try:
                await self._command_processor.abandon_inflight(reason)
            except (AttributeError, Exception):  # pragma: no cover - defensive cleanup
                pass
            try:
                await self._command_processor.stop()
            except Exception:  # pragma: no cover - defensive cleanup
                pass
            await self._health.update(
                "commands",
                False,
                self._command_health_detail(reason),
            )
            if not preserve_instances:
                self._command_processor = None
        self._commands_ready = False

        # Stop and always discard uploaders — they are stateless fire-and-forget
        # workers with no meaningful state to preserve.  After .stop() sets
        # _stopped=True, schedule_upload() silently returns.  Nulling the
        # reference lets _start_runtime_components recreate a fresh instance.
        if self._timelapse_uploader is not None:
            try:
                await self._timelapse_uploader.stop()
            except Exception:  # pragma: no cover - defensive cleanup
                pass
            self._timelapse_uploader = None

        if self._thumbnail_uploader is not None:
            try:
                await self._thumbnail_uploader.stop()
            except Exception:  # pragma: no cover - defensive cleanup
                pass
            self._thumbnail_uploader = None

        if self._telemetry_publisher is not None:
            if keep_telemetry:
                await self._health.update("telemetry", False, reason)
            else:
                if self._status_listener_registered:
                    try:
                        self._telemetry_publisher.unregister_status_listener(
                            self._telemetry_status_listener
                        )
                    except (AttributeError, Exception):  # pragma: no cover - defensive cleanup
                        pass
                    finally:
                        self._status_listener_registered = False
                try:
                    await self._telemetry_publisher.stop()
                except Exception:  # pragma: no cover - defensive cleanup
                    pass
                await self._health.update("telemetry", False, reason)
                if not preserve_instances:
                    self._telemetry_publisher = None
                    self._status_listener_registered = False
                self._telemetry_ready = False

        await self._health.update("moonraker", False, reason)

    async def _restart_components(
        self, *, preserve_print_state: bool = False
    ) -> bool:
        return await self._start_runtime_components(
            preserve_print_state=preserve_print_state
        )

    # -------------------------------------------------------------------------
    # Connection Coordinator Callbacks
    # -------------------------------------------------------------------------

    async def _on_connection_lost(self, reason: ReconnectReason) -> None:
        """Called by ConnectionCoordinator when connection is lost.

        This callback handles state transitions and component deactivation
        before reconnection is attempted.
        """
        LOGGER.info("MQTT connection lost: %s", reason.value)

        self._connection_recovery_epoch += 1
        # Save reason for use in _on_connection_restored
        self._last_reconnect_reason = reason

        await self._transition_state(
            AgentState.RECOVERING,
            detail=f"mqtt disconnected ({reason.value})",
        )

        await self._health.update(
            "mqtt",
            False,
            f"disconnected ({reason.value})",
        )

        await self._deactivate_components("waiting for mqtt reconnect")
        self._mqtt_ready = False

    def _clear_connection_restore_task(self, completed: asyncio.Task[Any]) -> None:
        if self._connection_restore_task is completed:
            self._connection_restore_task = None

    def _is_connection_restore_stale(self, recovery_epoch: int) -> bool:
        return (
            self._stopping
            or recovery_epoch != self._connection_recovery_epoch
            or not self._mqtt_ready
        )

    async def _drain_connection_restored(self) -> None:
        lock = self._component_restart_lock
        if lock is None:
            lock = asyncio.Lock()
            self._component_restart_lock = lock

        while not self._stopping:
            recovery_epoch = self._connection_restore_requested_epoch
            if recovery_epoch <= self._connection_restore_completed_epoch:
                return

            async with lock:
                recovery_epoch = self._connection_restore_requested_epoch
                if recovery_epoch <= self._connection_restore_completed_epoch:
                    continue

                restore_reason = self._connection_restore_reason
                try:
                    try:
                        await self._do_connection_restored(
                            recovery_epoch,
                            restore_reason,
                        )
                    except Exception:
                        LOGGER.exception(
                            "Connection restore failed for epoch %s",
                            recovery_epoch,
                        )
                finally:
                    self._connection_restore_completed_epoch = max(
                        self._connection_restore_completed_epoch,
                        recovery_epoch,
                    )

    async def _on_connection_restored(self) -> None:
        """Called by ConnectionCoordinator when connection is restored.

        This callback handles component reactivation and state transitions
        after successful reconnection.
        """
        if self._stopping:
            return

        recovery_epoch = self._connection_recovery_epoch
        if recovery_epoch > self._connection_restore_requested_epoch:
            self._connection_restore_requested_epoch = recovery_epoch
        self._connection_restore_reason = self._last_reconnect_reason

        task = self._connection_restore_task
        if task is not None and not task.done():
            return

        task = self._spawn_background(
            self._drain_connection_restored(),
            name="connection-restored",
        )
        self._connection_restore_task = task
        task.add_done_callback(self._clear_connection_restore_task)

    async def _do_connection_restored(
        self,
        recovery_epoch: int,
        reason: Optional[ReconnectReason],
    ) -> None:
        """Internal implementation of connection restored handling."""
        if self._stopping or recovery_epoch != self._connection_recovery_epoch:
            LOGGER.info(
                "Skipping stale connection restore (epoch=%s, current=%s)",
                recovery_epoch,
                self._connection_recovery_epoch,
            )
            return

        LOGGER.info("Connection restored, restarting components")

        self._mqtt_ready = True
        await self._health.update("mqtt", True, None)

        # Re-subscribe to config notifications (subscriptions lost on reconnect)
        self._subscribe_config_notifications()

        # Re-fetch cloud config after reconnection
        if self._cloud_config_manager is not None:
            await self._cloud_config_manager.fetch(force=True)

        if self._is_connection_restore_stale(recovery_epoch):
            LOGGER.info(
                "Abandoning stale connection restore after config refresh (epoch=%s, current=%s)",
                recovery_epoch,
                self._connection_recovery_epoch,
            )
            return

        # Determine if we should preserve print state based on reconnect reason
        # Token renewal is a planned reconnection - preserve state to avoid
        # spurious print:started events while a print is still in progress
        preserve_print_state = reason == ReconnectReason.TOKEN_RENEWED
        if preserve_print_state:
            LOGGER.debug(
                "Preserving print state across reconnection (reason=%s)",
                reason.value if reason else "unknown",
            )

        try:
            runtime_ready = await self._restart_components(
                preserve_print_state=preserve_print_state
            )
        except Exception as exc:
            if self._is_connection_restore_stale(recovery_epoch):
                LOGGER.info(
                    "Ignoring restart failure for stale connection restore (epoch=%s, current=%s)",
                    recovery_epoch,
                    self._connection_recovery_epoch,
                )
                return
            LOGGER.exception("Failed to restart components after reconnect: %s", exc)
            await self._transition_state(
                AgentState.DEGRADED,
                detail="runtime restart failed",
            )
            return

        if self._is_connection_restore_stale(recovery_epoch):
            LOGGER.info(
                "Discarding stale runtime restore result (epoch=%s, current=%s)",
                recovery_epoch,
                self._connection_recovery_epoch,
            )
            return

        if runtime_ready:
            await self._transition_state(
                AgentState.ACTIVE,
                detail="runtime recovered",
            )
            # Re-report metadata after MQTT reconnection.
            if self._metadata_reporter is not None:
                LOGGER.info("Triggering metadata report (connection recovered)")
                self._metadata_reporter.force_report_now()
        else:
            await self._transition_state(
                AgentState.DEGRADED,
                detail="runtime restart incomplete",
            )

    # -------------------------------------------------------------------------
    # MQTT Client Callbacks (from paho-mqtt thread)
    # -------------------------------------------------------------------------

    def _build_offline_status_envelope(self, device_id, reason: str) -> dict:
        """Build a retained ``telemetry.status`` envelope announcing the agent is Offline.

        Shared by the LWT (broker-delivered on an *unexpected* drop) and the graceful-shutdown
        path (an explicit clean stop). The only thing that differs between the two is ``reason``;
        ``$ts``/``lastUpdated`` are stamped at build time.
        """
        from .identifiers import uuid7
        from .version import __version__

        now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
        return {
            "$v": 1,
            "$type": "telemetry.status",
            "$id": str(uuid7()),
            "$ts": now,
            "$origin": f"moonraker-owl@{__version__}",
            "$seq": 0,
            "kind": "full",
            "sessionId": None,
            "deviceId": str(device_id),
            "payload": {
                "lifecycle": {
                    "phase": "Offline",
                    "isHeating": False,
                    "hasActiveJob": False,
                    "isShutdown": False,
                    "reason": reason,
                },
                "cadence": {
                    "heartbeatSeconds": self._config.telemetry_cadence.status_heartbeat_seconds,
                    "watchWindowActive": False,
                },
                "lastUpdated": now,
            },
        }

    def _publish_graceful_offline(self) -> None:
        """Publish a retained graceful-offline status before disconnecting.

        Overrides the broker-delivered Last Will (which signals an *unexpected*
        drop) with an explicit clean-shutdown status so consumers can tell a
        planned stop apart from a crash. Best-effort: any failure is swallowed
        because shutdown must continue regardless.
        """
        mqtt_client = self._mqtt_client
        device_id = self._device_id
        if mqtt_client is None or device_id is None:
            return
        try:
            payload = self._build_offline_status_envelope(device_id, "Graceful shutdown")
            status_topic = constants.MQTTTopics.for_device(str(device_id)).status
            mqtt_client.publish(
                status_topic,
                json.dumps(payload).encode("utf-8"),
                qos=1,
                retain=True,
            )
            LOGGER.info("Published graceful-offline status to %s", status_topic)
        except Exception as exc:  # pragma: no cover - best-effort shutdown path
            LOGGER.debug("Failed to publish graceful-offline status: %s", exc)

    def _on_mqtt_disconnect(self, rc: int) -> None:
        """Handle MQTT disconnect event from paho-mqtt.

        This is called from the paho-mqtt thread when connection is lost.
        It schedules a reconnection request via the ConnectionCoordinator.
        """
        self._last_disconnect_rc = rc
        self._mqtt_ready = False

        if self._stopping:
            self._schedule_health_update("mqtt", False, f"disconnected (rc={rc})")
            return

        self._schedule_health_update("mqtt", False, f"disconnected (rc={rc})")

        # Request reconnection via coordinator
        if self._connection_coordinator is not None:
            # Determine reconnect reason based on disconnect code
            # MQTT v3.1.1: rc=5 = Not authorized
            # MQTT v5: rc=134 = Bad user name or password, rc=135 = Not authorized
            if rc in (5, 134, 135):
                reason = ReconnectReason.AUTH_FAILURE
            elif rc == 142:
                # Session taken over: another client connected with the same
                # client_id (a second agent instance for this device).
                # Reconnecting immediately makes the two instances kick each
                # other in a permanent ping-pong — back off hard instead.
                self._handle_session_takeover()
                return
            else:
                reason = ReconnectReason.CONNECTION_LOST

            self._connection_coordinator.request_reconnect(reason)

    def _handle_session_takeover(self) -> None:
        """Hard back-off + alerting for rc=142 (duplicate client_id) disconnects."""
        now = time.monotonic()
        times = self._session_takeover_times
        times.append(now)
        while times and now - times[0] > 600:
            times.popleft()

        count = len(times)
        delay = min(300.0, 10.0 * (2 ** (count - 1)))
        if count >= 3:
            LOGGER.critical(
                "MQTT session taken over %d times within 10 minutes — another "
                "agent instance is using this device's client_id. Reconnecting "
                "in %.0fs; stop the duplicate instance to end the ping-pong.",
                count,
                delay,
            )
        else:
            LOGGER.warning(
                "MQTT session taken over by another client with the same "
                "client_id; reconnecting in %.0fs",
                delay,
            )

        loop = self._loop
        coordinator = self._connection_coordinator
        if loop is None or coordinator is None:
            return

        def _request() -> None:
            if self._stopping or self._connection_coordinator is not coordinator:
                return
            coordinator.request_reconnect(ReconnectReason.CONNECTION_LOST)

        loop.call_later(delay, _request)

    def _on_mqtt_connect(self, rc: int) -> None:
        if self._stopping:
            return
        self._mqtt_ready = True
        # A stable connection ends the session-takeover ping-pong window.
        self._session_takeover_times.clear()
        self._schedule_health_update("mqtt", True, None)

    async def _on_credentials_revoked(self) -> None:
        """Called by TokenManager when the cloud permanently rejects credentials."""
        await self._health.update(
            "mqtt",
            False,
            "device credentials revoked — re-link required (moonraker-owl link)",
        )
        await self._transition_state(
            AgentState.DEGRADED,
            detail="credentials revoked; re-link required",
        )

    def _on_unrecoverable_connection_supervisor_failure(
        self, restart_attempts: int
    ) -> None:
        """Request full agent restart after reconnect control becomes unrecoverable."""
        if self._fatal_exit_code is not None:
            return

        reason = (
            "connection supervisor exhausted restart attempts "
            f"({restart_attempts} rapid failures)"
        )
        LOGGER.critical("Requesting full agent restart because %s", reason)
        self._fatal_exit_code = 1
        self._stopping = True
        self._schedule_state_transition(AgentState.STOPPING, detail=reason)
        if self._shutdown_event is None:
            self._shutdown_event = asyncio.Event()
        self._shutdown_event.set()

    async def _on_token_renewed(self) -> None:
        """Callback invoked when TokenManager renews JWT token.

        Requests reconnection via ConnectionCoordinator with new credentials.
        This should always trigger a reconnect attempt, even if MQTT is not ready,
        because a fresh token might allow us to reconnect after the cloud service
        comes back online.
        """
        if self._connection_coordinator is not None:
            LOGGER.debug("Requesting MQTT reconnect after token renewal")
            self._connection_coordinator.request_reconnect(
                ReconnectReason.TOKEN_RENEWED
            )

        # TTL-aware cloud config refresh (skips if within 30 min of last fetch).
        # This is useful but not part of credential rotation, so it must never
        # delay the MQTT reconnect that applies the renewed JWT.
        if self._cloud_config_manager is not None:
            self._spawn_background(
                self._cloud_config_manager.fetch(),
                name="cloud-config-fetch:token-renewed",
            )

    # ------------------------------------------------------------------
    # Cloud Config MQTT notifications (ADR-0040)
    # ------------------------------------------------------------------

    def _subscribe_config_notifications(self) -> None:
        """Subscribe to cloud config notification MQTT topics."""
        mqtt = self._mqtt_client
        if mqtt is None or self._base_topic is None:
            return

        broadcast_topic = constants.MQTTTopics.BROADCAST_CONFIG_UPDATE
        device_topic = constants.MQTTTopics.for_device(
            str(self._device_id)
        ).config_notify

        try:
            mqtt.subscribe_with_handler(
                broadcast_topic, self._on_config_notification, qos=1
            )
            mqtt.subscribe_with_handler(
                device_topic, self._on_config_notification, qos=1
            )
            LOGGER.info(
                "Subscribed to config notifications: %s, %s",
                broadcast_topic,
                device_topic,
            )
        except Exception as exc:
            LOGGER.warning("Failed to subscribe to config notifications: %s", exc)

    async def _on_config_notification(self, topic: str, payload: bytes) -> None:
        """Handle an MQTT config notification.

        Parses optional ``jitterWindowSeconds`` and schedules a deferred fetch.
        Device-specific notifications use 0 jitter for immediate updates.
        """
        ccm = self._cloud_config_manager
        if ccm is None:
            return

        # Device-specific topic → immediate (0 jitter)
        is_device_specific = self._base_topic is not None and topic.startswith(
            self._base_topic
        )

        jitter = 0.0
        if not is_device_specific:
            try:
                data = json.loads(payload) if payload else {}
                jitter = float(data.get("jitterWindowSeconds", 0))
            except (json.JSONDecodeError, TypeError, ValueError):
                pass

        ccm.schedule_fetch(jitter_seconds=jitter)

    async def _on_cloud_config_changed(self, config: OwlConfig) -> None:
        """Callback fired when cloud config was updated.

        Propagates new Tier C values to live runtime components.
        """
        publisher = self._telemetry_publisher
        if publisher is not None:
            publisher.refresh_base_config()
        LOGGER.info("Cloud config hot-reload applied")

    async def _stop_services(self) -> None:
        await self._transition_state(AgentState.STOPPING, detail="shutdown requested")
        self._stopping = True

        # Cancel startup retry loop if still running
        if self._startup_retry_task is not None and not self._startup_retry_task.done():
            self._startup_retry_task.cancel()
            try:
                await self._startup_retry_task
            except asyncio.CancelledError:
                pass
            self._startup_retry_task = None

        # Cancel any tracked fire-and-forget background tasks
        if self._background_tasks:
            pending = list(self._background_tasks)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            self._background_tasks.clear()

        # Stop connection coordinator first
        try:
            if self._connection_coordinator is not None:
                await self._connection_coordinator.stop_supervisor()
        except Exception as exc:
            LOGGER.warning("Error stopping connection coordinator: %s", exc)

        try:
            await self._stop_moonraker_monitor()
        except Exception as exc:
            LOGGER.warning("Error stopping moonraker monitor: %s", exc)

        try:
            await self._deactivate_components("shutdown", preserve_instances=False)
        except Exception as exc:
            LOGGER.warning("Error deactivating components: %s", exc)

        try:
            await self._stop_health_server()
        except Exception as exc:
            LOGGER.warning("Error stopping health server: %s", exc)

        try:
            await self._stop_metadata_reporter()
        except Exception as exc:
            LOGGER.warning("Error stopping metadata reporter: %s", exc)

        try:
            await self._stop_health_publisher()
        except Exception as exc:
            LOGGER.warning("Error stopping health publisher: %s", exc)

        try:
            if self._cloud_config_manager is not None:
                await self._cloud_config_manager.stop()
                self._cloud_config_manager = None
        except Exception as exc:
            LOGGER.warning("Error stopping cloud config manager: %s", exc)

        try:
            if self._printer_backend is not None:
                await self._printer_backend.stop()
                self._printer_backend = None
        except Exception as exc:
            LOGGER.warning("Error stopping printer backend: %s", exc)

        try:
            if self._mqtt_client is not None:
                self._publish_graceful_offline()
                await self._mqtt_client.disconnect()
                self._mqtt_client = None
                await self._health.update("mqtt", False, "shutdown")
        except Exception as exc:
            LOGGER.warning("Error disconnecting MQTT client: %s", exc)

        try:
            if self._token_manager is not None:
                LOGGER.info("Stopping TokenManager")
                await self._token_manager.stop()
                self._token_manager = None
        except Exception as exc:
            LOGGER.warning("Error stopping token manager: %s", exc)

        if self._shutdown_event is not None:
            self._shutdown_event.set()


def _resolve_device_id(config: OwlConfig) -> Optional[str]:
    device_id = config.cloud.device_id or ""
    if device_id:
        return device_id

    username = config.cloud.username
    if username and ":" in username:
        return username.split(":", 1)[1]

    return None


def _build_client_id(device_id: Optional[str]) -> str:
    suffix = device_id or str(os.getpid())
    return f"{constants.APP_NAME}-{suffix}"
