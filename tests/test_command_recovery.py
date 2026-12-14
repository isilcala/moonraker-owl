"""Command ordering, retries and runtime readiness."""

import asyncio
import json
from unittest.mock import AsyncMock, Mock

import pytest

from helpers import build_config
from test_app_resilience import _RuntimeBackendStub, _RuntimeTelemetryStub
from test_commands import FakeMoonraker, FakeMQTT
from moonraker_owl.app import AgentState, MoonrakerOwlApp
from moonraker_owl.commands import CommandProcessor
from moonraker_owl.connection import ReconnectReason
from moonraker_owl.telemetry import TelemetryOrchestrator


def outcomes(mqtt):
    return [json.loads(message[1])["payload"] for message in mqtt.published]


async def dispatch(mqtt, name):
    await mqtt.emit(f"owl/printers/device-123/commands/{name}", {
        "$id": "attempt-1", "payload": {"command": name},
    })


@pytest.mark.asyncio
@pytest.mark.parametrize("fail", [False, True])
async def test_early_confirmation_waits_for_action_result(fail):
    client, mqtt = FakeMoonraker(), FakeMQTT()
    processor = CommandProcessor(build_config(), client, mqtt)

    async def pause(action):
        processor.on_print_state_changed("paused")
        await asyncio.sleep(0)
        assert len(mqtt.published) == 1
        if fail:
            raise OSError("request failed")

    client.execute_print_action = pause
    await processor.start()
    try:
        await dispatch(mqtt, "print:pause")
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert [p["status"] for p in outcomes(mqtt)] == [
            "accepted", "failed" if fail else "completed",
        ]
        assert processor.pending_count == processor.pending_state_count == 0
    finally:
        await processor.stop()


@pytest.mark.asyncio
async def test_history_completion_confirms_pending_cancel_once():
    mqtt = FakeMQTT()
    processor = CommandProcessor(build_config(), FakeMoonraker(), mqtt)
    orchestrator = TelemetryOrchestrator()
    orchestrator.set_print_state_callback(processor.on_print_state_changed)
    orchestrator.ingest({"result": {"status": {"print_stats": {"state": "printing"}}}})
    await processor.start()
    try:
        await dispatch(mqtt, "print:cancel")
        orchestrator.ingest({
            "method": "notify_history_changed",
            "params": [{"action": "finished", "job": {"status": "cancelled"}}],
            "result": {"status": {"print_stats": {"state": "cancelled"}}},
        })
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        await processor.abandon_inflight("stop")
        assert [p["status"] for p in outcomes(mqtt)] == ["accepted", "completed"]
    finally:
        await processor.stop()


@pytest.mark.asyncio
async def test_shutdown_only_abandons_pending_action_once():
    mqtt = FakeMQTT()
    processor = CommandProcessor(build_config(), FakeMoonraker(), mqtt)
    await processor.start()
    await dispatch(mqtt, "print:pause")
    await processor.abandon_inflight("shutdown")
    await processor.stop()
    assert [p["status"] for p in outcomes(mqtt)] == ["accepted", "failed"]


@pytest.mark.asyncio
@pytest.mark.parametrize("command, result", [
    ("task:download-gcode", {"success": True, "transferId": "T", "localPath": "a.gcode", "autoStart": True}),
    ("task:capture-image", {"success": False, "frameId": "F", "errorCode": "capture_busy"}),
    ("query:file-list", {"items": [{"path": "a.gcode"}], "totalCount": 1}),
])
async def test_result_replay_after_restart_keeps_original_expiry(command, result):
    handler = AsyncMock(return_value=result)
    mqtt = FakeMQTT()
    for _ in range(2):
        processor = CommandProcessor(build_config(), FakeMoonraker(), mqtt)
        processor.register_command(command, handler, override=True)
        await processor.start()
        try:
            await dispatch(mqtt, command)
            if len(mqtt.published) == 2:
                original = processor._idempotency.get_cached_result("attempt-1")
                await dispatch(mqtt, command)
            assert processor._idempotency.get_cached_result("attempt-1").processed_at == original.processed_at
        finally:
            await processor.stop()
    first, retry, restart = outcomes(mqtt)[1:]
    assert first["result"] == result
    assert retry == restart == dict(first, skipped=True)
    handler.assert_awaited_once()


@pytest.mark.asyncio
async def test_failed_subscription_keeps_runtime_degraded_until_retry():
    cfg, mqtt = build_config(), FakeMQTT()
    mqtt.subscribe = Mock(side_effect=[OSError("subscribe failed"), None])
    telemetry = _RuntimeTelemetryStub()
    processor = CommandProcessor(cfg, FakeMoonraker(), mqtt)
    backend = _RuntimeBackendStub(telemetry, processor)
    app = MoonrakerOwlApp(cfg, printer_backend=backend)
    app._state = AgentState.DEGRADED
    app._mqtt_client = mqtt
    app._mqtt_ready = True
    try:
        assert not await app._retry_runtime_components()
        assert app._telemetry_ready and not app._commands_ready
        assert mqtt.handler is None
        await app._register_moonraker_recovery()
        assert app._commands_ready and app._state == AgentState.ACTIVE
        assert mqtt.subscribe.call_count == 2
        assert telemetry.start_calls == 1
        await app._register_moonraker_recovery()
        assert mqtt.subscribe.call_count == 2
    finally:
        await processor.stop()


@pytest.mark.asyncio
async def test_unexpected_disconnect_preserves_runtime_print_state():
    app = MoonrakerOwlApp(build_config())
    app._state = AgentState.RECOVERING
    app._restart_components = AsyncMock(return_value=True)
    await app._do_connection_restored(app._connection_recovery_epoch, ReconnectReason.CONNECTION_LOST)
    app._restart_components.assert_awaited_once_with(preserve_print_state=True)


@pytest.mark.asyncio
async def test_abandoned_action_cannot_report_a_second_failure():
    mqtt = FakeMQTT()
    processor = CommandProcessor(build_config(), FakeMoonraker(), mqtt)

    async def handler(message):
        await processor.abandon_inflight("shutdown")
        raise OSError("request failed after shutdown")

    processor.register_command("print:pause", handler, override=True)
    await processor.start()
    try:
        await dispatch(mqtt, "print:pause")
        assert [p["status"] for p in outcomes(mqtt)] == ["accepted", "failed"]
        assert outcomes(mqtt)[-1]["reason"]["code"] == "agent_restart"
    finally:
        await processor.stop()


@pytest.mark.asyncio
async def test_runtime_retry_preserves_previous_publishers_unsent_events():
    cfg, mqtt = build_config(), FakeMQTT()
    telemetry = _RuntimeTelemetryStub()
    telemetry.start = AsyncMock(side_effect=[OSError("Moonraker not ready"), None])
    processor = CommandProcessor(cfg, FakeMoonraker(), mqtt)
    app = MoonrakerOwlApp(cfg, printer_backend=_RuntimeBackendStub(telemetry, processor))
    app._telemetry_publisher = telemetry
    app._mqtt_client = mqtt
    app._mqtt_ready = True
    app._state = AgentState.DEGRADED
    try:
        assert not await app._retry_runtime_components()
        assert await app._retry_runtime_components()
        assert all(call.kwargs["preserve_print_state"] for call in telemetry.start.await_args_list)
    finally:
        await processor.stop()
