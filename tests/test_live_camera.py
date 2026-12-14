"""Cloud updates must commit together with the resources used by captures."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from helpers import build_config
from test_cloud_config import FakeResponse, FakeSession
from test_commands import FakeMQTT
from test_telemetry import FakeMoonrakerClient
from moonraker_owl.app import MoonrakerOwlApp
from moonraker_owl.backends import MoonrakerBackend
from moonraker_owl.cloud_config import CloudConfigManager


@pytest.mark.asyncio
async def test_camera_reload_waits_for_capture_and_failure_keeps_previous_config(tmp_path):
    config = build_config()
    config.camera.snapshot_url = "http://camera-a/snapshot"
    source = FakeMoonrakerClient({})
    backend = MoonrakerBackend(config.moonraker, client=source)
    app = MoonrakerOwlApp(config, printer_backend=backend)
    mqtt = FakeMQTT()
    processor = await backend.create_command_processor(config, mqtt, None)
    app._command_processor = processor
    old = processor._camera
    old.close = AsyncMock()
    session = FakeSession()
    path = tmp_path / "lkg.json"
    manager = CloudConfigManager(
        config=config, device_id="device-123", base_url="https://cloud.example",
        token_provider=lambda: "test", http_session=session, lkg_path=path,
        prepare_update=app._prepare_config_update,
    )
    manager.register_callback(app._on_cloud_config_changed)
    update = {
        "camera": {"snapshotUrl": "auto", "cameraName": "side", "preprocessTargetWidth": 640,
                   "preprocessJpegQuality": 67, "maxRetries": 4, "captureTimeoutSeconds": 8},
        "commands": {"ackTimeoutSeconds": 74},
    }
    for _ in range(2):
        session.add_response(FakeResponse(200, update, {"ETag": "new"}))
    backend._resolve_snapshot_url = AsyncMock(return_value=None)
    assert not await manager.fetch()
    assert config.camera.snapshot_url == old.snapshot_url
    assert not path.exists()
    old.close.assert_not_awaited()
    prepared = asyncio.Event()

    async def resolve(candidate):
        assert candidate.camera.camera_name == "side"
        prepared.set()
        return "http://camera-b/snapshot"

    backend._resolve_snapshot_url = resolve
    async with processor._capture_semaphore:
        reload_task = asyncio.create_task(manager.fetch())
        await asyncio.wait_for(prepared.wait(), 1)
        assert not reload_task.done()
        old.close.assert_not_awaited()
        assert processor._camera is old
    assert await reload_task
    assert path.exists()
    old.close.assert_awaited_once()
    assert "If-None-Match" not in session.requests[-1][1]["headers"]
    assert processor._camera.snapshot_url == "http://camera-b/snapshot"
    assert processor._camera._timeout == 8
    assert processor._camera._max_retries == 4
    assert processor._image_preprocessor.target_width == 640
    assert processor._image_preprocessor.jpeg_quality == 67
    assert processor._command_timeout_seconds == 74
    await processor.stop()
    await manager.stop()
