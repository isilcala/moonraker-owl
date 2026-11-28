"""Tests for the Moonraker adapter."""

import asyncio
from typing import Any

import pytest
import pytest_asyncio
from aiohttp import web

from moonraker_owl.adapters import MoonrakerClient
from moonraker_owl.config import MoonrakerConfig


@pytest_asyncio.fixture
async def moonraker_server(unused_tcp_port_factory):
    async def websocket_handler(request: web.Request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.send_json(
            {"method": "notify_status_update", "params": [{"state": "ready"}]}
        )
        await asyncio.sleep(0)
        await ws.close()
        return ws

    async def query_handler(request: web.Request):
        body = await request.json()
        return web.json_response({"result": body})

    app = web.Application()
    app.router.add_get("/websocket", websocket_handler)
    app.router.add_post("/printer/objects/query", query_handler)

    runner = web.AppRunner(app)
    await runner.setup()

    port = unused_tcp_port_factory()
    site = web.TCPSite(runner, "127.0.0.1", port)
    await site.start()

    class _Server:
        def __init__(self, server_port: int):
            self._port = server_port

        def make_url(self, path: str = "/") -> str:
            if not path.startswith("/"):
                path = "/" + path
            return f"http://127.0.0.1:{self._port}{path}"

    try:
        yield _Server(port)
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_moonraker_client_receives_websocket_messages(moonraker_server):
    base_url = str(moonraker_server.make_url("/"))
    config = MoonrakerConfig(url=base_url, api_key="")
    client = MoonrakerClient(config)

    received: list[dict[str, Any]] = []
    event = asyncio.Event()

    async def on_message(payload: dict[str, Any]) -> None:
        received.append(payload)
        event.set()

    await client.start(on_message)
    await asyncio.wait_for(event.wait(), timeout=1.0)
    await client.stop()

    assert received
    assert received[0]["method"] == "notify_status_update"


@pytest.mark.asyncio
async def test_fetch_printer_state_round_trips_payload(moonraker_server):
    base_url = str(moonraker_server.make_url("/"))
    config = MoonrakerConfig(url=base_url, api_key="token")
    client = MoonrakerClient(config)

    payload = {"status": ["state"]}
    result = await client.fetch_printer_state(payload)

    await client.aclose()

    assert result["result"] == {"objects": payload}


@pytest_asyncio.fixture
async def moonraker_gcode_server(unused_tcp_port_factory):
    """Server fixture that handles GCode script execution."""
    executed_scripts: list[str] = []
    fail_next: list[bool] = [False]

    async def gcode_handler(request: web.Request):
        body = await request.json()
        script = body.get("script", "")
        if fail_next[0]:
            fail_next[0] = False
            return web.Response(status=500, text="Klipper error: Unknown command")
        executed_scripts.append(script)
        return web.json_response({"result": "ok"})

    app = web.Application()
    app.router.add_post("/printer/gcode/script", gcode_handler)

    runner = web.AppRunner(app)
    await runner.setup()

    port = unused_tcp_port_factory()
    site = web.TCPSite(runner, "127.0.0.1", port)
    await site.start()

    class _Server:
        def __init__(self, server_port: int):
            self._port = server_port

        def make_url(self, path: str = "/") -> str:
            if not path.startswith("/"):
                path = "/" + path
            return f"http://127.0.0.1:{self._port}{path}"

        @property
        def executed_scripts(self) -> list[str]:
            return executed_scripts

        def set_fail_next(self) -> None:
            fail_next[0] = True

    try:
        yield _Server(port)
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_execute_gcode_sends_script(moonraker_gcode_server):
    """Test that execute_gcode sends the script to Moonraker."""
    base_url = str(moonraker_gcode_server.make_url("/"))
    config = MoonrakerConfig(url=base_url, api_key="")
    client = MoonrakerClient(config)

    await client.execute_gcode("M104 S200")
    await client.aclose()

    assert moonraker_gcode_server.executed_scripts == ["M104 S200"]


@pytest.mark.asyncio
async def test_execute_gcode_handles_multi_line_script(moonraker_gcode_server):
    """Test that multi-line GCode scripts are sent correctly."""
    base_url = str(moonraker_gcode_server.make_url("/"))
    config = MoonrakerConfig(url=base_url, api_key="")
    client = MoonrakerClient(config)

    script = "M104 S200\nM140 S60\nM106 S127"
    await client.execute_gcode(script)
    await client.aclose()

    assert moonraker_gcode_server.executed_scripts == [script]


@pytest.mark.asyncio
async def test_execute_gcode_raises_on_failure(moonraker_gcode_server):
    """Test that execute_gcode raises RuntimeError on server error."""
    base_url = str(moonraker_gcode_server.make_url("/"))
    config = MoonrakerConfig(url=base_url, api_key="")
    client = MoonrakerClient(config)

    moonraker_gcode_server.set_fail_next()

    with pytest.raises(RuntimeError, match="GCode execution failed"):
        await client.execute_gcode("INVALID_COMMAND")

    await client.aclose()


# --- Thumbnail path construction tests ---


@pytest_asyncio.fixture
async def moonraker_thumbnail_server(unused_tcp_port_factory):
    """Server fixture that handles thumbnail file requests."""
    requested_paths: list[str] = []

    async def files_handler(request: web.Request):
        # Extract the path after /server/files/gcodes/
        full_path = request.path
        requested_paths.append(full_path)
        # Return dummy image data
        return web.Response(body=b"FAKE_IMAGE_DATA", content_type="image/png")

    app = web.Application()
    # Match any path under /server/files/gcodes/
    app.router.add_get("/server/files/gcodes/{path:.*}", files_handler)

    runner = web.AppRunner(app)
    await runner.setup()

    port = unused_tcp_port_factory()
    site = web.TCPSite(runner, "127.0.0.1", port)
    await site.start()

    class _Server:
        def __init__(self, server_port: int):
            self._port = server_port

        def make_url(self, path: str = "/") -> str:
            if not path.startswith("/"):
                path = "/" + path
            return f"http://127.0.0.1:{self._port}{path}"

        @property
        def paths(self) -> list[str]:
            return requested_paths

        def clear(self) -> None:
            requested_paths.clear()

    try:
        yield _Server(port)
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_fetch_thumbnail_root_file_uses_relative_path(moonraker_thumbnail_server):
    """Test that thumbnails for root-level gcode files use only the relative path."""
    base_url = str(moonraker_thumbnail_server.make_url("/"))
    config = MoonrakerConfig(url=base_url, api_key="")
    client = MoonrakerClient(config)

    # For root-level file "model.gcode", thumbnail should be at ".thumbs/model-300x300.png"
    result = await client.fetch_thumbnail(
        relative_path=".thumbs/model-300x300.png",
        gcode_filename="model.gcode",
    )
    await client.aclose()

    assert result == b"FAKE_IMAGE_DATA"
    assert len(moonraker_thumbnail_server.paths) == 1
    assert moonraker_thumbnail_server.paths[0] == "/server/files/gcodes/.thumbs/model-300x300.png"


@pytest.mark.asyncio
async def test_fetch_thumbnail_subdirectory_prepends_path(moonraker_thumbnail_server):
    """Test that thumbnails for subdirectory gcode files include the subdirectory prefix.
    
    This follows Mainsail's pattern: for "4N/model.gcode", thumbnail 
    ".thumbs/model-300x300.png" is at "4N/.thumbs/model-300x300.png".
    """
    base_url = str(moonraker_thumbnail_server.make_url("/"))
    config = MoonrakerConfig(url=base_url, api_key="")
    client = MoonrakerClient(config)

    # For "4N/model.gcode", thumbnail should be at "4N/.thumbs/model-300x300.png"
    result = await client.fetch_thumbnail(
        relative_path=".thumbs/model-300x300.png",
        gcode_filename="4N/model.gcode",
    )
    await client.aclose()

    assert result == b"FAKE_IMAGE_DATA"
    assert len(moonraker_thumbnail_server.paths) == 1
    assert moonraker_thumbnail_server.paths[0] == "/server/files/gcodes/4N/.thumbs/model-300x300.png"


@pytest.mark.asyncio
async def test_fetch_thumbnail_nested_subdirectory(moonraker_thumbnail_server):
    """Test thumbnail path for deeply nested subdirectories."""
    base_url = str(moonraker_thumbnail_server.make_url("/"))
    config = MoonrakerConfig(url=base_url, api_key="")
    client = MoonrakerClient(config)

    # For "folder/subfolder/model.gcode", thumbnail should be at 
    # "folder/subfolder/.thumbs/model-300x300.png"
    result = await client.fetch_thumbnail(
        relative_path=".thumbs/model-300x300.png",
        gcode_filename="folder/subfolder/model.gcode",
    )
    await client.aclose()

    assert result == b"FAKE_IMAGE_DATA"
    assert len(moonraker_thumbnail_server.paths) == 1
    assert moonraker_thumbnail_server.paths[0] == "/server/files/gcodes/folder/subfolder/.thumbs/model-300x300.png"


@pytest.mark.asyncio
async def test_fetch_thumbnail_without_filename_uses_relative_path_only(moonraker_thumbnail_server):
    """Test backward compatibility: when no gcode_filename is provided, use relative_path as-is."""
    base_url = str(moonraker_thumbnail_server.make_url("/"))
    config = MoonrakerConfig(url=base_url, api_key="")
    client = MoonrakerClient(config)

    result = await client.fetch_thumbnail(
        relative_path=".thumbs/model-300x300.png",
        # No gcode_filename provided
    )
    await client.aclose()

    assert result == b"FAKE_IMAGE_DATA"
    assert len(moonraker_thumbnail_server.paths) == 1
    assert moonraker_thumbnail_server.paths[0] == "/server/files/gcodes/.thumbs/model-300x300.png"


class _FakeWS:
    """Minimal fake aiohttp websocket for subscription unit tests."""

    def __init__(self, *, fail: bool = False) -> None:
        self.sent: list[dict] = []
        self.closed = False
        self._fail = fail

    async def send_json(self, payload: dict) -> None:
        if self._fail:
            raise ConnectionResetError("socket closed")
        self.sent.append(payload)


@pytest.mark.asyncio
async def test_send_subscription_warns_when_no_objects(caplog):
    config = MoonrakerConfig(url="http://127.0.0.1:7125", api_key="")
    client = MoonrakerClient(config)
    ws = _FakeWS()

    with caplog.at_level("WARNING", logger="moonraker_owl.adapters.moonraker"):
        await client._send_subscription(ws)  # type: ignore[arg-type]

    assert ws.sent == []
    assert any("No Moonraker subscription objects" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_send_subscription_replays_last_known_objects():
    config = MoonrakerConfig(url="http://127.0.0.1:7125", api_key="")
    client = MoonrakerClient(config)
    client.set_subscription_objects({"toolhead": None, "extruder": ["temperature"]})
    ws = _FakeWS()

    await client._send_subscription(ws)  # type: ignore[arg-type]

    assert len(ws.sent) == 1
    params = ws.sent[0]["params"]["objects"]
    assert params["toolhead"] is None
    assert params["extruder"] == ["temperature"]


@pytest.mark.asyncio
async def test_send_subscription_reraises_on_send_failure():
    config = MoonrakerConfig(url="http://127.0.0.1:7125", api_key="")
    client = MoonrakerClient(config)
    client.set_subscription_objects({"toolhead": None})
    ws = _FakeWS(fail=True)

    with pytest.raises(ConnectionResetError):
        await client._send_subscription(ws)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_ws_failure_counter_escalates_to_critical(caplog):
    config = MoonrakerConfig(url="http://127.0.0.1:7125", api_key="")
    client = MoonrakerClient(config, outage_alert_after=3)

    with caplog.at_level("WARNING", logger="moonraker_owl.adapters.moonraker"):
        client._note_ws_failure(RuntimeError("boom"))
        client._note_ws_failure(RuntimeError("boom"))
        assert client.consecutive_failures == 2
        assert client.is_connected is False
        # Third failure crosses the threshold and escalates once.
        client._note_ws_failure(RuntimeError("boom"))

    assert client.consecutive_failures == 3
    critical = [r for r in caplog.records if r.levelname == "CRITICAL"]
    assert len(critical) == 1
    assert "unreachable" in critical[0].getMessage()

    # Further failures do not spam additional CRITICAL alerts.
    caplog.clear()
    with caplog.at_level("WARNING", logger="moonraker_owl.adapters.moonraker"):
        client._note_ws_failure(RuntimeError("boom"))
    assert not any(r.levelname == "CRITICAL" for r in caplog.records)


@pytest.mark.asyncio
async def test_ws_recovery_resets_failure_state(caplog):
    config = MoonrakerConfig(url="http://127.0.0.1:7125", api_key="")
    client = MoonrakerClient(config, outage_alert_after=2)

    client._note_ws_failure(RuntimeError("boom"))
    client._note_ws_failure(RuntimeError("boom"))
    assert client.consecutive_failures == 2

    with caplog.at_level("INFO", logger="moonraker_owl.adapters.moonraker"):
        client._note_ws_connected()

    assert client.is_connected is True
    assert client.consecutive_failures == 0
    assert any("recovered" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_dispatch_times_out_slow_callback():
    """A slow async callback is bounded so it cannot stall the message pump."""
    config = MoonrakerConfig(url="http://localhost:7125/", api_key="")
    client = MoonrakerClient(config, dispatch_timeout=0.05)

    fast_called = {"n": 0}

    async def slow_callback(payload):
        await asyncio.sleep(5)  # would block the pump without the timeout

    async def fast_callback(payload):
        fast_called["n"] += 1

    client._callbacks.append(slow_callback)
    client._callbacks.append(fast_callback)

    import time as _time
    start = _time.monotonic()
    await client._dispatch('{"method": "notify_status_update"}')
    elapsed = _time.monotonic() - start

    # The slow callback must have been abandoned near the timeout, not 5s.
    assert elapsed < 1.0
    # Subsequent callbacks still run after the slow one times out.
    assert fast_called["n"] == 1


@pytest.mark.asyncio
async def test_execute_print_action_redacts_api_key_in_error(unused_tcp_port_factory):
    """A reflected API key in an error body must be redacted (P2 security)."""
    secret = "super-secret-key-123"

    async def handler(request: web.Request) -> web.StreamResponse:
        # Simulate Moonraker/proxy echoing the key back in an error body.
        return web.Response(status=403, text=f"forbidden: key {secret} rejected")

    app = web.Application()
    app.router.add_post("/printer/print/pause", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    port = unused_tcp_port_factory()
    site = web.TCPSite(runner, "127.0.0.1", port)
    await site.start()

    try:
        config = MoonrakerConfig(url=f"http://127.0.0.1:{port}/", api_key=secret)
        client = MoonrakerClient(config)
        try:
            with pytest.raises(RuntimeError) as exc_info:
                await client.execute_print_action("pause")
        finally:
            await client.aclose()
    finally:
        await runner.cleanup()

    message = str(exc_info.value)
    assert secret not in message
    assert "***REDACTED***" in message


def test_redact_is_noop_without_api_key():
    config = MoonrakerConfig(url="http://localhost:7125/", api_key="")
    client = MoonrakerClient(config)
    assert client._redact("nothing to hide") == "nothing to hide"


@pytest.mark.asyncio
async def test_next_rpc_id_is_monotonic_and_locked():
    """_next_rpc_id must allocate unique, monotonically increasing ids."""
    config = MoonrakerConfig(url="http://localhost:7125/", api_key="")
    client = MoonrakerClient(config)
    ids = await asyncio.gather(*[client._next_rpc_id() for _ in range(50)])
    assert ids == list(range(1, 51))
    assert len(set(ids)) == 50


@pytest.mark.asyncio
async def test_stop_resets_is_connected():
    """stop() must clear the connected flag even without a failure path."""
    config = MoonrakerConfig(url="http://127.0.0.1:7125", api_key="")
    client = MoonrakerClient(config)
    client._note_ws_connected()
    assert client.is_connected is True

    await client.stop()

    assert client.is_connected is False


@pytest.mark.asyncio
async def test_fetch_after_stop_raises_instead_of_creating_orphan_session():
    """A post-stop fetch must fail loudly, not leak an unowned aiohttp session."""
    config = MoonrakerConfig(url="http://127.0.0.1:7125", api_key="")
    client = MoonrakerClient(config)

    await client.stop()

    with pytest.raises(RuntimeError, match="stopped"):
        await client.fetch_printer_state({"webhooks": ["state"]})

    assert client._session is None


@pytest.mark.asyncio
async def test_start_after_stop_raises():
    """stop() is terminal; restarting requires a new client instance."""
    config = MoonrakerConfig(url="http://127.0.0.1:7125", api_key="")
    client = MoonrakerClient(config)

    await client.stop()

    async def on_message(payload):
        pass

    with pytest.raises(RuntimeError, match="stopped"):
        await client.start(on_message)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method_name", "args", "path"),
    [
        ("execute_print_action", ("pause",), "/printer/print/pause"),
        ("emergency_stop", (), "/printer/emergency_stop"),
        ("firmware_restart", (), "/printer/firmware_restart"),
        ("start_print", ("model.gcode",), "/printer/print/start"),
    ],
)
async def test_control_requests_have_total_timeout(
    unused_tcp_port_factory, method_name, args, path
):
    async def hanging_handler(request: web.Request) -> web.StreamResponse:
        await asyncio.sleep(0.1)
        return web.Response(status=500)

    app = web.Application()
    app.router.add_post(path, hanging_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    port = unused_tcp_port_factory()
    site = web.TCPSite(runner, "127.0.0.1", port)
    await site.start()
    client = MoonrakerClient(MoonrakerConfig(url=f"http://127.0.0.1:{port}"))
    try:
        with pytest.raises(asyncio.TimeoutError):
            await getattr(client, method_name)(*args, timeout=0.01)
    finally:
        await client.aclose()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_thumbnail_rejects_stream_above_cap(unused_tcp_port_factory):
    async def handler(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse()
        response.content_type = "application/octet-stream"
        await response.prepare(request)
        await response.write(b"12345")
        await response.write_eof()
        return response

    app = web.Application()
    app.router.add_get("/server/files/gcodes/.thumbs/model.png", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    port = unused_tcp_port_factory()
    site = web.TCPSite(runner, "127.0.0.1", port)
    await site.start()
    client = MoonrakerClient(
        MoonrakerConfig(url=f"http://127.0.0.1:{port}"),
        max_thumbnail_bytes=4,
    )
    try:
        with pytest.raises(RuntimeError, match="exceeds 4 byte limit"):
            await client.fetch_thumbnail(".thumbs/model.png")
    finally:
        await client.aclose()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_timelapse_rejects_declared_size_above_cap(unused_tcp_port_factory):
    async def handler(request: web.Request) -> web.StreamResponse:
        return web.Response(body=b"12345")

    app = web.Application()
    app.router.add_get("/server/files/timelapse/video.mp4", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    port = unused_tcp_port_factory()
    site = web.TCPSite(runner, "127.0.0.1", port)
    await site.start()
    client = MoonrakerClient(
        MoonrakerConfig(url=f"http://127.0.0.1:{port}"),
        max_timelapse_bytes=4,
    )
    try:
        with pytest.raises(RuntimeError, match="exceeds 4 byte limit"):
            await client.fetch_timelapse_file("video.mp4")
    finally:
        await client.aclose()
        await runner.cleanup()
