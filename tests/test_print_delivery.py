"""Exercise lifecycle delivery through the real telemetry worker and MQTT boundary."""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock

import pytest

from helpers import build_config
from test_telemetry import FakeMoonrakerClient, FakeMQTTClient, _decode
from moonraker_owl.telemetry import TelemetryOrchestrator, TelemetryPublisher
from moonraker_owl.config import TelemetryCadenceConfig


def snapshot(state, filename="a.gcode", **extra):
    stats = dict(state=state, filename=filename, **extra)
    return {"result": {"status": {"print_stats": stats}}}


def history(job_id, status=None, filename="a.gcode"):
    job = dict(job_id=job_id, filename=filename)
    if status:
        job["status"] = status
    return {
        "method": "notify_history_changed",
        "params": [{"action": "finished" if status else "added", "job": job}],
    }


def delta(**objects):
    return {"method": "notify_status_update", "params": [objects, 1.0]}


class RecordingMQTT(FakeMQTTClient):
    def __init__(self):
        super().__init__()
        self.events = asyncio.Queue()
        self.fail_next = False
        self.failed = []

    def publish(self, topic, payload, **kwargs):
        if topic.endswith("/events"):
            items = _decode(dict(payload=payload, **kwargs))["payload"]["items"]
            if self.fail_next:
                self.fail_next = False
                self.failed.extend(items)
                raise OSError("temporary publish failure")
            for item in items:
                self.events.put_nowait(item)
        super().publish(topic, payload, **kwargs)

    async def receive(self, name):
        event = await asyncio.wait_for(self.events.get(), 2)
        assert event["eventName"] == name
        return event


def pipeline(size=500):
    config = build_config()
    config.telemetry_cadence.events_max_per_second = 100
    source = FakeMoonrakerClient(snapshot("printing"))
    source.list_timelapse_files = AsyncMock(return_value=[])
    mqtt = RecordingMQTT()
    return TelemetryPublisher(config, source, mqtt, queue_size=size), source, mqtt


@pytest.mark.asyncio
async def test_status_deltas_and_cancelled_history_query_survive_same_batch():
    publisher, source, mqtt = pipeline(4)
    await publisher.start()
    try:
        start = await mqtt.receive("print:started")
        await source.emit(delta(print_stats={"state": "paused"}))
        await source.emit(delta(print_stats={"state": "printing"}))
        source.fetch_printer_state = AsyncMock(side_effect=asyncio.CancelledError)
        with pytest.raises(asyncio.CancelledError):
            await source.emit(history("A", "completed"))
        for temperature in range(200, 203):
            await source.emit(delta(extruder={"temperature": temperature}))

        await mqtt.receive("print:paused")
        await mqtt.receive("print:resumed")
        end = await mqtt.receive("print:completed")
        assert end["sessionId"] == start["sessionId"]
        assert end["data"]["moonrakerJobId"] == "A"
        assert publisher._orchestrator.store.get("extruder").data["temperature"] == 202
        assert publisher.queue_stats()["dropped_total"] == 2
    finally:
        await publisher.stop()


@pytest.mark.asyncio
async def test_completion_during_disconnect_uses_new_snapshot_and_old_identity():
    publisher, source, mqtt = pipeline()
    await publisher.start()
    start = await mqtt.receive("print:started")
    await publisher.stop()
    source.update_state(snapshot("complete", print_duration=83, filament_used=27))
    await publisher.start(preserve_print_state=True)
    try:
        end = await mqtt.receive("print:completed")
        assert end["sessionId"] == start["sessionId"]
        assert end["data"]["printDuration"] == 83
        assert end["data"]["filamentUsedMm"] == 27
    finally:
        await publisher.stop()


@pytest.mark.asyncio
async def test_worker_cancellation_and_publish_retry_preserve_event_identity():
    publisher, source, mqtt = pipeline()
    await publisher.start()
    try:
        await mqtt.receive("print:started")
        entered = asyncio.Event()

        async def blocked_history():
            entered.set()
            await asyncio.Event().wait()

        source.fetch_most_recent_job = blocked_history
        source.update_state(snapshot("complete", print_duration=45))
        await source.emit(history("A", "completed"))
        await asyncio.wait_for(entered.wait(), 2)
        await publisher.stop()
        source.fetch_most_recent_job = AsyncMock(return_value=None)
        mqtt.fail_next = True
        await publisher.start(preserve_print_state=True)
        end = await mqtt.receive("print:completed")
        assert mqtt.failed == [end]
        assert end["data"]["printDuration"] == 45
        assert mqtt.events.empty()
    finally:
        await publisher.stop()


def test_reprints_have_unique_stable_sessions_and_ignore_previous_history():
    o = TelemetryOrchestrator(cadence=TelemetryCadenceConfig(events_max_per_second=100))
    o.ingest(snapshot("printing") | history("A"))
    o.ingest(snapshot("complete") | history("A", "completed"))
    o.ingest(snapshot("printing"))
    first, end, second = o.events.harvest()
    assert first.session_id == end.session_id == "job-A"
    assert second.session_id and second.session_id != first.session_id
    assert "moonrakerJobId" not in second.data
    o.ingest(history("B"))
    o.ingest(snapshot("paused"))
    o.ingest(snapshot("printing"))
    o.ingest(snapshot("complete"))
    pause, resume, end = o.events.harvest()
    assert pause.session_id == resume.session_id == end.session_id == second.session_id
    assert end.data["moonrakerJobId"] == "B"
    assert o.session_tracker.compute(o.store).session_id is None
    o.ingest(snapshot("printing"))
    o.ingest(snapshot("complete"))
    o.ingest(snapshot("printing"))
    third, third_end, fourth = o.events.harvest()
    assert "moonrakerJobId" not in third_end.data
    assert len({first.session_id, second.session_id, third.session_id, fourth.session_id}) == 4
    assert "moonrakerJobId" not in third.data


@pytest.mark.asyncio
async def test_start_does_not_claim_last_finished_history_job():
    publisher, source, mqtt = pipeline()
    source.fetch_most_recent_job = AsyncMock(
        return_value={"job_id": "old", "filename": "a.gcode", "status": "completed"}
    )
    await publisher.start()
    try:
        assert "moonrakerJobId" not in (await mqtt.receive("print:started"))["data"]
    finally:
        await publisher.stop()


def render(**fields):
    return {"method": "notify_timelapse_event", "params": [{"action": "render", **fields}]}


@pytest.mark.parametrize("poll", [True, False])
def test_video_from_previous_job_during_reprint_keeps_completed_job_id(poll):
    publisher, _, _ = pipeline()
    uploader = Mock()
    publisher.set_timelapse_uploader(uploader)
    o = publisher._orchestrator
    o.ingest(snapshot("printing") | history("A"))
    o.ingest(snapshot("complete") | history("A", "completed"))
    o.ingest(snapshot("printing") | history("B"))
    if poll:
        o.emit_timelapse_from_polling("a.mp4")
    else:
        o.ingest(render(status="success", filename="a.mp4", printfile="a.gcode"))
    uploader.schedule_upload.assert_called_once()
    assert uploader.schedule_upload.call_args.kwargs["moonraker_job_id"] == "A"


def test_polling_timeout_only_suppresses_same_render():
    now = datetime.now(timezone.utc)
    o = TelemetryOrchestrator(clock=lambda: now)
    o.ingest(snapshot("printing") | history("A"))
    o.ingest(snapshot("complete") | history("A", "completed"))
    assert o.should_poll_timelapse()
    now += timedelta(minutes=6)
    assert not o.should_poll_timelapse()
    o.ingest(render(status="running"))
    assert not o.should_poll_timelapse()
    o.ingest(snapshot("printing") | history("B"))
    o.ingest(snapshot("complete") | history("B", "completed"))
    assert o.should_poll_timelapse()


def test_ambiguous_video_is_not_assigned_to_most_recent_reprint():
    publisher, _, _ = pipeline()
    uploader = Mock()
    publisher.set_timelapse_uploader(uploader)
    o = publisher._orchestrator
    for job in ("A", "B"):
        o.ingest(snapshot("printing") | history(job))
        o.ingest(snapshot("complete") | history(job, "completed"))
    o.ingest(render(status="success", filename="unknown.mp4", printfile="a.gcode"))
    uploader.schedule_upload.assert_not_called()


def test_new_history_job_after_history_only_end_starts_a_fresh_session():
    o = TelemetryOrchestrator(cadence=TelemetryCadenceConfig(events_max_per_second=100))
    o.ingest(snapshot("printing") | history("A"))
    o.ingest(history("A", "completed"))
    o.ingest(snapshot("printing") | history("B"))
    o.ingest(history("A", "completed"))
    o.ingest(snapshot("complete"))
    events = o.events.harvest()
    assert [(e.event_name.value, e.session_id) for e in events] == [
        ("print:started", "job-A"), ("print:completed", "job-A"),
        ("print:started", "job-B"), ("print:completed", "job-B"),
    ]


def test_render_baseline_and_timing_are_specific_to_each_completed_job():
    o = TelemetryOrchestrator()
    ready = Mock()
    o.set_timelapse_ready_callback(ready)
    for job in ("A", "B"):
        o.ingest(snapshot("printing") | history(job))
        o.ingest(snapshot("complete") | history(job, "completed"))
        assert o.check_new_timelapse_file({f"existing-{job}.mp4"}) is None
        o.set_completed_job_timing(f"job-{job}", {
            "filename": "a.gcode", "job_id": "A", "status": "completed",
            "start_time": 123, "end_time": 456,
        })
        filename = o.check_new_timelapse_file({f"existing-{job}.mp4", f"{job}.mp4"})
        assert filename == f"{job}.mp4"
        o.emit_timelapse_from_polling(filename)
    assert ready.call_args_list[0].args[0]["printStartTime"] == 123
    assert "printStartTime" not in ready.call_args_list[1].args[0]
    assert ready.call_args_list[1].args[0]["moonrakerJobId"] == "B"


@pytest.mark.asyncio
async def test_history_lookup_cannot_reuse_job_id_retired_on_previous_run():
    publisher, source, mqtt = pipeline()
    source.fetch_most_recent_job = AsyncMock(return_value={
        "job_id": "A", "filename": "a.gcode", "status": "in_progress",
    })
    await publisher.start()
    try:
        first = await mqtt.receive("print:started")
        assert first["data"]["moonrakerJobId"] == "A"
        await source.emit(snapshot("complete"))
        assert (await mqtt.receive("print:completed"))["data"]["moonrakerJobId"] == "A"
        await source.emit(snapshot("printing"))
        second = await mqtt.receive("print:started")
        assert second["sessionId"] != first["sessionId"]
        assert "moonrakerJobId" not in second["data"]
    finally:
        await publisher.stop()


@pytest.mark.asyncio
async def test_history_query_cancelled_during_stop_is_replayed_on_reconnect():
    publisher, source, mqtt = pipeline()
    await publisher.start()
    await mqtt.receive("print:started")
    entered = asyncio.Event()

    async def blocked_query(*args):
        entered.set()
        await asyncio.Event().wait()

    original = source.fetch_printer_state
    source.fetch_printer_state = blocked_query
    query = asyncio.create_task(source.emit(history("A", "cancelled")))
    await asyncio.wait_for(entered.wait(), 2)
    await publisher.stop()
    query.cancel()
    with pytest.raises(asyncio.CancelledError):
        await query
    source.fetch_printer_state = original
    source.update_state(snapshot("standby"))
    await publisher.start(preserve_print_state=True)
    try:
        assert (await mqtt.receive("print:cancelled"))["data"]["moonrakerJobId"] == "A"
    finally:
        await publisher.stop()
