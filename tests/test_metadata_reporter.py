"""Tests for device metadata reporter (ADR-0032)."""

import asyncio
import hashlib
from typing import Any, Dict, Optional
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest

from moonraker_owl.metadata import (
    CameraProvider,
    GCodeMacroProvider,
    InstanceFingerprintProvider,
    KlipperProvider,
    MetadataReporter,
    MetadataReporterConfig,
    MetadataUploadRejectedError,
    MoonrakerProvider,
    MotionProvider,
    SensorInventoryProvider,
    SystemInfoProvider,
)


@pytest.fixture
def reporter_config() -> MetadataReporterConfig:
    """Create a test configuration for MetadataReporter."""
    return MetadataReporterConfig(
        api_base_url="http://localhost:5000",
        moonraker_url="http://127.0.0.1:7125",
        device_id="test-device-123",
        refresh_interval_seconds=60.0,  # Shorter for tests
        initial_retry_delay=0.1,  # Faster retries for tests
        max_retry_delay=0.5,
        request_timeout=5.0,
    )


def make_token_provider(token: Optional[str] = "test-jwt-token"):
    """Create a token provider function for testing."""
    return lambda: token


class TestSystemInfoProvider:
    """Tests for SystemInfoProvider."""

    @pytest.mark.asyncio
    async def test_detect_returns_system_info(self):
        """Should return system info including agent version."""
        provider = SystemInfoProvider()
        result = await provider.detect()

        assert "system" in result
        system = result["system"]
        assert "agentVersion" in system
        assert "os" in system
        assert "hostname" in system
        assert "pythonVersion" in system

    def test_provider_name(self):
        """Should have correct provider name."""
        provider = SystemInfoProvider()
        assert provider.name == "system"


class TestMoonrakerProvider:
    """Tests for MoonrakerProvider."""

    @pytest.fixture
    def provider(self):
        """Create a MoonrakerProvider for testing."""
        return MoonrakerProvider("http://127.0.0.1:7125")

    def test_provider_name(self, provider):
        """Should have correct provider name."""
        assert provider.name == "moonraker"

    @pytest.mark.asyncio
    async def test_detect_returns_moonraker_info(self, provider):
        """Should parse Moonraker server info correctly."""
        mock_response = {
            "result": {
                "moonraker_version": "v0.9.2-10-gtest",
                "components": [
                    "klippy_connection",
                    "database",
                    "file_manager",
                    "timelapse",
                    "spoolman",
                    "update_manager",
                ],
            }
        }

        with patch.object(provider, "_ensure_session") as mock_session:
            mock_resp = AsyncMock()
            mock_resp.status = 200
            mock_resp.json = AsyncMock(return_value=mock_response)

            mock_session_obj = MagicMock()
            mock_context = AsyncMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_resp)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_session_obj.get = MagicMock(return_value=mock_context)
            mock_session.return_value = mock_session_obj

            result = await provider.detect()

        assert "components" in result
        assert "moonraker" in result["components"]
        moonraker = result["components"]["moonraker"]
        assert moonraker["version"] == "v0.9.2-10-gtest"
        assert moonraker["domain"] == "service"

        # Should detect timelapse and spoolman plugins
        assert "timelapse" in result["components"]
        assert "spoolman" in result["components"]

    @pytest.mark.asyncio
    async def test_detect_handles_timeout(self, provider):
        """Should raise on timeout."""
        with patch.object(provider, "_ensure_session") as mock_session:
            mock_session_obj = MagicMock()
            mock_context = AsyncMock()
            mock_context.__aenter__ = AsyncMock(side_effect=asyncio.TimeoutError())
            mock_session_obj.get = MagicMock(return_value=mock_context)
            mock_session.return_value = mock_session_obj

            with pytest.raises(asyncio.TimeoutError):
                await provider.detect()

    @pytest.mark.asyncio
    async def test_detect_handles_http_error(self, provider):
        """Should raise on HTTP error."""
        with patch.object(provider, "_ensure_session") as mock_session:
            mock_session_obj = MagicMock()
            mock_context = AsyncMock()
            mock_context.__aenter__ = AsyncMock(
                side_effect=aiohttp.ClientError("Connection refused")
            )
            mock_session_obj.get = MagicMock(return_value=mock_context)
            mock_session.return_value = mock_session_obj

            with pytest.raises(aiohttp.ClientError):
                await provider.detect()


class TestKlipperProvider:
    """Tests for KlipperProvider."""

    @pytest.fixture
    def provider(self):
        """Create a KlipperProvider for testing."""
        return KlipperProvider("http://127.0.0.1:7125")

    def test_provider_name(self, provider):
        """Should have correct provider name."""
        assert provider.name == "klipper"

    @pytest.mark.asyncio
    async def test_detect_returns_klipper_info(self, provider):
        """Should parse Klipper printer info correctly."""
        printer_info_response = {
            "result": {
                "state": "ready",
                "software_version": "v0.12.0-100-gabcdef",
                "hostname": "voron350",
            }
        }
        objects_list_response = {
            "result": {
                "objects": [
                    "gcode_move",
                    "toolhead",
                    "extruder",
                    "heater_bed",
                    "exclude_object",
                    "input_shaper",
                    "bed_mesh",
                ]
            }
        }

        call_count = 0

        async def mock_get_impl(*args, **kwargs):
            nonlocal call_count
            mock_resp = AsyncMock()
            mock_resp.status = 200
            if call_count == 0:
                mock_resp.json = AsyncMock(return_value=printer_info_response)
            else:
                mock_resp.json = AsyncMock(return_value=objects_list_response)
            call_count += 1
            return mock_resp

        with patch.object(provider, "_ensure_session") as mock_session:
            mock_session_obj = MagicMock()
            mock_context = AsyncMock()
            mock_context.__aenter__ = mock_get_impl
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_session_obj.get = MagicMock(return_value=mock_context)
            mock_session.return_value = mock_session_obj

            result = await provider.detect()

        assert "components" in result
        assert "klipper" in result["components"]
        klipper = result["components"]["klipper"]
        assert klipper["version"] == "v0.12.0-100-gabcdef"
        assert klipper["domain"] == "firmware"
        assert "exclude_object" in klipper["features"]
        assert "input_shaper" in klipper["features"]
        assert "bed_mesh" in klipper["features"]

        # Should include hostname in system info
        assert "system" in result
        assert result["system"]["klipperHostname"] == "voron350"


async def _run_motion_detect(
    provider: MotionProvider,
    objects: list[str],
    settings: Dict[str, Any],
) -> Dict[str, Any]:
    """Drive MotionProvider.detect() with mocked objects-list + configfile responses."""
    objects_response = {"result": {"objects": objects}}
    configfile_response = {
        "result": {"status": {"configfile": {"settings": settings}}}
    }
    call_count = 0

    async def mock_get_impl(*args, **kwargs):
        nonlocal call_count
        mock_resp = AsyncMock()
        mock_resp.status = 200
        payload = objects_response if call_count == 0 else configfile_response
        mock_resp.json = AsyncMock(return_value=payload)
        call_count += 1
        return mock_resp

    with patch.object(provider, "_ensure_session") as mock_session:
        mock_session_obj = MagicMock()
        mock_context = AsyncMock()
        mock_context.__aenter__ = mock_get_impl
        mock_context.__aexit__ = AsyncMock(return_value=None)
        mock_session_obj.get = MagicMock(return_value=mock_context)
        mock_session.return_value = mock_session_obj
        return await provider.detect()


class TestMotionProvider:
    """Tests for MotionProvider (multi-toolhead capability detection)."""

    @pytest.fixture
    def provider(self):
        return MotionProvider("http://127.0.0.1:7125")

    def test_provider_name(self, provider):
        assert provider.name == "motion"

    @pytest.mark.asyncio
    async def test_detect_idex(self, provider):
        """IDEX machine: dual_carriage present, two extruders, kinematics surfaced."""
        objects = ["toolhead", "extruder", "extruder1", "dual_carriage", "heater_bed"]
        result = await _run_motion_detect(
            provider, objects, {"printer": {"kinematics": "cartesian"}}
        )
        motion = result["components"]["motion"]
        assert motion["domain"] == "motion"
        assert motion["extruderCount"] == 2
        assert motion["idex"] is True
        assert motion["toolchanger"] is False
        assert motion["mmu"] is False
        assert motion["kinematics"] == "cartesian"
        assert motion["tools"] == [
            {"id": "extruder", "index": 0},
            {"id": "extruder1", "index": 1},
        ]

    @pytest.mark.asyncio
    async def test_detect_single_extruder(self, provider):
        """Plain single-nozzle printer: one extruder, no IDEX/toolchanger/MMU."""
        objects = ["toolhead", "extruder", "heater_bed", "fan"]
        result = await _run_motion_detect(
            provider, objects, {"printer": {"kinematics": "corexy"}}
        )
        motion = result["components"]["motion"]
        assert motion["extruderCount"] == 1
        assert motion["idex"] is False
        assert motion["toolchanger"] is False
        assert motion["mmu"] is False

    @pytest.mark.asyncio
    async def test_detect_toolchanger_with_four_tools(self, provider):
        """Toolchanger with 4 tools: detected via toolchanger/tool objects."""
        objects = [
            "toolhead", "toolchanger",
            "extruder", "extruder1", "extruder2", "extruder3",
            "tool T0", "tool T1", "tool T2", "tool T3",
        ]
        result = await _run_motion_detect(provider, objects, {})
        motion = result["components"]["motion"]
        assert motion["toolchanger"] is True
        assert motion["extruderCount"] == 4
        # Empty settings -> kinematics omitted (best-effort, non-fatal)
        assert "kinematics" not in motion

    @pytest.mark.asyncio
    async def test_detect_empty_objects_returns_empty(self, provider):
        """Klipper not ready (no objects) -> empty result, merged as no-op."""
        result = await _run_motion_detect(provider, [], {})
        assert result == {}


async def _run_fingerprint_detect(
    provider: InstanceFingerprintProvider,
    settings: Dict[str, Any],
    *,
    status: int = 200,
) -> Dict[str, Any]:
    """Drive InstanceFingerprintProvider.detect() with a mocked configfile response."""
    configfile_response = {
        "result": {"status": {"configfile": {"settings": settings}}}
    }

    async def mock_get_impl(*args, **kwargs):
        mock_resp = AsyncMock()
        mock_resp.status = status
        mock_resp.json = AsyncMock(return_value=configfile_response)
        return mock_resp

    with patch.object(provider, "_ensure_session") as mock_session:
        mock_session_obj = MagicMock()
        mock_context = AsyncMock()
        mock_context.__aenter__ = mock_get_impl
        mock_context.__aexit__ = AsyncMock(return_value=None)
        mock_session_obj.get = MagicMock(return_value=mock_context)
        mock_session.return_value = mock_session_obj
        return await provider.detect()


class TestInstanceFingerprintProvider:
    """Tests for InstanceFingerprintProvider (anti-abuse device fingerprint, proposal §3.11)."""

    @pytest.fixture
    def provider(self):
        # machine-id path forced to a nonexistent file so MCU tests never fall back to the host.
        return InstanceFingerprintProvider(
            "http://127.0.0.1:7125", machine_id_path="/nonexistent/machine-id"
        )

    def test_provider_name(self, provider):
        assert provider.name == "fingerprint"

    @pytest.mark.asyncio
    async def test_detect_uses_canbus_uuid(self, provider):
        """A CAN MCU is fingerprinted by its canbus_uuid, kind=mcu, hash deterministic."""
        settings = {"mcu": {"canbus_uuid": "1a2b3c4d5e6f"}}
        result = await _run_fingerprint_detect(provider, settings)

        system = result["system"]
        assert system["instanceFingerprintKind"] == "mcu"
        assert system["instanceFingerprintAlgorithm"] == "sha256-v1"

        expected = hashlib.sha256(
            f"{InstanceFingerprintProvider._SALT}|canbus:1a2b3c4d5e6f".encode("utf-8")
        ).hexdigest()
        assert system["instanceFingerprint"] == expected

    @pytest.mark.asyncio
    async def test_detect_uses_by_id_serial(self, provider):
        """A USB serial with a by-id chip path is accepted (kind=mcu)."""
        serial = "/dev/serial/by-id/usb-Klipper_stm32f407xx_360029000-if00"
        settings = {"mcu": {"serial": serial}}
        result = await _run_fingerprint_detect(provider, settings)

        assert result["system"]["instanceFingerprintKind"] == "mcu"
        assert len(result["system"]["instanceFingerprint"]) == 64

    @pytest.mark.asyncio
    async def test_detect_ignores_bare_tty_serial(self, provider):
        """A bare /dev/ttyAMA0 is a shared bus position, not a fingerprint -> empty."""
        settings = {"mcu": {"serial": "/dev/ttyAMA0"}}
        result = await _run_fingerprint_detect(provider, settings)
        assert result == {}

    @pytest.mark.asyncio
    async def test_detect_combines_multiple_mcus(self, provider):
        """Main board serial + toolhead CAN UUID are both folded into a stable hash."""
        settings = {
            "mcu": {"serial": "/dev/serial/by-id/usb-Klipper_rp2040_ABC-if00"},
            "mcu toolhead": {"canbus_uuid": "deadbeef00"},
            "printer": {"kinematics": "corexy"},  # non-mcu section ignored
        }
        result = await _run_fingerprint_detect(provider, settings)

        expected = hashlib.sha256(
            (
                f"{InstanceFingerprintProvider._SALT}|"
                "canbus:deadbeef00|serial:/dev/serial/by-id/usb-Klipper_rp2040_ABC-if00"
            ).encode("utf-8")
        ).hexdigest()
        assert result["system"]["instanceFingerprint"] == expected
        assert result["system"]["instanceFingerprintKind"] == "mcu"

    @pytest.mark.asyncio
    async def test_detect_falls_back_to_machine_id(self, tmp_path):
        """No usable MCU id -> host /etc/machine-id fallback (kind=machine-id)."""
        machine_id_file = tmp_path / "machine-id"
        machine_id_file.write_text("0123456789abcdef0123456789abcdef\n")
        provider = InstanceFingerprintProvider(
            "http://127.0.0.1:7125", machine_id_path=str(machine_id_file)
        )

        result = await _run_fingerprint_detect(provider, {})

        system = result["system"]
        assert system["instanceFingerprintKind"] == "machine-id"
        expected = hashlib.sha256(
            f"{InstanceFingerprintProvider._SALT}|machine-id:0123456789abcdef0123456789abcdef".encode("utf-8")
        ).hexdigest()
        assert system["instanceFingerprint"] == expected

    @pytest.mark.asyncio
    async def test_detect_no_identifier_returns_empty(self, provider):
        """No MCU id and no machine-id -> {} (printer simply un-fingerprinted)."""
        result = await _run_fingerprint_detect(provider, {})
        assert result == {}

    @pytest.mark.asyncio
    async def test_detect_handles_query_failure_gracefully(self, tmp_path):
        """A failed configfile query still allows the machine-id fallback."""
        machine_id_file = tmp_path / "machine-id"
        machine_id_file.write_text("feedface")
        provider = InstanceFingerprintProvider(
            "http://127.0.0.1:7125", machine_id_path=str(machine_id_file)
        )
        result = await _run_fingerprint_detect(provider, {}, status=500)
        assert result["system"]["instanceFingerprintKind"] == "machine-id"


class TestCameraProvider:
    """Tests for CameraProvider."""

    @pytest.fixture
    def provider(self):
        """Create a CameraProvider for testing."""
        return CameraProvider("http://127.0.0.1:7125")

    def test_provider_name(self, provider):
        """Should have correct provider name."""
        assert provider.name == "camera"

    @pytest.mark.asyncio
    async def test_detect_returns_camera_info(self, provider):
        """Should parse webcam list correctly."""
        mock_response = {
            "result": {
                "webcams": [
                    {
                        "name": "main",
                        "service": "mjpegstreamer",
                        "snapshot_url": "/webcam/?action=snapshot",
                        "stream_url": "/webcam/?action=stream",
                    },
                    {
                        "name": "nozzle",
                        "service": "ustreamer",
                        "snapshot_url": "/webcam2/snapshot",
                    },
                ]
            }
        }

        with patch.object(provider, "_ensure_session") as mock_session:
            mock_resp = AsyncMock()
            mock_resp.status = 200
            mock_resp.json = AsyncMock(return_value=mock_response)

            mock_session_obj = MagicMock()
            mock_context = AsyncMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_resp)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_session_obj.get = MagicMock(return_value=mock_context)
            mock_session.return_value = mock_session_obj

            result = await provider.detect()

        assert "components" in result
        # First camera named "main" becomes "camera.main"
        assert "camera.main" in result["components"]
        main_cam = result["components"]["camera.main"]
        assert main_cam["domain"] == "camera"
        assert main_cam["name"] == "main"
        assert main_cam["service"] == "mjpegstreamer"
        assert "snapshot" in main_cam["features"]
        assert "stream" in main_cam["features"]

        # Second camera
        assert "camera.nozzle" in result["components"]
        nozzle_cam = result["components"]["camera.nozzle"]
        assert nozzle_cam["name"] == "nozzle"
        assert "snapshot" in nozzle_cam["features"]
        assert "stream" not in nozzle_cam["features"]

    @pytest.mark.asyncio
    async def test_detect_handles_no_webcams(self, provider):
        """Should return empty when no webcams configured."""
        mock_response = {"result": {"webcams": []}}

        with patch.object(provider, "_ensure_session") as mock_session:
            mock_resp = AsyncMock()
            mock_resp.status = 200
            mock_resp.json = AsyncMock(return_value=mock_response)

            mock_session_obj = MagicMock()
            mock_context = AsyncMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_resp)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_session_obj.get = MagicMock(return_value=mock_context)
            mock_session.return_value = mock_session_obj

            result = await provider.detect()

        assert result == {}


class TestMetadataReporter:
    """Tests for MetadataReporter orchestration."""

    @pytest.mark.asyncio
    async def test_collect_metadata_aggregates_providers(self, reporter_config):
        """Should aggregate results from all providers."""
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        # Mock all providers
        mock_system_result = {
            "system": {"agentVersion": "1.0.0", "os": "Linux"}
        }
        mock_moonraker_result = {
            "components": {
                "moonraker": {"domain": "service", "version": "v0.9.2"},
                "timelapse": {"domain": "plugin", "enabled": True},
            }
        }
        mock_klipper_result = {
            "components": {
                "klipper": {"domain": "firmware", "version": "v0.12.0"}
            },
            "system": {"klipperHostname": "voron"},
        }
        mock_camera_result = {
            "components": {
                "camera.main": {"domain": "camera", "name": "main"}
            }
        }

        reporter._initialize_providers()

        # Replace providers with mocks
        reporter._providers[0].detect = AsyncMock(return_value=mock_system_result)
        reporter._providers[1].detect = AsyncMock(return_value=mock_moonraker_result)
        reporter._providers[2].detect = AsyncMock(return_value=mock_klipper_result)
        reporter._providers[3].detect = AsyncMock(return_value=mock_camera_result)

        metadata = await reporter._collect_metadata()

        # Check system info is merged
        assert metadata["system"]["agentVersion"] == "1.0.0"
        assert metadata["system"]["os"] == "Linux"
        assert metadata["system"]["klipperHostname"] == "voron"

        # Check components are merged
        assert "moonraker" in metadata["components"]
        assert "klipper" in metadata["components"]
        assert "timelapse" in metadata["components"]
        assert "camera.main" in metadata["components"]

    @pytest.mark.asyncio
    async def test_collect_metadata_handles_provider_failure(self, reporter_config):
        """Should continue if one provider fails."""
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        reporter._initialize_providers()

        # First provider succeeds
        reporter._providers[0].detect = AsyncMock(
            return_value={"system": {"agentVersion": "1.0.0"}}
        )
        # Second provider fails
        reporter._providers[1].detect = AsyncMock(
            side_effect=asyncio.TimeoutError("timeout")
        )
        # Third provider succeeds
        reporter._providers[2].detect = AsyncMock(
            return_value={"components": {"klipper": {"version": "v0.12.0"}}}
        )
        # Fourth provider succeeds
        reporter._providers[3].detect = AsyncMock(return_value={})

        metadata = await reporter._collect_metadata()

        # Should still have results from successful providers
        assert "agentVersion" in metadata["system"]
        assert "klipper" in metadata["components"]

    @pytest.mark.asyncio
    async def test_upload_metadata_uses_jwt_token(self, reporter_config):
        """Should include JWT token in Authorization header."""
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider("my-secret-token"),
        )

        metadata = {"system": {"agentVersion": "1.0.0"}, "components": {}}

        with patch("aiohttp.ClientSession") as mock_session_class:
            mock_session = AsyncMock()
            mock_resp = AsyncMock()
            mock_resp.status = 200
            mock_context = AsyncMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_resp)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_session.put = MagicMock(return_value=mock_context)
            mock_session_class.return_value = mock_session

            reporter._session = mock_session

            await reporter._upload_metadata(metadata)

            # Verify the Authorization header
            call_kwargs = mock_session.put.call_args
            assert call_kwargs is not None
            headers = call_kwargs.kwargs.get("headers", {})
            assert headers["Authorization"] == "Bearer my-secret-token"

    @pytest.mark.asyncio
    async def test_upload_metadata_fails_without_token(self, reporter_config):
        """Should raise error when no token available."""
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(None),  # No token
        )

        metadata = {"system": {}, "components": {}}

        with pytest.raises(RuntimeError, match="No JWT token"):
            await reporter._upload_metadata(metadata)

    @pytest.mark.asyncio
    async def test_upload_adds_schema_version(self, reporter_config):
        """Should add schemaVersion to metadata payload."""
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        metadata_with_timelapse = {
            "system": {},
            "components": {"timelapse": {"domain": "plugin", "enabled": True}},
        }
        metadata_without_timelapse = {"system": {}, "components": {}}

        with patch("aiohttp.ClientSession"):
            mock_session = AsyncMock()
            mock_resp = AsyncMock()
            mock_resp.status = 200
            mock_context = AsyncMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_resp)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_session.put = MagicMock(return_value=mock_context)

            reporter._session = mock_session

            # Test with timelapse component
            await reporter._upload_metadata(metadata_with_timelapse)
            call_kwargs = mock_session.put.call_args
            payload = call_kwargs.kwargs.get("json", {})
            # schemaVersion should be added
            assert payload["metadata"]["schemaVersion"] == "1.0"
            # timelapse component should be preserved
            assert payload["metadata"]["components"]["timelapse"]["enabled"] is True

            # Test without timelapse
            await reporter._upload_metadata(metadata_without_timelapse)
            call_kwargs = mock_session.put.call_args
            payload = call_kwargs.kwargs.get("json", {})
            # schemaVersion should always be present
            assert payload["metadata"]["schemaVersion"] == "1.0"

    @pytest.mark.asyncio
    async def test_start_stop_lifecycle(self, reporter_config):
        """Should start and stop cleanly."""
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        # Mock _report_once to avoid actual HTTP calls
        reporter._report_once = AsyncMock()

        await reporter.start()
        assert reporter.is_running

        # Give it a moment to run
        await asyncio.sleep(0.1)

        await reporter.stop()
        assert not reporter.is_running

    @pytest.mark.asyncio
    async def test_retry_with_exponential_backoff(self, reporter_config):
        """Should retry with exponential backoff on failure."""
        # Use very short delays for testing
        reporter_config.initial_retry_delay = 0.01
        reporter_config.max_retry_delay = 0.05
        reporter_config.max_retry_attempts = 3

        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        # Track retry delays
        call_count = 0

        async def failing_report():
            nonlocal call_count
            call_count += 1
            raise RuntimeError("Upload failed")

        reporter._report_once = failing_report

        await reporter._report_with_retry()

        # Should have retried max_retry_attempts times
        assert call_count == 3


class TestSensorInventoryProvider:
    """Tests for SensorInventoryProvider."""

    @pytest.fixture
    def provider(self):
        return SensorInventoryProvider("http://127.0.0.1:7125")

    def test_provider_name(self, provider):
        assert provider.name == "sensors"

    @pytest.mark.asyncio
    async def test_detect_typical_printer(self, provider):
        """Should classify heaters, temp sensors, and fans correctly."""
        heaters_response = {
            "result": {
                "status": {
                    "heaters": {
                        "available_heaters": ["extruder", "heater_bed"],
                        "available_sensors": [
                            "extruder",
                            "heater_bed",
                            "temperature_sensor chamber",
                            "temperature_fan exhaust",
                        ],
                    }
                }
            }
        }
        objects_response = {
            "result": {
                "objects": [
                    "extruder",
                    "heater_bed",
                    "fan",
                    "gcode_move",
                    "toolhead",
                ]
            }
        }

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            resp.json = AsyncMock(
                return_value=heaters_response if call_count == 0 else objects_response
            )
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        assert "sensors" in result
        sensors = result["sensors"]["available"]
        names = [s["name"] for s in sensors]

        assert "extruder" in names
        assert "heater_bed" in names
        assert "temperature_sensor chamber" in names
        assert "temperature_fan exhaust" in names
        assert "fan" in names

        # Verify classification
        by_name = {s["name"]: s for s in sensors}
        assert by_name["extruder"]["type"] == "extruder"
        assert by_name["extruder"]["hasTarget"] is True
        assert by_name["heater_bed"]["type"] == "heater_bed"
        assert by_name["heater_bed"]["hasTarget"] is True
        assert by_name["temperature_sensor chamber"]["type"] == "temperature_sensor"
        assert by_name["temperature_sensor chamber"]["hasTarget"] is False
        assert by_name["temperature_fan exhaust"]["type"] == "temperature_fan"
        assert by_name["temperature_fan exhaust"]["hasTarget"] is True
        assert by_name["fan"]["type"] == "fan"
        assert by_name["fan"]["hasTarget"] is False

    @pytest.mark.asyncio
    async def test_detect_skips_hidden_sensors(self, provider):
        """Sensors prefixed with _ should be excluded."""
        heaters_response = {
            "result": {
                "status": {
                    "heaters": {
                        "available_heaters": ["extruder"],
                        "available_sensors": [
                            "extruder",
                            "temperature_sensor _mcu_temp",
                            "temperature_sensor chamber",
                        ],
                    }
                }
            }
        }
        objects_response = {"result": {"objects": ["extruder", "_hidden_fan"]}}

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            resp.json = AsyncMock(
                return_value=heaters_response if call_count == 0 else objects_response
            )
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        names = [s["name"] for s in result["sensors"]["available"]]
        assert "extruder" in names
        assert "temperature_sensor chamber" in names
        assert "temperature_sensor _mcu_temp" not in names
        assert "_hidden_fan" not in names

    @pytest.mark.asyncio
    async def test_detect_no_duplicates(self, provider):
        """Sensors that appear in both heaters and objects should appear once."""
        heaters_response = {
            "result": {
                "status": {
                    "heaters": {
                        "available_heaters": ["extruder"],
                        "available_sensors": ["extruder"],
                    }
                }
            }
        }
        objects_response = {"result": {"objects": ["extruder", "fan"]}}

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            resp.json = AsyncMock(
                return_value=heaters_response if call_count == 0 else objects_response
            )
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        names = [s["name"] for s in result["sensors"]["available"]]
        assert names.count("extruder") == 1

    @pytest.mark.asyncio
    async def test_detect_heater_generic(self, provider):
        """heater_generic objects should be classified as 'heater'."""
        heaters_response = {
            "result": {
                "status": {
                    "heaters": {
                        "available_heaters": ["extruder", "heater_generic chamber"],
                        "available_sensors": ["extruder", "heater_generic chamber"],
                    }
                }
            }
        }
        objects_response = {"result": {"objects": []}}

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            resp.json = AsyncMock(
                return_value=heaters_response if call_count == 0 else objects_response
            )
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        by_name = {s["name"]: s for s in result["sensors"]["available"]}
        assert by_name["heater_generic chamber"]["type"] == "heater"
        assert by_name["heater_generic chamber"]["hasTarget"] is True

    @pytest.mark.asyncio
    async def test_detect_fan_types(self, provider):
        """Various fan types from objects list should be classified as 'fan'."""
        heaters_response = {
            "result": {"status": {"heaters": {"available_heaters": [], "available_sensors": []}}}
        }
        objects_response = {
            "result": {
                "objects": [
                    "fan",
                    "heater_fan hotend_fan",
                    "controller_fan mcu_fan",
                    "fan_generic aux_fan",
                ]
            }
        }

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            resp.json = AsyncMock(
                return_value=heaters_response if call_count == 0 else objects_response
            )
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        by_name = {s["name"]: s for s in result["sensors"]["available"]}
        for fan_name in ["fan", "heater_fan hotend_fan", "controller_fan mcu_fan", "fan_generic aux_fan"]:
            assert fan_name in by_name, f"{fan_name} not found"
            assert by_name[fan_name]["type"] == "fan"
            assert by_name[fan_name]["hasTarget"] is False

    @pytest.mark.asyncio
    async def test_detect_leds_output_pins_filament_sensors(self, provider):
        """LEDs, output pins, and filament sensors from objects list should be discovered."""
        heaters_response = {
            "result": {"status": {"heaters": {"available_heaters": [], "available_sensors": []}}}
        }
        objects_response = {
            "result": {
                "objects": [
                    "neopixel bed_leds",
                    "neopixel tool_leds",
                    "dotstar my_dotstar",
                    "led caselight_led",
                    "output_pin caselight",
                    "output_pin relay",
                    "filament_switch_sensor btt_sensor",
                    "filament_motion_sensor encoder",
                    "fan_generic nevermore",
                    "gcode_move",
                    "toolhead",
                ]
            }
        }

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            resp.json = AsyncMock(
                return_value=heaters_response if call_count == 0 else objects_response
            )
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        by_name = {s["name"]: s for s in result["sensors"]["available"]}

        # LEDs
        assert by_name["neopixel bed_leds"]["type"] == "led"
        assert by_name["neopixel tool_leds"]["type"] == "led"
        assert by_name["dotstar my_dotstar"]["type"] == "led"
        assert by_name["led caselight_led"]["type"] == "led"

        # Output pins
        assert by_name["output_pin caselight"]["type"] == "output_pin"
        assert by_name["output_pin relay"]["type"] == "output_pin"

        # Filament sensors
        assert by_name["filament_switch_sensor btt_sensor"]["type"] == "filament_sensor"
        assert by_name["filament_motion_sensor encoder"]["type"] == "filament_sensor"

        # Fan (from _OBJECT_TYPE_MAP)
        assert by_name["fan_generic nevermore"]["type"] == "fan"

        # Non-sensor objects should NOT be discovered
        assert "gcode_move" not in by_name
        assert "toolhead" not in by_name

        # All should have hasTarget = False
        for sensor in result["sensors"]["available"]:
            assert sensor["hasTarget"] is False
        """Should return empty list when no sensors at all."""
        heaters_response = {
            "result": {"status": {"heaters": {"available_heaters": [], "available_sensors": []}}}
        }
        objects_response = {"result": {"objects": []}}

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            resp.json = AsyncMock(
                return_value=heaters_response if call_count == 0 else objects_response
            )
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        assert result == {"sensors": {"available": []}}

    @pytest.mark.asyncio
    async def test_detect_heater_api_failure_returns_empty(self, provider):
        """Should tolerate a failed heaters query and still discover fans from objects."""
        objects_response = {"result": {"objects": ["fan"]}}

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            if call_count == 0:
                resp.status = 500  # heaters endpoint fails
                resp.json = AsyncMock(return_value={})
            else:
                resp.status = 200
                resp.json = AsyncMock(return_value=objects_response)
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        names = [s["name"] for s in result["sensors"]["available"]]
        assert "fan" in names


class TestForceReportNow:
    """Tests for MetadataReporter.force_report_now()."""

    @pytest.mark.asyncio
    async def test_force_triggers_immediate_report(self, reporter_config):
        """force_report_now should break the initial wait and trigger a report."""
        reporter_config.refresh_interval_seconds = 3600  # Long interval
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        report_count = 0

        async def counting_report():
            nonlocal report_count
            report_count += 1

        reporter._report_once = counting_report
        await reporter.start()

        # Reporter now waits for first force signal — no report yet
        await asyncio.sleep(0.1)
        assert report_count == 0

        # First force triggers the initial report
        reporter.force_report_now()
        await asyncio.sleep(0.2)
        assert report_count == 1

        # Second force triggers another report
        reporter.force_report_now()
        await asyncio.sleep(0.2)
        assert report_count == 2

        await reporter.stop()

    def test_force_ignored_when_not_running(self, reporter_config):
        """force_report_now should be a no-op when reporter is not started."""
        MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )
        # Should not raise


class TestGCodeMacroProvider:
    """Tests for GCodeMacroProvider."""

    @pytest.fixture
    def provider(self):
        return GCodeMacroProvider("http://127.0.0.1:7125")

    def test_provider_name(self, provider):
        assert provider.name == "macros"

    @pytest.mark.asyncio
    async def test_detect_typical_macros(self, provider):
        """Should discover user macros with descriptions and dangerous flag."""
        objects_response = {
            "result": {
                "objects": [
                    "gcode_macro START_PRINT",
                    "gcode_macro END_PRINT",
                    "gcode_macro M112",
                    "gcode_macro _INTERNAL_HELPER",
                    "extruder",
                    "heater_bed",
                ]
            }
        }
        gcode_help_response = {
            "result": {
                "START_PRINT": "Start print with bed mesh",
                "END_PRINT": "End print cleanup",
                "M112": "Emergency stop",
            }
        }
        wrapper_query_response = {
            "result": {
                "status": {
                    "gcode_macro START_PRINT": {},
                    "gcode_macro END_PRINT": {},
                    "gcode_macro M112": {},
                }
            }
        }

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            responses = [objects_response, gcode_help_response, wrapper_query_response]
            resp.json = AsyncMock(return_value=responses[min(call_count, 2)])
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        assert "macros" in result
        macros = result["macros"]["available"]
        names = [m["name"] for m in macros]

        # _INTERNAL_HELPER should be filtered (underscore prefix)
        assert "_INTERNAL_HELPER" not in names
        # Non-macro objects should not appear
        assert "extruder" not in names

        assert "END_PRINT" in names
        assert "M112" in names
        assert "START_PRINT" in names

        by_name = {m["name"]: m for m in macros}
        assert by_name["START_PRINT"]["description"] == "Start print with bed mesh"
        assert by_name["START_PRINT"]["dangerous"] is False
        assert by_name["M112"]["dangerous"] is True

    @pytest.mark.asyncio
    async def test_detect_filters_internal_macros(self, provider):
        """Macros prefixed with _ should be excluded."""
        objects_response = {
            "result": {
                "objects": [
                    "gcode_macro _PRIVATE",
                    "gcode_macro _ANOTHER_INTERNAL",
                    "gcode_macro CLEAN_NOZZLE",
                ]
            }
        }
        gcode_help_response = {"result": {"CLEAN_NOZZLE": "Wipe nozzle"}}
        wrapper_query_response = {
            "result": {"status": {"gcode_macro CLEAN_NOZZLE": {}}}
        }

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            responses = [objects_response, gcode_help_response, wrapper_query_response]
            resp.json = AsyncMock(return_value=responses[min(call_count, 2)])
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        names = [m["name"] for m in result["macros"]["available"]]
        assert names == ["CLEAN_NOZZLE"]

    @pytest.mark.asyncio
    async def test_detect_filters_wrappers(self, provider):
        """Macros with rename_existing should be excluded as wrappers."""
        objects_response = {
            "result": {
                "objects": [
                    "gcode_macro PAUSE",
                    "gcode_macro RESUME",
                    "gcode_macro LOAD_FILAMENT",
                ]
            }
        }
        gcode_help_response = {"result": {}}
        wrapper_query_response = {
            "result": {
                "status": {
                    "gcode_macro PAUSE": {"rename_existing": "BASE_PAUSE"},
                    "gcode_macro RESUME": {"rename_existing": "BASE_RESUME"},
                    "gcode_macro LOAD_FILAMENT": {},
                }
            }
        }

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            responses = [objects_response, gcode_help_response, wrapper_query_response]
            resp.json = AsyncMock(return_value=responses[min(call_count, 2)])
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        names = [m["name"] for m in result["macros"]["available"]]
        # PAUSE and RESUME are wrappers, should be filtered
        assert "PAUSE" not in names
        assert "RESUME" not in names
        assert "LOAD_FILAMENT" in names

    @pytest.mark.asyncio
    async def test_detect_marks_all_dangerous_macros(self, provider):
        """All known dangerous macros should be flagged."""
        dangerous_names = [
            "M112", "FIRMWARE_RESTART", "RESTART",
            "TURN_OFF_HEATERS", "EMERGENCY_STOP",
        ]
        objects_response = {
            "result": {
                "objects": [f"gcode_macro {n}" for n in dangerous_names]
            }
        }
        gcode_help_response = {"result": {}}
        wrapper_query_response = {
            "result": {
                "status": {
                    f"gcode_macro {n}": {} for n in dangerous_names
                }
            }
        }

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            responses = [objects_response, gcode_help_response, wrapper_query_response]
            resp.json = AsyncMock(return_value=responses[min(call_count, 2)])
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        macros = result["macros"]["available"]
        for macro in macros:
            assert macro["dangerous"] is True, f"{macro['name']} should be dangerous"

    @pytest.mark.asyncio
    async def test_detect_empty_objects(self, provider):
        """Should return empty list when no macros exist."""
        objects_response = {"result": {"objects": ["extruder", "heater_bed"]}}
        gcode_help_response = {"result": {}}

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            responses = [objects_response, gcode_help_response]
            resp.json = AsyncMock(return_value=responses[min(call_count, 1)])
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        assert result["macros"]["available"] == []

    @pytest.mark.asyncio
    async def test_detect_handles_objects_error(self, provider):
        """Should return empty macros when objects endpoint fails."""

        async def mock_get(*args, **kwargs):
            resp = AsyncMock()
            resp.status = 500
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        assert result["macros"]["available"] == []

    @pytest.mark.asyncio
    async def test_detect_sorted_by_name(self, provider):
        """Macros should be returned sorted alphabetically."""
        objects_response = {
            "result": {
                "objects": [
                    "gcode_macro ZHOP",
                    "gcode_macro CLEAN_NOZZLE",
                    "gcode_macro ACTIVATE_PROBE",
                ]
            }
        }
        gcode_help_response = {"result": {}}
        wrapper_query_response = {
            "result": {
                "status": {
                    "gcode_macro ZHOP": {},
                    "gcode_macro CLEAN_NOZZLE": {},
                    "gcode_macro ACTIVATE_PROBE": {},
                }
            }
        }

        call_count = 0

        async def mock_get(*args, **kwargs):
            nonlocal call_count
            resp = AsyncMock()
            resp.status = 200
            responses = [objects_response, gcode_help_response, wrapper_query_response]
            resp.json = AsyncMock(return_value=responses[min(call_count, 2)])
            call_count += 1
            return resp

        with patch.object(provider, "_ensure_session") as mock_session:
            session_obj = MagicMock()
            ctx = AsyncMock()
            ctx.__aenter__ = mock_get
            ctx.__aexit__ = AsyncMock(return_value=None)
            session_obj.get = MagicMock(return_value=ctx)
            mock_session.return_value = session_obj

            result = await provider.detect()

        names = [m["name"] for m in result["macros"]["available"]]
        assert names == ["ACTIVATE_PROBE", "CLEAN_NOZZLE", "ZHOP"]



class TestHollowShellGuard:
    """Empty-components metadata must never be uploaded (2026-10 audit).

    The cloud replaces the stored metadata wholesale on every PUT (ADR-0032),
    so a payload collected while all Moonraker-backed providers were down
    would wipe the stored components/sensors/macros inventory and flip
    HasCamera/HasTimelapse/AgentVersion to empty until the next report.
    """

    @pytest.mark.asyncio
    async def test_report_once_skips_upload_when_no_components(self, reporter_config):
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )
        reporter._initialize_providers()

        # Simulate a Moonraker outage: every provider that talks to the
        # printer fails; only the local system provider succeeds.
        for provider in reporter._providers:
            if provider.name == "system":
                provider.detect = AsyncMock(
                    return_value={"system": {"agentVersion": "1.0.0"}}
                )
            else:
                provider.detect = AsyncMock(
                    side_effect=aiohttp.ClientError("unreachable")
                )

        reporter._upload_metadata = AsyncMock()

        with pytest.raises(RuntimeError, match="no components"):
            await reporter._report_once()

        reporter._upload_metadata.assert_not_called()

    @pytest.mark.asyncio
    async def test_report_once_uploads_when_components_present(self, reporter_config):
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )
        reporter._initialize_providers()

        for provider in reporter._providers:
            provider.detect = AsyncMock(return_value={})
        reporter._providers[1].detect = AsyncMock(
            return_value={"components": {"moonraker": {"version": "v0.9.2"}}}
        )

        reporter._upload_metadata = AsyncMock()

        await reporter._report_once()

        reporter._upload_metadata.assert_called_once()
        uploaded = reporter._upload_metadata.call_args[0][0]
        assert "moonraker" in uploaded["components"]


class TestPermanentUploadRejection:
    """401/403/404 are permanent: end the retry round instead of backing off forever.

    With the default max_retry_attempts=0 (infinite retries) a rejected
    credential or missing device would otherwise spin every retry interval
    until process restart, even though retrying can never succeed.
    """

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [401, 403, 404])
    async def test_upload_permanent_status_raises_rejected(self, reporter_config, status):
        """401/403/404 should raise MetadataUploadRejectedError."""
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        mock_session = AsyncMock()
        mock_resp = AsyncMock()
        mock_resp.status = status
        mock_context = AsyncMock()
        mock_context.__aenter__ = AsyncMock(return_value=mock_resp)
        mock_context.__aexit__ = AsyncMock(return_value=None)
        mock_session.put = MagicMock(return_value=mock_context)
        reporter._session = mock_session

        with pytest.raises(MetadataUploadRejectedError):
            await reporter._upload_metadata({"system": {}, "components": {}})

    @pytest.mark.asyncio
    async def test_upload_server_error_is_transient(self, reporter_config):
        """500 should raise a plain RuntimeError, not the permanent type."""
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        mock_session = AsyncMock()
        mock_resp = AsyncMock()
        mock_resp.status = 500
        mock_resp.text = AsyncMock(return_value="internal server error")
        mock_context = AsyncMock()
        mock_context.__aenter__ = AsyncMock(return_value=mock_resp)
        mock_context.__aexit__ = AsyncMock(return_value=None)
        mock_session.put = MagicMock(return_value=mock_context)
        reporter._session = mock_session

        with pytest.raises(RuntimeError) as exc_info:
            await reporter._upload_metadata({"system": {}, "components": {}})
        assert type(exc_info.value) is RuntimeError

    @pytest.mark.asyncio
    async def test_rejected_upload_ends_retry_round(self, reporter_config):
        """A rejected upload should be tried once per round, even with infinite retries."""
        reporter_config.max_retry_attempts = 0  # infinite — must not spin
        reporter_config.initial_retry_delay = 0.01

        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        call_count = 0

        async def rejected_report():
            nonlocal call_count
            call_count += 1
            raise MetadataUploadRejectedError("Authentication failed (401)")

        reporter._report_once = rejected_report

        await reporter._report_with_retry()

        assert call_count == 1
        assert reporter.last_report_success is False

    @pytest.mark.asyncio
    async def test_transient_failure_still_retries_with_backoff(self, reporter_config):
        """Server/network errors should still follow exponential backoff."""
        reporter_config.initial_retry_delay = 0.01
        reporter_config.max_retry_delay = 0.05
        reporter_config.max_retry_attempts = 3

        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        call_count = 0

        async def failing_report():
            nonlocal call_count
            call_count += 1
            raise RuntimeError("Upload failed with status 500")

        reporter._report_once = failing_report

        await reporter._report_with_retry()

        assert call_count == 3


class TestReportLoopSupervision:
    """An unexpected exception must not permanently kill the report task."""

    @pytest.mark.asyncio
    async def test_report_loop_recovers_after_unexpected_error(
        self, reporter_config, monkeypatch
    ):
        """Crash -> ERROR log -> backoff -> loop continues instead of dying."""
        from moonraker_owl.metadata import reporter as reporter_module

        errors: list[str] = []

        def _spy(msg: str, *args: object, **kwargs: object) -> None:
            errors.append(msg % args if args else msg)

        # Spy on the module logger instead of caplog (ambient logging state
        # differs across environments — see test_events.py overflow tests).
        monkeypatch.setattr(reporter_module.LOGGER, "error", _spy)

        reporter_config.initial_retry_delay = 0.05
        reporter_config.max_retry_delay = 0.1
        reporter_config.refresh_interval_seconds = 3600  # Long interval

        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        call_count = 0

        async def flaky_report():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise ValueError("unexpected boom")

        # Patch at the level the loop calls so the exception escapes the
        # retry logic (which swallows everything) and hits the supervisor.
        reporter._report_with_retry = flaky_report

        await reporter.start()
        # Wait until the loop is waiting for the runtime-ready signal
        await asyncio.sleep(0.1)
        reporter.force_report_now()
        await asyncio.sleep(0.3)

        # Crash was logged and the task is still alive
        assert any("Unexpected error in report loop" in m for m in errors)
        assert reporter.is_running

        # The loop restarted: a new force signal triggers another report
        reporter.force_report_now()
        await asyncio.sleep(0.3)
        assert call_count >= 2

        await reporter.stop()



class TestForceInterruptsBackoff:
    """force_report_now during a retry backoff must wake the retry early
    instead of being swallowed by the next cycle's force_event.clear()
    (2026-10 audit — metadata:system-refresh delayed up to max_retry_delay)."""

    @pytest.mark.asyncio
    async def test_force_report_interrupts_retry_backoff(self, reporter_config):
        reporter_config.initial_retry_delay = 30.0  # long enough to detect
        reporter = MetadataReporter(
            config=reporter_config,
            token_provider=make_token_provider(),
        )

        attempts = 0

        async def _flaky_report_once():
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise aiohttp.ClientError("transient boom")

        reporter._report_once = _flaky_report_once

        started = asyncio.get_running_loop().time()
        task = asyncio.create_task(reporter._report_with_retry())
        await asyncio.sleep(0.05)  # first attempt fails; backoff begins

        reporter._force_event.set()
        await asyncio.wait_for(task, timeout=5.0)
        elapsed = asyncio.get_running_loop().time() - started

        assert attempts == 2
        assert elapsed < 5.0  # did not wait out the 30s backoff


@pytest.mark.asyncio
async def test_moonraker_api_key_is_shared_with_all_providers(reporter_config):
    reporter_config.moonraker_api_key = "secret-key"
    reporter = MetadataReporter(reporter_config, make_token_provider())
    await reporter.start()
    try:
        assert reporter._provider_session is not None
        assert reporter._provider_session.headers["X-Api-Key"] == "secret-key"
        assert reporter._provider_session is not reporter._session
        moonraker_providers = [
            provider for provider in reporter._providers
            if not isinstance(provider, SystemInfoProvider)
        ]
        assert all(
            provider._session is reporter._provider_session
            for provider in moonraker_providers
        )
    finally:
        await reporter.stop()
