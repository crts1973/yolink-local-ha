"""YoLink Thermostat (YS4004-UC) climate entity.

Unit tests use small synthetic payloads with the captured field names; the
replay tests at the end feed captures/devices/Thermostat-1 through the
coordinator.
"""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from yolink_test_helpers import make_coordinator, make_device, make_device_id

from custom_components.yolocal import coordinator as coordinator_module
from custom_components.yolocal.api.device import Device
from custom_components.yolocal.api.mqtt import DeviceEvent
from custom_components.yolocal.climate import (
    YoLocalThermostat,
    build_climate_entities,
)
from custom_components.yolocal.const import PLATFORMS


def _thermostat_state(**overrides: object) -> dict[str, object]:
    state: dict[str, object] = {
        "temperature": 21.5,
        "humidity": 40,
        "lowTemp": 20.0,
        "highTemp": 25.5,
        "mode": "auto",
        "fan": "auto",
        "running": "idle",
    }
    state.update(overrides)
    return {"online": True, "state": state, "eco": {"mode": "off"}}


def _make_thermostat():
    coordinator = make_coordinator()
    device = make_device(
        device_id=make_device_id("thermostat"),
        device_type="Thermostat",
        model="YS4004-UC",
    )
    coordinator._devices[device.device_id] = device
    return coordinator, device, YoLocalThermostat(coordinator, device)


def _record_writes(coordinator, read_back: dict[str, object]):
    calls: list[tuple[str, object]] = []

    async def set_state(_device: Device, params: dict[str, object]):
        calls.append(("setState", params))
        return {}

    async def call_method(_device: Device, method: str, params=None):
        calls.append((method, params))
        return {}

    async def get_state(_device: Device):
        calls.append(("getState", None))
        return read_back

    coordinator._client = SimpleNamespace(
        set_state=set_state, call_method=call_method, get_state=get_state
    )
    return calls


def test_climate_platform_registered_and_only_for_thermostats() -> None:
    assert "climate" in PLATFORMS
    coordinator, device, _ = _make_thermostat()
    assert len(build_climate_entities(coordinator, device)) == 1
    outlet = make_device(device_type="Outlet")
    assert build_climate_entities(coordinator, outlet) == []


def test_auto_mode_reports_range_and_readings() -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(running="cool")

    assert entity.hvac_mode == "auto"
    assert entity.hvac_action == "cooling"
    assert entity.current_temperature == 21.5
    assert entity.current_humidity == 40
    assert entity.target_temperature is None
    assert entity.target_temperature_low == 20.0
    assert entity.target_temperature_high == 25.5
    assert entity.fan_mode == "auto"
    assert entity.preset_mode == "none"
    assert entity.supported_features & 2  # TARGET_TEMPERATURE_RANGE
    assert not entity.supported_features & 1


@pytest.mark.parametrize(
    ("mode", "expected"),
    [("heat", 20.0), ("cool", 25.5)],
)
def test_single_setpoint_follows_mode(mode: str, expected: float) -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode=mode)

    assert entity.target_temperature == expected
    assert entity.target_temperature_low is None
    assert entity.supported_features & 1  # TARGET_TEMPERATURE


def test_off_and_unknown_values() -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(
        mode="off", running="heat", fan="circulate"
    )
    assert entity.hvac_mode == "off"
    assert entity.hvac_action == "off"
    assert entity.fan_mode is None

    coordinator._states[device.device_id] = {}
    assert entity.hvac_mode is None
    assert entity.current_temperature is None
    assert entity.preset_mode is None


def test_eco_read_from_nested_or_top_level() -> None:
    coordinator, device, entity = _make_thermostat()
    state = _thermostat_state()
    state["eco"] = {"mode": "on"}
    coordinator._states[device.device_id] = state
    assert entity.preset_mode == "eco"

    state = _thermostat_state()
    state.pop("eco")
    state["state"]["eco"] = {"mode": "on"}
    coordinator._states[device.device_id] = state
    assert entity.preset_mode == "eco"


def test_set_hvac_mode_and_fan_send_set_state() -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state()
    calls = _record_writes(coordinator, _thermostat_state(mode="heat", fan="on"))

    asyncio.run(entity.async_set_hvac_mode("heat"))
    asyncio.run(entity.async_set_fan_mode("on"))

    assert calls == [
        ("setState", {"mode": "heat"}),
        ("getState", None),
        ("setState", {"fan": "on"}),
        ("getState", None),
    ]
    assert entity.hvac_mode == "heat"
    assert entity.fan_mode == "on"


def test_set_temperature_maps_to_low_and_high() -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state()
    calls = _record_writes(coordinator, _thermostat_state())

    asyncio.run(
        entity.async_set_temperature(target_temp_low=19.04, target_temp_high=26)
    )
    assert calls[0] == ("setState", {"lowTemp": 19.0, "highTemp": 26.0})

    coordinator._states[device.device_id] = _thermostat_state(mode="cool")
    calls.clear()
    asyncio.run(entity.async_set_temperature(temperature=24))
    assert calls[0] == ("setState", {"highTemp": 24.0})

    calls.clear()
    asyncio.run(entity.async_set_temperature(temperature=21, hvac_mode="heat"))
    assert calls[0] == ("setState", {"lowTemp": 21.0, "mode": "heat"})


def test_single_temperature_rejected_in_auto() -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state()
    calls = _record_writes(coordinator, _thermostat_state())

    with pytest.raises(ValueError):
        asyncio.run(entity.async_set_temperature(temperature=22))
    assert calls == []


def test_eco_preset_uses_set_eco_and_reads_back() -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state()
    read_back = _thermostat_state()
    read_back["eco"] = {"mode": "on"}
    calls = _record_writes(coordinator, read_back)

    asyncio.run(entity.async_set_preset_mode("eco"))

    assert calls == [("setECO", {"mode": "on"}), ("getState", None)]
    assert entity.preset_mode == "eco"


def test_mqtt_report_merges_into_thermostat_state() -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state()

    merged = coordinator._merge_device_state(
        device.device_id,
        {"state": {"temperature": 22.0, "running": "heat", "mode": "heat"}},
    )
    coordinator._states[device.device_id] = merged

    assert entity.current_temperature == 22.0
    assert entity.hvac_action == "heating"
    assert entity.target_temperature == 20.0
    assert entity.current_humidity == 40


THERMOSTAT_CAPTURES = (
    Path(__file__).resolve().parents[1] / "captures/devices/Thermostat-1"
)


def _capture(name: str) -> dict:
    return json.loads((THERMOSTAT_CAPTURES / name).read_text())


def _captured_http_data(name: str) -> dict:
    return _capture(name)["response"]["data"]


def _captured_event(name: str, offset_ms: int = 0) -> DeviceEvent:
    """Replay a captured report as if it just arrived, keeping its payload."""
    payload = dict(_capture(name)["mqtt_payload"])
    payload["time"] = int(time.time() * 1000) + offset_ms
    return DeviceEvent.from_payload(payload)


def _replay_thermostat():
    coordinator, device, entity = _make_thermostat()
    device.device_id = "Thermostat-1"
    coordinator._devices = {device.device_id: device}
    coordinator._states[device.device_id] = coordinator._normalize_http_state(
        _captured_http_data("http_initial.json"), device
    )
    return coordinator, device, entity


def test_replay_initial_get_state() -> None:
    _, _, entity = _replay_thermostat()

    assert entity.hvac_mode == "heat"
    assert entity.hvac_action == "heating"
    assert entity.current_temperature == 18.8
    assert entity.current_humidity == 37
    assert entity.target_temperature == 19.5
    assert entity.fan_mode == "auto"
    assert entity.preset_mode == "none"


def test_replay_status_change_report_updates_mode_and_range() -> None:
    coordinator, _, entity = _replay_thermostat()

    coordinator._on_device_event(_captured_event("mqtt_0001.json"))

    assert entity.hvac_mode == "auto"
    assert entity.hvac_action == "idle"
    assert entity.target_temperature_low == 21
    assert entity.target_temperature_high == 24.5
    assert entity.available is True


def test_replay_get_state_report_applies_mode_change() -> None:
    coordinator, _, entity = _replay_thermostat()

    coordinator._on_device_event(_captured_event("mqtt_0006.json"))

    assert entity.hvac_mode == "cool"
    assert entity.target_temperature == 24.5


def test_replay_stale_set_state_echo_is_read_back_not_applied(monkeypatch) -> None:
    """mqtt_0012 echoes fan "auto" after the fan was turned on."""
    coordinator, device, entity = _replay_thermostat()
    coordinator._on_device_event(_captured_event("mqtt_0013.json"))
    assert entity.fan_mode == "on"

    coordinator._on_device_event(_captured_event("mqtt_0012.json", offset_ms=1))

    assert entity.fan_mode == "on"
    readback = coordinator._thermostat_readbacks[device.device_id]
    reads: list[str] = []

    async def get_state(_device: Device):
        reads.append(_device.device_id)
        return _captured_event("mqtt_0013.json").data

    coordinator._client = SimpleNamespace(get_state=get_state)
    monkeypatch.setattr(coordinator_module, "THERMOSTAT_READBACK_DELAY", 0)
    asyncio.run(readback.coro)

    assert reads == [device.device_id]
    assert entity.fan_mode == "on"


def test_replay_set_state_echo_schedules_one_pending_readback() -> None:
    coordinator, device, _ = _replay_thermostat()

    coordinator._on_device_event(_captured_event("mqtt_0018.json"))
    first = coordinator._thermostat_readbacks[device.device_id]
    coordinator._on_device_event(_captured_event("mqtt_0005.json", offset_ms=5))

    assert coordinator._thermostat_readbacks[device.device_id] is not first
    for task in coordinator.hass._scheduled_coroutines:
        task.close()

