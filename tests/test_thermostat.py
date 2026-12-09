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
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from yolink_test_helpers import make_coordinator, make_device, make_device_id

from custom_components.yolocal import coordinator as coordinator_module
from custom_components.yolocal.api.device import Device
from custom_components.yolocal.api.mqtt import DeviceEvent
from custom_components.yolocal.climate import (
    YoLocalThermostat,
    _device_setpoint,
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
    assert entity.native_current_temperature == 21.5
    assert entity.current_humidity == 40
    assert entity.native_target_temperature is None
    assert entity.native_target_temperature_low == 20.0
    assert entity.native_target_temperature_high == 25.5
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

    assert entity.native_target_temperature == expected
    assert entity.native_target_temperature_low is None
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
    assert entity.native_current_temperature is None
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

    with pytest.raises(ServiceValidationError, match="auto mode"):
        asyncio.run(entity.async_set_temperature(temperature=22))
    assert calls == []


def test_single_temperature_rejected_when_off_with_a_clear_message() -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    calls = _record_writes(coordinator, _thermostat_state())

    with pytest.raises(ServiceValidationError, match="is off"):
        asyncio.run(entity.async_set_temperature(temperature=22, hvac_mode="off"))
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

    assert entity.native_current_temperature == 22.0
    assert entity.hvac_action == "heating"
    assert entity.native_target_temperature == 20.0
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
    assert entity.native_current_temperature == 18.8
    assert entity.current_humidity == 37
    assert entity.native_target_temperature == 19.5
    assert entity.fan_mode == "auto"
    assert entity.preset_mode == "none"


def test_replay_status_change_report_updates_mode_and_range() -> None:
    coordinator, _, entity = _replay_thermostat()

    coordinator._on_device_event(_captured_event("mqtt_0001.json"))

    assert entity.hvac_mode == "auto"
    assert entity.hvac_action == "idle"
    assert entity.native_target_temperature_low == 21
    assert entity.native_target_temperature_high == 24.5
    assert entity.available is True


def test_replay_get_state_report_applies_mode_change() -> None:
    coordinator, _, entity = _replay_thermostat()

    coordinator._on_device_event(_captured_event("mqtt_0006.json"))

    assert entity.hvac_mode == "cool"
    assert entity.native_target_temperature == 24.5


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



def _with_display_unit(entity: YoLocalThermostat, unit: str) -> None:
    entity.hass = SimpleNamespace(
        config=SimpleNamespace(units=SimpleNamespace(temperature_unit=unit))
    )


def test_step_is_whole_degrees_in_fahrenheit_and_half_in_celsius() -> None:
    _, _, entity = _make_thermostat()
    _with_display_unit(entity, "F")
    assert entity.target_temperature_step == 1.0

    _with_display_unit(entity, "C")
    assert entity.target_temperature_step == 0.5


def test_setpoints_round_to_half_degree_celsius() -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    calls = _record_writes(coordinator, _thermostat_state(mode="heat"))

    # 72 F arrives from Home Assistant as 22.22 C.
    asyncio.run(entity.async_set_temperature(temperature=(72 - 32) / 1.8))
    asyncio.run(entity.async_set_temperature(temperature=22.3))

    assert calls[0] == ("setState", {"lowTemp": 22.0})
    assert calls[2] == ("setState", {"lowTemp": 22.5})


def test_every_whole_fahrenheit_setpoint_reads_back_unchanged() -> None:
    """A whole-degree F choice must still show as that degree after rounding."""
    for fahrenheit in range(41, 96):
        stored = _device_setpoint((fahrenheit - 32) / 1.8)
        assert round(stored * 1.8 + 32) == fahrenheit


def test_old_home_assistant_reads_the_same_values_through_old_names(
    monkeypatch,
) -> None:
    """Before 2026.11, Home Assistant only reads the un-prefixed names."""
    import importlib

    from homeassistant.components import climate as ha_climate

    from custom_components.yolocal import climate as climate_module

    monkeypatch.delattr(ha_climate.ClimateEntity, "native_current_temperature")
    old = importlib.reload(climate_module)
    try:
        coordinator, device, _ = _make_thermostat()
        entity = old.YoLocalThermostat(coordinator, device)
        coordinator._states[device.device_id] = _thermostat_state(mode="heat")
        assert entity._attr_temperature_unit == "C"
        assert entity.current_temperature == 21.5
        assert entity.target_temperature == 20.0
    finally:
        monkeypatch.undo()
        importlib.reload(climate_module)


def test_busy_reply_is_retried_for_set_and_get(monkeypatch) -> None:
    """020104 means the thermostat rejected the request; retrying is safe."""
    from custom_components.yolocal.api.client import ApiError

    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    monkeypatch.setattr(coordinator_module, "DEVICE_BUSY_RETRY_DELAY", 0)
    calls: list[str] = []

    async def set_state(_device: Device, params: dict[str, object]):
        calls.append("setState")
        if calls.count("setState") == 1:
            raise ApiError("020104", "Device is busy, try again later.", "Thermostat.setState")
        return {}

    async def get_state(_device: Device):
        calls.append("getState")
        if calls.count("getState") == 1:
            raise ApiError("020104", "Device is busy, try again later.", "Thermostat.getState")
        return _thermostat_state(mode="heat", lowTemp=21.0)

    coordinator._client = SimpleNamespace(set_state=set_state, get_state=get_state)
    monkeypatch.setattr(coordinator_module, "THERMOSTAT_READBACK_DELAY", 0)
    asyncio.run(entity.async_set_temperature(temperature=21))

    # The confirming read is not retried in place; it is deferred.
    assert calls == ["setState", "setState", "getState"]
    readback = coordinator._thermostat_readbacks[device.device_id]
    asyncio.run(readback.coro)

    assert calls == ["setState", "setState", "getState", "getState"]
    assert entity.native_target_temperature == 21.0
    assert coordinator.get_state(device.device_id)["online"] is True


def test_persistent_busy_is_reported_without_marking_offline(monkeypatch) -> None:
    from custom_components.yolocal.api.client import ApiError

    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    monkeypatch.setattr(coordinator_module, "DEVICE_BUSY_RETRY_DELAY", 0)

    async def set_state(_device: Device, params: dict[str, object]):
        raise ApiError("020104", "Device is busy, try again later.", "Thermostat.setState")

    coordinator._client = SimpleNamespace(set_state=set_state)
    with pytest.raises(HomeAssistantError, match="Device is busy"):
        asyncio.run(entity.async_set_temperature(temperature=21))
    assert coordinator.get_state(device.device_id)["online"] is True


def _gated_client(coordinator, read_back: dict[str, object]):
    """Record setState calls; each one waits until the test releases it."""
    sent: list[dict[str, object]] = []
    in_flight = 0
    peak = 0
    gate = asyncio.Event()

    async def set_state(_device: Device, params: dict[str, object]):
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        sent.append(params)
        await gate.wait()
        in_flight -= 1
        return {}

    async def get_state(_device: Device):
        return read_back

    coordinator._client = SimpleNamespace(set_state=set_state, get_state=get_state)
    return sent, gate, lambda: peak


def test_rapid_setpoints_send_one_at_a_time_and_only_the_newest() -> None:
    """Clicking the setpoint up three times sends the first and the last only."""
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    sent, gate, peak = _gated_client(coordinator, _thermostat_state(mode="heat"))

    async def click_three_times() -> None:
        tasks = [
            asyncio.create_task(entity.async_set_temperature(temperature=value))
            for value in (20.5, 21.0, 21.5)
        ]
        for _ in range(5):
            await asyncio.sleep(0)
        gate.set()
        await asyncio.gather(*tasks)

    asyncio.run(click_three_times())

    assert sent == [{"lowTemp": 20.5}, {"lowTemp": 21.5}]
    assert peak() == 1


def test_queued_mode_and_fan_changes_are_all_sent_in_order() -> None:
    """Only setpoints are coalesced; other changes each still go out."""
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    sent, gate, peak = _gated_client(coordinator, _thermostat_state(mode="heat"))

    async def change_quickly() -> None:
        tasks = [
            asyncio.create_task(entity.async_set_hvac_mode("cool")),
            asyncio.create_task(entity.async_set_fan_mode("on")),
            asyncio.create_task(entity.async_set_temperature(temperature=24)),
        ]
        for _ in range(5):
            await asyncio.sleep(0)
        gate.set()
        await asyncio.gather(*tasks)

    asyncio.run(change_quickly())

    # The setpoint was queued while the thermostat reported heat, but it is
    # sent after the switch to cool, so it sets the cooling setpoint.
    assert sent == [{"mode": "cool"}, {"fan": "on"}, {"highTemp": 24.0}]
    assert peak() == 1


def test_unreachable_command_is_reported_as_a_readable_error(monkeypatch) -> None:
    """The traceback seen from rapid clicks becomes a Home Assistant error."""
    from custom_components.yolocal.api.client import ApiError

    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    monkeypatch.setattr(coordinator_module.asyncio, "sleep", _no_sleep)

    async def set_state(_device: Device, params: dict[str, object]):
        raise ApiError("000201", "Cannot connect to the device", "Thermostat.setState")

    coordinator._client = SimpleNamespace(set_state=set_state)
    with pytest.raises(HomeAssistantError, match="Cannot connect to the device"):
        asyncio.run(entity.async_set_temperature(temperature=21))


async def _no_sleep(_delay: float) -> None:
    return None


def test_busy_after_command_defers_once_without_warning(monkeypatch, caplog) -> None:
    """A thermostat still busy after a change is read back later, quietly."""
    from custom_components.yolocal.api.client import ApiError

    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    monkeypatch.setattr(coordinator_module, "DEVICE_BUSY_RETRY_DELAY", 0)
    monkeypatch.setattr(coordinator_module, "THERMOSTAT_READBACK_DELAY", 0)
    reads = 0

    async def set_state(_device: Device, params: dict[str, object]):
        return {}

    async def get_state(_device: Device):
        nonlocal reads
        reads += 1
        raise ApiError("020104", "Device is busy, try again later.", "Thermostat.getState")

    coordinator._client = SimpleNamespace(set_state=set_state, get_state=get_state)
    asyncio.run(entity.async_set_temperature(temperature=21))
    assert reads == 1

    readback = coordinator._thermostat_readbacks[device.device_id]
    asyncio.run(readback.coro)

    # The delayed read retries, but a still-busy device is not chased further.
    assert reads == 4
    assert coordinator._thermostat_readbacks[device.device_id] is readback
    assert "Failed to refresh state" not in caplog.text


def test_eco_preset_is_retried_while_thermostat_is_busy(monkeypatch) -> None:
    """setECO right after another change waits out a busy thermostat."""
    from custom_components.yolocal.api.client import ApiError

    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    monkeypatch.setattr(coordinator_module, "DEVICE_BUSY_RETRY_DELAY", 0)
    calls: list[str] = []

    async def call_method(_device: Device, method: str, params=None):
        calls.append(method)
        if calls.count(method) <= 2:
            raise ApiError("020104", "Device is busy, try again later.", "Thermostat.setECO")
        return {}

    async def get_state(_device: Device):
        calls.append("getState")
        return _thermostat_state(mode="heat")

    coordinator._client = SimpleNamespace(call_method=call_method, get_state=get_state)
    asyncio.run(entity.async_set_preset_mode("eco"))

    assert calls == ["setECO", "setECO", "setECO", "getState"]


def test_set_state_outlasts_a_thermostat_busy_for_several_seconds(monkeypatch) -> None:
    """Busy replies get their own retry budget, longer than the 000201 one."""
    from custom_components.yolocal.api.client import ApiError

    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    monkeypatch.setattr(coordinator_module, "DEVICE_BUSY_RETRY_DELAY", 0)
    sets = 0

    async def set_state(_device: Device, params: dict[str, object]):
        nonlocal sets
        sets += 1
        if sets <= coordinator_module.DEVICE_BUSY_MAX_RETRIES:
            raise ApiError("020104", "Device is busy, try again later.", "Thermostat.setState")
        return {}

    async def get_state(_device: Device):
        return _thermostat_state(mode="heat", lowTemp=21.0)

    coordinator._client = SimpleNamespace(set_state=set_state, get_state=get_state)
    asyncio.run(entity.async_set_temperature(temperature=21))

    assert sets == coordinator_module.DEVICE_BUSY_MAX_RETRIES + 1
    assert entity.native_target_temperature == 21.0


def test_queued_setpoint_is_superseded_only_for_the_same_key() -> None:
    """A newer heating setpoint drops only the older heating part of the queue."""
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="auto")
    sent, gate, peak = _gated_client(coordinator, _thermostat_state(mode="auto"))

    async def change_quickly() -> None:
        tasks = [
            asyncio.create_task(entity.async_set_fan_mode("on")),
            asyncio.create_task(
                entity.async_set_temperature(target_temp_low=20, target_temp_high=26)
            ),
            asyncio.create_task(entity.async_set_temperature(target_temp_low=21)),
        ]
        for _ in range(5):
            await asyncio.sleep(0)
        gate.set()
        await asyncio.gather(*tasks)

    asyncio.run(change_quickly())

    assert sent == [{"fan": "on"}, {"highTemp": 26.0}, {"lowTemp": 21.0}]
    assert peak() == 1


@pytest.mark.parametrize("previous", ["heat", "cool", "auto"])
def test_turn_on_returns_to_the_mode_used_before_off(previous: str) -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode=previous)
    assert entity.hvac_mode == previous
    coordinator._states[device.device_id] = _thermostat_state(mode="off")
    calls = _record_writes(coordinator, _thermostat_state(mode=previous))

    asyncio.run(entity.async_turn_on())

    assert calls[0] == ("setState", {"mode": previous})


def test_turn_on_falls_back_to_auto_when_never_seen_on() -> None:
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="off")
    calls = _record_writes(coordinator, _thermostat_state())

    asyncio.run(entity.async_turn_on())

    assert calls[0] == ("setState", {"mode": "auto"})


def test_echo_after_a_confirmed_command_needs_no_readback() -> None:
    """The command's own read already has the new state; the echo adds nothing."""
    coordinator, device, entity = _replay_thermostat()
    calls = _record_writes(coordinator, _captured_event("mqtt_0013.json").data)

    asyncio.run(entity.async_set_fan_mode("on"))
    coordinator._on_device_event(_captured_event("mqtt_0012.json", offset_ms=1))

    assert calls == [("setState", {"fan": "on"}), ("getState", None)]
    assert device.device_id not in coordinator._thermostat_readbacks
    assert entity.fan_mode == "on"


def test_confirmed_command_cancels_a_readback_its_echo_scheduled() -> None:
    """When the echo beats the command's read, that read cancels its readback."""
    coordinator, device, entity = _replay_thermostat()
    cancelled: list[bool] = []

    def track(coro, _name):
        coro.close()
        return SimpleNamespace(
            done=lambda: False, cancel=lambda: cancelled.append(True)
        )

    coordinator.hass.async_create_background_task = track
    coordinator._on_device_event(_captured_event("mqtt_0012.json"))
    assert device.device_id in coordinator._thermostat_readbacks

    _record_writes(coordinator, _captured_event("mqtt_0013.json").data)
    asyncio.run(entity.async_set_fan_mode("on"))

    assert cancelled == [True]
    assert device.device_id not in coordinator._thermostat_readbacks


def test_echo_from_another_source_is_still_read_back() -> None:
    """Without a recent confirmed command, an echo still gets its readback."""
    coordinator, device, _ = _replay_thermostat()
    coordinator._on_device_event(_captured_event("mqtt_0012.json"))

    assert device.device_id in coordinator._thermostat_readbacks
    for task in coordinator.hass._scheduled_coroutines:
        task.close()


def test_setpoint_queued_behind_a_mode_change_follows_the_new_mode() -> None:
    """Live case: heat queued, then 73 F, while the thermostat still read cool.

    The readback here keeps reporting cool, as a busy thermostat can, so the
    mode the entity just sent decides which setpoint the value goes to.
    """
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="cool")
    sent, gate, _ = _gated_client(coordinator, _thermostat_state(mode="cool"))

    async def change_quickly() -> None:
        tasks = [
            asyncio.create_task(entity.async_set_hvac_mode("heat")),
            asyncio.create_task(entity.async_set_temperature(temperature=22.8)),
        ]
        for _ in range(5):
            await asyncio.sleep(0)
        gate.set()
        await asyncio.gather(*tasks)

    asyncio.run(change_quickly())

    assert sent == [{"mode": "heat"}, {"lowTemp": 23.0}]


def test_setpoints_on_either_side_of_a_mode_change_are_both_sent() -> None:
    """A heating setpoint queued before a switch to cool is not superseded."""
    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    sent, gate, _ = _gated_client(coordinator, _thermostat_state(mode="heat"))

    async def change_quickly() -> None:
        tasks = [
            asyncio.create_task(entity.async_set_fan_mode("on")),
            asyncio.create_task(entity.async_set_temperature(temperature=21)),
            asyncio.create_task(entity.async_set_hvac_mode("cool")),
            asyncio.create_task(entity.async_set_temperature(temperature=24)),
        ]
        for _ in range(5):
            await asyncio.sleep(0)
        gate.set()
        await asyncio.gather(*tasks)

    asyncio.run(change_quickly())

    assert sent == [
        {"fan": "on"},
        {"lowTemp": 21.0},
        {"mode": "cool"},
        {"highTemp": 24.0},
    ]


def test_sent_mode_stops_counting_once_reported_or_expired(monkeypatch) -> None:
    """The reported mode decides again after it confirms the change or the TTL."""
    from custom_components.yolocal import climate as climate_module

    coordinator, device, entity = _make_thermostat()
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    now = [1000.0]
    monkeypatch.setattr(climate_module, "monotonic", lambda: now[0])

    entity._commanded_mode = ("cool", now[0])
    assert entity._effective_mode() == "cool"

    now[0] += climate_module.COMMANDED_MODE_TTL + 1
    assert entity._effective_mode() == "heat"
    assert entity._commanded_mode is None

    entity._commanded_mode = ("heat", now[0])
    coordinator._states[device.device_id] = _thermostat_state(mode="heat")
    assert entity._effective_mode() == "heat"
    assert entity._commanded_mode is None
