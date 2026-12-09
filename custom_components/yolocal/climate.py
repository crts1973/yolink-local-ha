"""Climate platform for YoLink Local integration (YoLink thermostats).

Field names and commands follow YoLink's open API for ``Thermostat`` devices
(for example the YS4004-UC): ``setState`` takes ``mode``, ``fan``, ``lowTemp``
and ``highTemp``; ``setECO`` takes ``mode`` ``on``/``off``. Temperatures are in
Celsius. ``lowTemp`` is the heating setpoint and ``highTemp`` the cooling
setpoint.
"""

from __future__ import annotations

import asyncio
from time import monotonic
from typing import Any, ClassVar

import aiohttp
from homeassistant.components.climate import (
    ATTR_TARGET_TEMP_HIGH,
    ATTR_TARGET_TEMP_LOW,
    FAN_AUTO,
    FAN_ON,
    PRESET_ECO,
    PRESET_NONE,
    ClimateEntity,
    ClimateEntityFeature,
    HVACAction,
    HVACMode,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import ATTR_TEMPERATURE, UnitOfTemperature
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .api import ApiError
from .const import THERMOSTAT_DEVICE_TYPES
from .coordinator import YoLocalCoordinator
from .entity import YoLocalEntity, async_setup_device_entities

YOLINK_TO_HVAC_MODE = {
    "off": HVACMode.OFF,
    "heat": HVACMode.HEAT,
    "cool": HVACMode.COOL,
    "auto": HVACMode.AUTO,
}
HVAC_MODE_TO_YOLINK = {mode: value for value, mode in YOLINK_TO_HVAC_MODE.items()}

YOLINK_TO_HVAC_ACTION = {
    "heat": HVACAction.HEATING,
    "cool": HVACAction.COOLING,
    "idle": HVACAction.IDLE,
}

# Queue placeholder for a single setpoint whose key (lowTemp or highTemp)
# depends on the mode in force when the command is sent, not when it is queued.
ACTIVE_SETPOINT = "activeSetpoint"
# How long a mode this entity sent is trusted over the reported mode, which can
# lag while the thermostat is busy applying it.
COMMANDED_MODE_TTL = 30.0

BASE_FEATURES = (
    ClimateEntityFeature.FAN_MODE
    | ClimateEntityFeature.PRESET_MODE
    | ClimateEntityFeature.TURN_ON
    | ClimateEntityFeature.TURN_OFF
)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up YoLink climate entities from a config entry."""
    await async_setup_device_entities(
        hass, entry, async_add_entities, build_climate_entities
    )


def build_climate_entities(
    coordinator: YoLocalCoordinator, device
) -> list[YoLocalThermostat]:
    """Build a climate entity for YoLink thermostats."""
    if device.device_type not in THERMOSTAT_DEVICE_TYPES:
        return []
    return [YoLocalThermostat(coordinator, device)]


def _device_setpoint(value: Any) -> float:
    """Round a Celsius setpoint to the 0.5 degree steps the thermostat stores.

    Every captured setpoint is a multiple of 0.5, including ones chosen in
    Fahrenheit in the YoLink app (67 F was stored as 19.5 C).
    """
    return round(float(value) * 2) / 2


def _as_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


class YoLocalThermostat(YoLocalEntity, ClimateEntity):
    """Climate entity for a YoLink thermostat."""

    _attr_name = None  # Use device name
    _attr_native_temperature_unit = UnitOfTemperature.CELSIUS
    _attr_hvac_modes: ClassVar[list[HVACMode]] = list(YOLINK_TO_HVAC_MODE.values())
    _attr_fan_modes: ClassVar[list[str]] = [FAN_AUTO, FAN_ON]
    _attr_preset_modes: ClassVar[list[str]] = [PRESET_NONE, PRESET_ECO]
    _attr_min_temp = 5
    _attr_max_temp = 35
    _enable_turn_on_off_backwards_compatibility = False

    def __init__(self, coordinator: YoLocalCoordinator, device) -> None:
        """Initialize the thermostat with a per-device command queue."""
        super().__init__(coordinator, device)
        # The thermostat answers a command sent while it is applying another
        # with 000201 or 020104, so commands go out one at a time.
        self._command_lock = asyncio.Lock()
        self._setpoint_request = 0
        # The newest queued request for each setpoint key (lowTemp, highTemp).
        self._newest_setpoint: dict[str, int] = {}
        # Bumped for each queued mode change; setpoints queued on either side
        # of one never supersede each other.
        self._mode_epoch = 0
        # The last mode this entity sent and when (monotonic seconds).
        self._commanded_mode: tuple[str, float] | None = None
        # The mode to return to on turn_on; auto until one has been seen.
        self._last_active_mode = HVACMode.AUTO

    async def _async_send(
        self,
        params: dict[str, Any],
        *,
        method: str | None = None,
        setpoint: bool = False,
    ) -> None:
        """Send one command at a time, dropping setpoints already superseded.

        Clicking a setpoint up several times queues one request per click; only
        the newest still waiting is worth sending. A setpoint is superseded only
        by a newer request for the same key, so a queued heating change is not
        lost to a later cooling change.
        """
        if "mode" in params and method is None:
            self._mode_epoch += 1
        if setpoint:
            self._setpoint_request += 1
            request = self._setpoint_request
            epoch = self._mode_epoch
            for key in params:
                self._newest_setpoint[f"{key}@{epoch}"] = request
        async with self._command_lock:
            if setpoint:
                params = {
                    key: value
                    for key, value in params.items()
                    if self._newest_setpoint.get(f"{key}@{epoch}") == request
                }
                if not params:
                    return
            if ACTIVE_SETPOINT in params:
                params = dict(params)
                value = params.pop(ACTIVE_SETPOINT)
                params[self._active_setpoint_key(self._effective_mode())] = value
            try:
                if method is None:
                    await self.coordinator.async_send_command(
                        self._device.device_id, params
                    )
                    if "mode" in params:
                        self._commanded_mode = (params["mode"], monotonic())
                else:
                    await self.coordinator.async_call_method(
                        self._device.device_id, method, params
                    )
            except ApiError as err:
                raise HomeAssistantError(
                    f"{self._device.name} did not accept the change: {err.desc} "
                    f"({err.code})"
                ) from err
            except (TimeoutError, aiohttp.ClientConnectionError) as err:
                raise HomeAssistantError(
                    f"Could not reach the YoLink hub to change {self._device.name}"
                ) from err

    def _effective_mode(self) -> Any:
        """Return the mode a setpoint applies to right now.

        A mode this entity just sent wins over the reported one, which can
        still show the old mode while the thermostat is busy applying it.
        """
        reported = self._yolink_mode
        if self._commanded_mode is not None:
            mode, sent_at = self._commanded_mode
            if mode == reported or monotonic() - sent_at > COMMANDED_MODE_TTL:
                self._commanded_mode = None
            else:
                return mode
        return reported

    def _active_setpoint_key(self, mode: Any) -> str:
        """Return the setpoint a single target temperature sets in this mode."""
        if mode == "cool":
            return "highTemp"
        if mode == "heat":
            return "lowTemp"
        if mode == "off":
            raise ServiceValidationError(
                f"{self._device.name} is off; choose heat or cool to set "
                "a target temperature"
            )
        raise ServiceValidationError(
            "Set a low and high target temperature in auto mode"
        )

    @property
    def target_temperature_step(self) -> float:
        """Offer whole degrees in Fahrenheit and the device's 0.5 in Celsius.

        Home Assistant applies this step in the user's display unit, and shows
        Fahrenheit setpoints as whole degrees, so a 0.5 F step looks broken.
        """
        hass = getattr(self, "hass", None)
        unit = getattr(getattr(getattr(hass, "config", None), "units", None),
                       "temperature_unit", None)
        if unit == UnitOfTemperature.FAHRENHEIT:
            return 1.0
        return 0.5

    @property
    def _yolink_mode(self) -> Any:
        return self.state_value("mode")

    @property
    def hvac_mode(self) -> HVACMode | None:
        """Return the current HVAC mode, remembering the last one that was on."""
        return self._remember_active_mode()

    def _remember_active_mode(self) -> HVACMode | None:
        """Return the current mode and keep the last non-off one for turn_on."""
        mode = YOLINK_TO_HVAC_MODE.get(self._yolink_mode)
        if mode is not None and mode != HVACMode.OFF:
            self._last_active_mode = mode
        return mode

    @property
    def hvac_action(self) -> HVACAction | None:
        """Return what the equipment is doing right now."""
        if self.hvac_mode == HVACMode.OFF:
            return HVACAction.OFF
        return YOLINK_TO_HVAC_ACTION.get(self.state_value("running"))

    @property
    def supported_features(self) -> int:
        """Offer a single setpoint in heat/cool and a range in auto."""
        mode = self.hvac_mode
        if mode == HVACMode.AUTO:
            return BASE_FEATURES | ClimateEntityFeature.TARGET_TEMPERATURE_RANGE
        if mode in (HVACMode.HEAT, HVACMode.COOL):
            return BASE_FEATURES | ClimateEntityFeature.TARGET_TEMPERATURE
        return BASE_FEATURES

    @property
    def native_current_temperature(self) -> float | None:
        """Return the measured temperature."""
        return _as_float(self.state_value("temperature"))

    @property
    def current_humidity(self) -> float | None:
        """Return the measured humidity."""
        return _as_float(self.state_value("humidity"))

    @property
    def native_target_temperature(self) -> float | None:
        """Return the active setpoint in heat or cool mode."""
        mode = self.hvac_mode
        if mode == HVACMode.HEAT:
            return _as_float(self.state_value("lowTemp"))
        if mode == HVACMode.COOL:
            return _as_float(self.state_value("highTemp"))
        return None

    @property
    def native_target_temperature_low(self) -> float | None:
        """Return the heating setpoint in auto mode."""
        if self.hvac_mode != HVACMode.AUTO:
            return None
        return _as_float(self.state_value("lowTemp"))

    @property
    def native_target_temperature_high(self) -> float | None:
        """Return the cooling setpoint in auto mode."""
        if self.hvac_mode != HVACMode.AUTO:
            return None
        return _as_float(self.state_value("highTemp"))

    @property
    def fan_mode(self) -> str | None:
        """Return the fan setting."""
        fan = self.state_value("fan")
        return fan if fan in self._attr_fan_modes else None

    @property
    def _eco_mode(self) -> Any:
        eco = self.state_value("eco", fallback=True)
        if isinstance(eco, dict):
            return eco.get("mode")
        return None

    @property
    def preset_mode(self) -> str | None:
        """Return eco when the thermostat reports eco mode on."""
        eco = self._eco_mode
        if eco == "on":
            return PRESET_ECO
        if eco == "off":
            return PRESET_NONE
        return None

    async def async_set_hvac_mode(self, hvac_mode: HVACMode) -> None:
        """Set the HVAC mode."""
        value = HVAC_MODE_TO_YOLINK.get(hvac_mode)
        if value is None:
            raise ServiceValidationError(f"Unsupported HVAC mode: {hvac_mode}")
        await self._async_send({"mode": value})

    async def async_turn_on(self) -> None:
        """Turn the thermostat back on in the mode it had before it was off.

        Falls back to auto when no other mode has been seen since startup.
        """
        self._remember_active_mode()
        await self.async_set_hvac_mode(self._last_active_mode)

    async def async_turn_off(self) -> None:
        """Turn the thermostat off."""
        await self.async_set_hvac_mode(HVACMode.OFF)

    async def async_set_fan_mode(self, fan_mode: str) -> None:
        """Set the fan mode."""
        if fan_mode not in self._attr_fan_modes:
            raise ServiceValidationError(f"Unsupported fan mode: {fan_mode}")
        await self._async_send({"fan": fan_mode})

    async def async_set_preset_mode(self, preset_mode: str) -> None:
        """Turn eco mode on or off."""
        if preset_mode not in self._attr_preset_modes:
            raise ServiceValidationError(f"Unsupported preset: {preset_mode}")
        await self._async_send(
            {"mode": "on" if preset_mode == PRESET_ECO else "off"}, method="setECO"
        )

    async def async_set_temperature(self, **kwargs: Any) -> None:
        """Set the heating and/or cooling setpoint."""
        params: dict[str, Any] = {}
        low = kwargs.get(ATTR_TARGET_TEMP_LOW)
        high = kwargs.get(ATTR_TARGET_TEMP_HIGH)
        single = kwargs.get(ATTR_TEMPERATURE)
        if low is not None:
            params["lowTemp"] = _device_setpoint(low)
        if high is not None:
            params["highTemp"] = _device_setpoint(high)
        if single is not None:
            requested = HVAC_MODE_TO_YOLINK.get(kwargs.get("hvac_mode"))
            if requested is not None:
                params[self._active_setpoint_key(requested)] = _device_setpoint(single)
            else:
                # Fail fast on an obviously wrong mode, but pick the key when
                # the command is sent: a mode change queued ahead of it may
                # not have been applied yet.
                self._active_setpoint_key(self._effective_mode())
                params[ACTIVE_SETPOINT] = _device_setpoint(single)
        if "hvac_mode" in kwargs and kwargs["hvac_mode"] is not None:
            value = HVAC_MODE_TO_YOLINK.get(kwargs["hvac_mode"])
            if value is not None:
                params["mode"] = value
        if not params:
            return
        await self._async_send(params, setpoint="mode" not in params)


# Home Assistant 2026.11 renamed the climate temperature members with a native_
# prefix and warns about the old names. Older releases only read the old names,
# so serve them the same values there.
if not hasattr(ClimateEntity, "native_current_temperature"):
    YoLocalThermostat._attr_temperature_unit = UnitOfTemperature.CELSIUS
    for _name in (
        "current_temperature",
        "target_temperature",
        "target_temperature_low",
        "target_temperature_high",
    ):
        setattr(YoLocalThermostat, _name, getattr(YoLocalThermostat, f"native_{_name}"))
