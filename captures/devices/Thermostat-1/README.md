# Thermostat-1 (YS4004-UC)

YoLink thermostat, firmware `0411`, captured through the YoLink Local Hub API
with `tests/capture_yolink_payloads.py --duration 300`. Changes were made from
the YoLink app while the script listened. `tz` was replaced with `0`; every
identifier is an alias or `REDACTED`.

Files, in capture order:

| File | What it shows |
| --- | --- |
| `device_list.json` | `Home.getDeviceList` entry: type `Thermostat` |
| `http_initial.json` | Baseline `Thermostat.getState`: mode `heat`, running `heat`, `eco` beside `state`, `properties.coolLimit`/`heatLimit` 5/35 |
| `mqtt_0001.json` | `Thermostat.StatusChange` report after mode heat → auto and heating setpoint 19.5 → 21 |
| `mqtt_0005.json` | `Thermostat.setState` echo for auto → cool. It still reports mode `auto` |
| `http_after_mqtt_0005.json` | `getState` sent right after that echo fails with `020104` "Device is busy" |
| `mqtt_0006.json` | `Thermostat.getState` report shortly after: mode `cool` |
| `mqtt_0012.json` | `Thermostat.setState` echo for fan auto → on. It still reports fan `auto` |
| `mqtt_0013.json` | `Thermostat.getState` report: fan `on` |
| `mqtt_0018.json` | `Thermostat.setState` echo for heating setpoint 21 → 20. This one already reports `lowTemp` 20 |
| `mqtt_0019.json` | `Thermostat.getState` report: `lowTemp` 20 |
| `mqtt_0027.json` | `Thermostat.getState` report with schedule `sche: run` (otherwise `hold`) |

Observations:

- Temperatures are Celsius regardless of the display unit (`tempMode: f`).
- `setState` echoes are not reliable: some carry the state from before the
  change. The integration reads the thermostat back about 1.5 s later instead
  of applying them. `getState` reports were always current.
- The hub publishes a `Thermostat.getState` report for every `getState` call,
  including the integration's own polls.
- `sensor1`/`sensor2` report `-437` when no remote sensor is paired.
- Not exercised: `running: cool`, eco mode on (`setECO`), and writes sent
  through the Local API rather than the YoLink app.
