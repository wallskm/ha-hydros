"""Diagnostics: what the Hydros log and state documents report for each device.

No keys or tokens are included -- only input names, types and timestamps.
"""

from __future__ import annotations

from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util

from pyhydros2 import HydrosAPIError

from .const import DOMAIN
from .coordinator import describe_api_error

_DAY_MS = 24 * 60 * 60 * 1000


async def async_get_config_entry_diagnostics(
    hass: HomeAssistant, entry: ConfigEntry
) -> dict[str, Any]:
    devices = hass.data.get(DOMAIN, {}).get(entry.entry_id, {}).get("devices", {})
    now_ms = int(dt_util.utcnow().timestamp() * 1000)
    out: dict[str, Any] = {}
    for device in devices.values():
        info: dict[str, Any] = {
            "log_series_in_use": [
                {"name": s.name, "type": s.type, "sensor_type": s.sensor_type,
                 "last_seen": s.last_seen}
                for s in device.log_series
            ],
            "sampled_names": (
                device.sampled_coordinator.names if device.sampled_coordinator else None
            ),
        }
        state = device.state_coordinator.data
        inputs = getattr(state, "inputs", {}) or {}
        info["state_inputs"] = {
            name: sorted(payload.keys()) if isinstance(payload, dict) else type(payload).__name__
            for name, payload in inputs.items()
        }
        discovery: dict[str, Any] = {}
        for resolution, days in (("10m", 30), ("2h", 90), ("1d", 365), ("events", 90)):
            try:
                result = await device.client.discover_log_series(
                    start=now_ms - days * _DAY_MS, end=now_ms, resolution=resolution
                )
                discovery[f"{resolution}_{days}d"] = [
                    {"name": s.name, "type": s.type, "sensor_type": s.sensor_type,
                     "last_seen": s.last_seen}
                    for s in result.series
                ]
            except HydrosAPIError as err:
                discovery[f"{resolution}_{days}d"] = f"error: {describe_api_error(err)}"
        info["discovery"] = discovery
        out[device.name] = info
    return out
