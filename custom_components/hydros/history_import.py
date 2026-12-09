"""One-time import of Hydros log history into Home Assistant statistics.

The ``hydros.import_history`` action reads each analog input's recorded
history from ``/api/v1/device/logs`` and writes it into the long-term
(hourly) statistics of the matching sensor entity, so graphs and
statistics cards show data from before the integration was installed.

Safety rules:
- ``dry_run`` (the default) only reports what would be imported.
- Only hours *before* the entity's earliest existing statistic are written,
  so history Home Assistant recorded itself is never overwritten.
- An entity needs statistics metadata first (Home Assistant creates it after
  the sensor has been recorded for about an hour); entities without it are
  skipped and reported, so the import can simply be run again later.
- The finest log resolution available wins: 10-minute detail where the
  ~33-day window covers it, then 2-hour (~93 days), then daily (~365 days).
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any

import voluptuous as vol

from homeassistant.components import persistent_notification
from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.statistics import (
    async_import_statistics,
    get_metadata,
    statistics_during_period,
)
from homeassistant.core import HomeAssistant, ServiceCall, ServiceResponse, SupportsResponse
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers import entity_registry as er
from homeassistant.util import dt as dt_util
from homeassistant.util.unit_conversion import TemperatureConverter

from pyhydros2 import HydrosAPIError

from .const import DOMAIN
from .coordinator import HydrosDevice, _parse_log_timestamp, describe_api_error

_LOGGER = logging.getLogger(__name__)

SERVICE_IMPORT_HISTORY = "import_history"
ATTR_DRY_RUN = "dry_run"
ATTR_DAYS = "days"

_DAY_MS = 24 * 60 * 60 * 1000
_HOUR_MS = 60 * 60 * 1000
# (resolution, retention days, days per request) -- finest first.
_RESOLUTIONS: tuple[tuple[str, int, int], ...] = (
    ("10m", 33, 7),
    ("2h", 93, 30),
    ("1d", 365, 90),
)
# Spread requests out; the history endpoint allows about 20 calls a minute.
_REQUEST_SPACING_SECONDS = 3.5

SERVICE_SCHEMA = vol.Schema(
    {
        vol.Optional(ATTR_DRY_RUN, default=True): cv.boolean,
        vol.Optional(ATTR_DAYS, default=365): vol.All(vol.Coerce(int), vol.Range(min=1, max=365)),
    }
)


def async_register_services(hass: HomeAssistant) -> None:
    """Register the import action once for the domain."""
    if hass.services.has_service(DOMAIN, SERVICE_IMPORT_HISTORY):
        return

    async def _handle(call: ServiceCall) -> ServiceResponse:
        return await async_import_history(
            hass, dry_run=call.data[ATTR_DRY_RUN], days=call.data[ATTR_DAYS]
        )

    hass.services.async_register(
        DOMAIN,
        SERVICE_IMPORT_HISTORY,
        _handle,
        schema=SERVICE_SCHEMA,
        supports_response=SupportsResponse.OPTIONAL,
    )


def _all_devices(hass: HomeAssistant) -> list[HydrosDevice]:
    devices: list[HydrosDevice] = []
    for entry_data in hass.data.get(DOMAIN, {}).values():
        devices.extend(entry_data.get("devices", {}).values())
    return devices


async def async_import_history(
    hass: HomeAssistant, *, dry_run: bool, days: int
) -> dict[str, Any]:
    devices = _all_devices(hass)
    if not devices:
        raise HomeAssistantError("No Hydros devices are loaded.")

    registry = er.async_get(hass)
    now_ms = int(dt_util.utcnow().timestamp() * 1000)
    oldest_ms = now_ms - days * _DAY_MS
    report: dict[str, Any] = {"dry_run": dry_run, "days": days, "entities": {}}

    for device in devices:
        names = [s.name for s in device.log_series if s.sensor_type == "analog"]
        targets: dict[str, str] = {}
        for name in names:
            entity_id = registry.async_get_entity_id(
                "sensor", DOMAIN, f"{device.device_id}-{name}"
            )
            if entity_id is not None:
                targets[name] = entity_id
        if not targets:
            continue

        buckets = await _fetch_hourly_buckets(device, list(targets), oldest_ms, now_ms)

        for name, entity_id in targets.items():
            result = await _import_entity(
                hass, entity_id, name, buckets.get(name, {}), dry_run=dry_run
            )
            report["entities"][entity_id] = result

    _notify(hass, report)
    return report


def _notify(hass: HomeAssistant, report: dict[str, Any]) -> None:
    """Post the summary as a persistent notification and log it, so it can be
    read even when the caller does not wait for the response."""
    title = "Hydros history import" + (" (dry run)" if report["dry_run"] else "")
    lines = ["| Sensor | Status | Hours | From | To | Oldest | Newest |", "|---|---|---|---|---|---|---|"]
    for entity_id, r in report["entities"].items():
        lines.append(
            f"| {entity_id} | {r.get('status')} | {r.get('hours_to_import', r.get('log_hours', ''))} "
            f"| {(r.get('import_from') or '')[:16]} | {(r.get('import_to') or '')[:16]} "
            f"| {r.get('oldest_mean', '')} | {r.get('newest_mean', '')} {r.get('unit') or ''} |"
        )
    message = "\n".join(lines)
    persistent_notification.async_create(
        hass, message, title=title, notification_id="hydros_import_history"
    )
    _LOGGER.warning("%s: %s", title, report)


async def _fetch_hourly_buckets(
    device: HydrosDevice, names: list[str], oldest_ms: int, now_ms: int
) -> dict[str, dict[int, list[float]]]:
    """Return ``{name: {hour_start_ms: [values]}}`` using the finest resolution per period.

    Every resolution is read across its whole retention window. Per input, a
    coarser resolution only fills time before the earliest point the finer
    ones produced -- so continuously logged inputs get 10-minute detail where
    it exists, and manual-test inputs that only appear in the daily log are
    still covered right up to today.
    """
    per_resolution: list[dict[str, list[tuple[int, float]]]] = []
    first_request = True
    for resolution, retention_days, chunk_days in _RESOLUTIONS:
        window_start = max(oldest_ms, now_ms - retention_days * _DAY_MS)
        found: dict[str, list[tuple[int, float]]] = defaultdict(list)
        chunk_end = now_ms
        while chunk_end > window_start:
            chunk_start = max(window_start, chunk_end - chunk_days * _DAY_MS)
            if not first_request:
                await asyncio.sleep(_REQUEST_SPACING_SECONDS)
            first_request = False
            try:
                result = await device.client.query_logs(
                    chunk_start, chunk_end, resolution=resolution, names=names
                )
            except HydrosAPIError as err:
                raise HomeAssistantError(
                    f"Reading {device.name} history ({resolution}) failed: "
                    f"{describe_api_error(err)}"
                ) from err
            for name, series in result.series.items():
                if name not in names:
                    continue
                for point in series.points:
                    if len(point) < 2:
                        continue
                    ts = _parse_log_timestamp(point[0])
                    value = point[1]
                    if ts is None or isinstance(value, bool) or not (chunk_start <= ts < chunk_end):
                        continue
                    try:
                        found[name].append((ts, float(value)))
                    except (TypeError, ValueError):
                        continue
            chunk_end = chunk_start
        per_resolution.append(found)

    buckets: dict[str, dict[int, list[float]]] = defaultdict(lambda: defaultdict(list))
    for name in names:
        covered_from = now_ms
        for found in per_resolution:
            kept = [(ts, v) for ts, v in found.get(name, []) if ts < covered_from]
            for ts, value in kept:
                buckets[name][ts - ts % _HOUR_MS].append(value)
            if kept:
                earliest = min(ts for ts, _ in kept)
                covered_from = earliest - earliest % _HOUR_MS
    return buckets


async def _import_entity(
    hass: HomeAssistant,
    entity_id: str,
    name: str,
    hours: dict[int, list[float]],
    *,
    dry_run: bool,
) -> dict[str, Any]:
    recorder = get_instance(hass)
    metadata = await recorder.async_add_executor_job(
        lambda: get_metadata(hass, statistic_ids={entity_id})
    )
    if entity_id not in metadata:
        return {
            "status": "skipped",
            "reason": "no statistics yet; run again after the sensor has been recorded for an hour",
            "log_hours": len(hours),
        }
    meta = metadata[entity_id][1]

    existing = await recorder.async_add_executor_job(
        lambda: statistics_during_period(
            hass,
            datetime(2000, 1, 1, tzinfo=timezone.utc),
            None,
            {entity_id},
            "hour",
            None,
            {"mean"},
        )
    )
    rows = existing.get(entity_id) or []
    cutoff_ms: int | None = None
    if rows:
        first = rows[0]["start"]
        cutoff_ms = int(first * 1000) if isinstance(first, (int, float)) else int(
            first.timestamp() * 1000
        )

    convert = _converter(hass, entity_id, meta.get("unit_of_measurement"))

    statistics = []
    for hour_ms in sorted(hours):
        if cutoff_ms is not None and hour_ms >= cutoff_ms:
            continue
        values = [convert(v) for v in hours[hour_ms]]
        statistics.append(
            {
                "start": datetime.fromtimestamp(hour_ms / 1000, tz=timezone.utc),
                "mean": sum(values) / len(values),
                "min": min(values),
                "max": max(values),
            }
        )

    result: dict[str, Any] = {
        "status": "preview" if dry_run else "imported",
        "hydros_input": name,
        "unit": meta.get("unit_of_measurement"),
        "hours_to_import": len(statistics),
        "existing_statistics_start": (
            datetime.fromtimestamp(cutoff_ms / 1000, tz=timezone.utc).isoformat()
            if cutoff_ms is not None
            else None
        ),
    }
    if statistics:
        result["import_from"] = statistics[0]["start"].isoformat()
        result["import_to"] = statistics[-1]["start"].isoformat()
        result["oldest_mean"] = round(statistics[0]["mean"], 3)
        result["newest_mean"] = round(statistics[-1]["mean"], 3)
    state = hass.states.get(entity_id)
    if state is not None:
        result["current_state"] = state.state

    if not dry_run and statistics:
        async_import_statistics(hass, meta, statistics)
        _LOGGER.info("Imported %s hourly statistics into %s", len(statistics), entity_id)
    return result


def _converter(hass: HomeAssistant, entity_id: str, stats_unit: str | None):
    """Hydros logs temperatures in Celsius; convert when statistics use another unit."""
    state = hass.states.get(entity_id)
    device_class = state.attributes.get("device_class") if state else None
    if device_class == "temperature" and stats_unit and stats_unit != "°C":
        return lambda value: TemperatureConverter.convert(value, "°C", stats_unit)
    return lambda value: value
