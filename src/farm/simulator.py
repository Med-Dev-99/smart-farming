"""Soil probes publishing over MQTT, driven by real weather.

On start each probe *backfills* the last N days at a 15-minute interval (devices buffer data while
offline and flush it when they reconnect), then reports live every `live_interval_s`.
Real devices misbehave, so does this one:

* dropouts   offline for 1-4 hours (nothing sent): the gateway must notice the gap;
* stuck      the moisture value freezes for 6-12 hours: caught downstream as a flat line;
* spikes     single absurd moisture jumps: flagged by the gateway, kept but marked suspect;
* malformed  broken JSON or impossible values: quarantined by the gateway.
"""

from __future__ import annotations

import json
import logging
import random
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from farm.farms import FIELDS, Field
from farm.soil import SoilState
from farm.weather import WeatherHour

log = logging.getLogger(__name__)


@dataclass
class Faults:
    # Device faults happen per unit of time, not per message: the same rate whether a probe reports
    # every 15 minutes (backfill) or every minute (live).
    dropouts_per_day: float = 0.4  # start of an offline period
    stuck_per_day: float = 0.05
    spike_rate: float = 0.002
    malformed_rate: float = 0.001


@dataclass
class Probe:
    spec: Field
    rng: random.Random
    faults: Faults
    soil: SoilState = field(init=False)
    offline_until: datetime | None = None
    stuck_until: datetime | None = None
    stuck_value: float | None = None
    battery_v: float = 3.9

    def __post_init__(self) -> None:
        self.soil = SoilState(self.spec, random.Random(self.rng.getrandbits(32)))

    def reading(self, ts: datetime, interval_s: int) -> bytes | None:
        """The payload this probe sends at `ts`, or None if it is offline."""
        r, f = self.rng, self.faults
        if self.offline_until and ts < self.offline_until:
            return None
        per_reading = interval_s / 86400
        if r.random() < f.dropouts_per_day * per_reading:
            self.offline_until = ts + timedelta(hours=r.uniform(1, 4))
            return None
        values = self.soil.readings()
        if self.stuck_until and ts < self.stuck_until:
            values["soil_moisture_pct"] = self.stuck_value
        elif r.random() < f.stuck_per_day * per_reading:
            self.stuck_until, self.stuck_value = ts + timedelta(hours=r.uniform(6, 12)), values["soil_moisture_pct"]
        if r.random() < f.spike_rate:
            values["soil_moisture_pct"] = round(min(values["soil_moisture_pct"] + r.uniform(15, 25), 59.0), 2)
        self.battery_v = max(self.battery_v - 0.00002 * interval_s / 60, 3.3)
        message = {
            "schema_version": 1,
            "device_id": self.spec.device_id,
            "farm_id": self.spec.farm_id,
            "field_id": self.spec.field_id,
            "ts": ts.isoformat().replace("+00:00", "Z"),
            "interval_s": interval_s,
            "readings": values,
            "battery_v": round(self.battery_v, 3),
            "rssi_dbm": int(r.gauss(-85, 6)),
        }
        if r.random() < f.malformed_rate:
            if r.random() < 0.5:
                return json.dumps(message).encode()[: r.randint(20, 80)]
            message["readings"]["ph"] = 14.2  # impossible value
        return json.dumps(message).encode()

    def topic(self) -> str:
        return f"souss/{self.spec.farm_id}/{self.spec.field_id}/{self.spec.device_id}/telemetry"


def build_probes(seed: int, faults: Faults | None = None) -> list[Probe]:
    rng = random.Random(seed)
    return [Probe(spec, random.Random(rng.getrandbits(64)), faults or Faults()) for spec in FIELDS]


def _weather_index(weather: list[WeatherHour]) -> dict[tuple[str, datetime], WeatherHour]:
    return {(w.farm_id, w.ts): w for w in weather}


def backfill(
    probes: list[Probe], weather: list[WeatherHour], start: datetime, end: datetime, interval_s: int = 900
) -> Iterator[tuple[str, bytes]]:
    """History from `start` to `end`: the soil steps hourly with real weather, probes report every interval."""
    index = _weather_index(weather)
    hour = start.replace(minute=0, second=0, microsecond=0)
    while hour < end:
        for probe in probes:
            w = index.get((probe.spec.farm_id, hour))
            if w:
                probe.soil.step_hour(hour.hour, w.temperature_c, w.precipitation_mm, w.et0_mm)
            for k in range(3600 // interval_s):
                ts = hour + timedelta(seconds=k * interval_s)
                if start <= ts < end:
                    payload = probe.reading(ts, interval_s)
                    if payload is not None:
                        yield probe.topic(), payload
        hour += timedelta(hours=1)


def live(
    publish: Callable[[str, bytes], None],
    probes: list[Probe],
    weather: list[WeatherHour],
    interval_s: int = 60,
    stop_after: int | None = None,
) -> None:
    """Real-time reporting; the soil model steps once per wall-clock hour."""
    index = _weather_index(weather)
    stepped_hour = None
    sent = 0
    while stop_after is None or sent < stop_after:
        tick = time.time()
        now = datetime.now(UTC).replace(microsecond=0)
        hour = now.replace(minute=0, second=0)
        if hour != stepped_hour:
            for probe in probes:
                w = index.get((probe.spec.farm_id, hour))
                if w:
                    probe.soil.step_hour(hour.hour, w.temperature_c, w.precipitation_mm, w.et0_mm)
            stepped_hour = hour
        for probe in probes:
            payload = probe.reading(now, interval_s)
            if payload is not None:
                publish(probe.topic(), payload)
                sent += 1
        time.sleep(max(0.0, interval_s - (time.time() - tick)))
