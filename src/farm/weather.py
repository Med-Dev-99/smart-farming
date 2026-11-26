"""Real weather for the farm locations from Open-Meteo (free, no API key).

Hourly temperature, humidity, precipitation and FAO-56 reference evapotranspiration (ET0) for the
past days and the coming week. The same data drives the soil simulation and the water balance,
so sensors and weather tell one consistent story.
"""

from __future__ import annotations

import json
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime

from farm.farms import FARMS, Farm

API = "https://api.open-meteo.com/v1/forecast"
HOURLY = ["temperature_2m", "relative_humidity_2m", "precipitation", "et0_fao_evapotranspiration"]


@dataclass(frozen=True)
class WeatherHour:
    farm_id: str
    ts: datetime
    temperature_c: float
    humidity_pct: float
    precipitation_mm: float
    et0_mm: float
    is_forecast: bool


def fetch(farm: Farm, past_days: int = 92, forecast_days: int = 7, retries: int = 3) -> list[WeatherHour]:
    query = urllib.parse.urlencode(
        {
            "latitude": farm.latitude,
            "longitude": farm.longitude,
            "hourly": ",".join(HOURLY),
            "past_days": past_days,
            "forecast_days": forecast_days,
            "timezone": "UTC",
        }
    )
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(f"{API}?{query}", timeout=30) as response:
                data = json.load(response)["hourly"]
            break
        except OSError:
            if attempt == retries - 1:
                raise
            time.sleep(2**attempt)
    now = datetime.now(UTC)
    hours = []
    for i, stamp in enumerate(data["time"]):
        ts = datetime.fromisoformat(stamp).replace(tzinfo=UTC)
        values = [data[k][i] for k in HOURLY]
        if any(v is None for v in values):
            continue
        hours.append(WeatherHour(farm.farm_id, ts, *values, is_forecast=ts > now))
    return hours


def fetch_all(past_days: int = 92, forecast_days: int = 7) -> list[WeatherHour]:
    return [hour for farm in FARMS for hour in fetch(farm, past_days, forecast_days)]
