"""Idempotent loads into the raw layer (used by Dagster assets and the CLI)."""

from __future__ import annotations

import psycopg

from farm.weather import WeatherHour


def upsert_weather(dsn: str, hours: list[WeatherHour]) -> int:
    """Insert or refresh hourly weather; a forecast hour is overwritten when it becomes observed."""
    with psycopg.connect(dsn) as con, con.transaction():
        con.cursor().executemany(
            """INSERT INTO raw.weather_hourly (farm_id, ts, temperature_c, humidity_pct, precipitation_mm, et0_mm, is_forecast)
               VALUES (%s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (farm_id, ts) DO UPDATE SET temperature_c = EXCLUDED.temperature_c,
                   humidity_pct = EXCLUDED.humidity_pct, precipitation_mm = EXCLUDED.precipitation_mm,
                   et0_mm = EXCLUDED.et0_mm, is_forecast = EXCLUDED.is_forecast, loaded_at = now()""",
            [(h.farm_id, h.ts, h.temperature_c, h.humidity_pct, h.precipitation_mm, h.et0_mm, h.is_forecast) for h in hours],
        )
    return len(hours)
