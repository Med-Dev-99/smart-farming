"""Load a small, realistic dataset for CI: two days of probe readings through the real gateway
logic (validation, gap filling, quarantine) and real weather, without MQTT."""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

import psycopg

from farm.gateway import Gateway, write
from farm.loaders import upsert_weather
from farm.simulator import backfill, build_probes
from farm.weather import fetch_all

DSN = os.environ.get("FARM_DSN", "postgresql://farm:farm@localhost:5432/farm")

weather = fetch_all(past_days=92, forecast_days=7)
upsert_weather(DSN, weather)
gateway = Gateway()
now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
for topic, payload in backfill(build_probes(11), weather, now - timedelta(days=2), now):
    gateway.handle(topic, payload)
write(DSN, *gateway.drain())
with psycopg.connect(DSN, autocommit=True) as con:
    con.execute("CALL refresh_continuous_aggregate('raw.sensor_hourly', NULL, NULL)")
print({"weather_hours": len(weather), **gateway.stats})
