"""End-to-end check against a running stack (`make up`, then `make e2e`).

Waits until the backfill landed, Dagster built the marts and the live feed flows, then prints
what each layer produced.
"""

from __future__ import annotations

import json
import os
import sys
import time

import psycopg

DSN = os.environ.get("FARM_DSN", "postgresql://farm:farm@localhost:5433/farm")
TIMEOUT_S = int(os.environ.get("E2E_TIMEOUT", "900"))

CHECKS = {
    "readings": "SELECT count(*) FROM raw.sensor_readings",
    "live_readings_last_10_min": "SELECT count(*) FROM raw.sensor_readings WHERE ts > now() - interval '10 minutes'",
    "quarantined": "SELECT count(*) FROM raw.quarantine",
    "gaps_recorded": "SELECT count(*) FROM raw.device_gaps",
    "imputed": "SELECT count(*) FROM raw.sensor_readings WHERE imputed",
    "weather_hours": "SELECT count(*) FROM raw.weather_hourly",
    "fields_with_advice": "SELECT count(*) FROM analytics.mart_irrigation_advice WHERE moisture_pct IS NOT NULL",
    "crop_recommendations": "SELECT count(*) FROM analytics.field_crop_recommendations",
    "field_days": "SELECT count(*) FROM analytics.fct_field_daily",
}


def snapshot() -> dict:
    with psycopg.connect(DSN) as con:
        return {name: con.execute(sql).fetchone()[0] for name, sql in CHECKS.items()}


def ready(s: dict) -> bool:
    return (
        s["readings"] > 20000
        and s["live_readings_last_10_min"] > 0
        and s["weather_hours"] > 0
        and s["fields_with_advice"] == 8
        and s["crop_recommendations"] == 24
    )


def main() -> int:
    deadline = time.monotonic() + TIMEOUT_S
    s: dict = {}
    while time.monotonic() < deadline:
        try:
            s = snapshot()
            if ready(s):
                break
        except Exception as error:  # tables not created yet
            s = {"waiting_for": str(error)[:120]}
        print(json.dumps(s), flush=True)
        time.sleep(15)
    else:
        print("end-to-end check timed out", file=sys.stderr)
        return 1
    print("\nall layers verified:", json.dumps(s))
    return 0


if __name__ == "__main__":
    sys.exit(main())
