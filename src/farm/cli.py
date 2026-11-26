"""Command line entry point: `farm <command>`."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

DSN = os.environ.get("FARM_DSN", "postgresql://farm:farm@localhost:5432/farm")
MQTT_HOST = os.environ.get("MQTT_HOST", "localhost")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))


def _simulate(args: argparse.Namespace) -> int:
    import paho.mqtt.client as mqtt

    from farm.simulator import backfill, build_probes, live
    from farm.weather import fetch_all

    weather = fetch_all(past_days=max(args.backfill_days + 2, 35), forecast_days=7)
    logging.info("loaded %d hours of real weather for the farms", len(weather))
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="probe-fleet")
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()

    def publish(topic: str, payload: bytes) -> None:
        client.publish(topic, payload, qos=1).wait_for_publish(timeout=10)

    probes = build_probes(args.seed)
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    sent = 0
    for topic, payload in backfill(probes, weather, now - timedelta(days=args.backfill_days), now):
        publish(topic, payload)
        sent += 1
    logging.info("backfilled %d readings (%d days), now reporting live every %ds", sent, args.backfill_days, args.interval)
    time.sleep(2)
    live(publish, probes, weather, interval_s=args.interval)
    return 0


def _gateway(_: argparse.Namespace) -> int:
    from farm.gateway import run

    run(MQTT_HOST, MQTT_PORT, DSN)
    return 0


def _weather(args: argparse.Namespace) -> int:
    from farm.loaders import upsert_weather
    from farm.weather import fetch_all

    logging.info("upserted %d weather hours", upsert_weather(DSN, fetch_all(args.past_days, 7)))
    return 0


def _seeds(args: argparse.Namespace) -> int:
    from farm.farms import write_seed

    write_seed(Path(args.out))
    return 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(prog="farm", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    s = sub.add_parser("simulate", help="soil probes -> MQTT (backfill, then live)")
    s.add_argument("--backfill-days", type=int, default=30)
    s.add_argument("--interval", type=int, default=60, help="live reporting interval in seconds")
    s.add_argument("--seed", type=int, default=11)
    s.set_defaults(func=_simulate)
    sub.add_parser("gateway", help="MQTT -> TimescaleDB edge gateway").set_defaults(func=_gateway)
    w = sub.add_parser("weather", help="load Open-Meteo weather into raw.weather_hourly")
    w.add_argument("--past-days", type=int, default=92)
    w.set_defaults(func=_weather)
    d = sub.add_parser("seeds", help="write the field registry as a dbt seed")
    d.add_argument("--out", default="dbt/seeds/fields.csv")
    d.set_defaults(func=_seeds)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
