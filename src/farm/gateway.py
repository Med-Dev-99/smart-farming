"""Edge gateway: MQTT -> validated, gap-aware rows in TimescaleDB.

Runs next to the field network, so it does the work that needs device context:

* validates every message against the contract; failures go to `raw.quarantine` with the reason;
* deduplicates (same device and timestamp) and orders readings per device;
* fills short gaps (up to 3 missing intervals) by linear interpolation, rows flagged `imputed`;
  longer gaps are not invented: they are recorded in `raw.device_gaps`;
* flags spikes (moisture moving more than 12 points in one interval) as `suspect`, keeping the value;
* keeps `raw.device_health` (last seen, battery, signal) and writes in batches with COPY.
If the database is unreachable, rows stay buffered in memory and are retried (store and forward).
"""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pydantic import ValidationError

from farm.contract import TOPIC_FILTER, Telemetry

log = logging.getLogger(__name__)

MAX_FILLED_INTERVALS = 3
SPIKE_POINTS = 12.0
METRICS = ["soil_moisture_pct", "soil_temp_c", "ec_ds_m", "n_kg_ha", "p_kg_ha", "k_kg_ha", "ph"]
READING_COLUMNS = ["device_id", "farm_id", "field_id", "ts", *METRICS, "battery_v", "rssi_dbm", "imputed", "suspect"]


@dataclass
class _Last:
    ts: datetime
    values: dict[str, float]
    interval_s: int


class Gateway:
    def __init__(self) -> None:
        self.last: dict[str, _Last] = {}
        self.rows: list[tuple] = []
        self.quarantine: list[tuple] = []
        self.gaps: list[tuple] = []
        self.health: dict[str, tuple] = {}
        self.stats = {"received": 0, "valid": 0, "quarantined": 0, "duplicates": 0, "imputed": 0, "gaps": 0, "suspect": 0}
        self.lock = threading.Lock()

    def handle(self, topic: str, payload: bytes, received_at: datetime | None = None) -> None:
        received_at = received_at or datetime.now(UTC)
        with self.lock:
            self.stats["received"] += 1
            try:
                msg = Telemetry.model_validate_json(payload)
                if not topic.endswith(f"/{msg.field_id}/{msg.device_id}/telemetry"):
                    raise ValueError("topic does not match device and field")
            except (ValidationError, ValueError) as error:
                reason = error.errors()[0]["type"] if isinstance(error, ValidationError) else str(error)
                where = ".".join(str(p) for p in error.errors()[0]["loc"]) if isinstance(error, ValidationError) else ""
                self.quarantine.append((received_at, topic, payload.decode("utf-8", "replace")[:2000], f"{reason} {where}".strip()))
                self.stats["quarantined"] += 1
                return
            self._accept(msg, received_at)

    def _accept(self, msg: Telemetry, received_at: datetime) -> None:
        values = msg.readings.model_dump()
        last = self.last.get(msg.device_id)
        suspect = False
        if last is not None:
            if msg.ts == last.ts:
                self.stats["duplicates"] += 1
                return
            if msg.ts > last.ts:
                # The slower of the two intervals: a probe switching from backfill (15 min) to live (1 min)
                # is not a gap.
                expected = max(msg.interval_s, last.interval_s)
                missing = round((msg.ts - last.ts).total_seconds() / expected) - 1
                if 1 <= missing <= MAX_FILLED_INTERVALS:
                    self._fill(msg, last, values, missing, expected)
                elif missing > MAX_FILLED_INTERVALS:
                    self.gaps.append((msg.device_id, msg.field_id, last.ts, msg.ts, missing))
                    self.stats["gaps"] += 1
                if abs(values["soil_moisture_pct"] - last.values["soil_moisture_pct"]) > SPIKE_POINTS and missing <= 1:
                    suspect = True
                    self.stats["suspect"] += 1
        if last is None or msg.ts > last.ts:
            self.last[msg.device_id] = _Last(msg.ts, values, msg.interval_s)
        self.rows.append(self._row(msg, msg.ts, values, imputed=False, suspect=suspect))
        self.health[msg.device_id] = (msg.device_id, msg.field_id, msg.ts, received_at, msg.battery_v, msg.rssi_dbm)
        self.stats["valid"] += 1

    def _fill(self, msg: Telemetry, last: _Last, values: dict[str, float], missing: int, interval_s: int) -> None:
        for k in range(1, missing + 1):
            w = k / (missing + 1)
            filled = {m: round(last.values[m] + w * (values[m] - last.values[m]), 3) for m in METRICS}
            ts = last.ts + timedelta(seconds=k * interval_s)
            self.rows.append(self._row(msg, ts, filled, imputed=True, suspect=False))
            self.stats["imputed"] += 1

    @staticmethod
    def _row(msg: Telemetry, ts: datetime, values: dict[str, float], imputed: bool, suspect: bool) -> tuple:
        return (msg.device_id, msg.farm_id, msg.field_id, ts, *[values[m] for m in METRICS], msg.battery_v, msg.rssi_dbm, imputed, suspect)

    def drain(self) -> tuple[list, list, list, list]:
        with self.lock:
            out = (self.rows, self.quarantine, self.gaps, list(self.health.values()))
            self.rows, self.quarantine, self.gaps, self.health = [], [], [], {}
            return out


def write(dsn: str, rows: list, quarantine: list, gaps: list, health: list) -> None:
    import psycopg

    with psycopg.connect(dsn) as con, con.transaction():
        cur = con.cursor()
        if rows:  # COPY into a staging table, then insert: MQTT redeliveries (QoS 1) are ignored
            cur.execute("CREATE TEMP TABLE incoming (LIKE raw.sensor_readings INCLUDING DEFAULTS) ON COMMIT DROP")
            with cur.copy(f"COPY incoming ({', '.join(READING_COLUMNS)}) FROM STDIN") as copy:
                for row in rows:
                    copy.write_row(row)
            cur.execute("INSERT INTO raw.sensor_readings SELECT * FROM incoming ON CONFLICT (device_id, ts) DO NOTHING")
        if quarantine:
            cur.executemany("INSERT INTO raw.quarantine (received_at, topic, payload, reason) VALUES (%s, %s, %s, %s)", quarantine)
        if gaps:
            cur.executemany(
                "INSERT INTO raw.device_gaps (device_id, field_id, gap_start, gap_end, missing_readings) VALUES (%s, %s, %s, %s, %s)",
                gaps,
            )
        if health:
            cur.executemany(
                """INSERT INTO raw.device_health (device_id, field_id, last_reading_at, last_received_at, battery_v, rssi_dbm)
                   VALUES (%s, %s, %s, %s, %s, %s)
                   ON CONFLICT (device_id) DO UPDATE SET
                       last_reading_at = GREATEST(raw.device_health.last_reading_at, EXCLUDED.last_reading_at),
                       last_received_at = EXCLUDED.last_received_at, battery_v = EXCLUDED.battery_v, rssi_dbm = EXCLUDED.rssi_dbm""",
                health,
            )


def run(mqtt_host: str, mqtt_port: int, dsn: str, flush_seconds: float = 2.0) -> None:
    import paho.mqtt.client as mqtt

    gateway = Gateway()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="edge-gateway", clean_session=False)

    def on_connect(client, userdata, flags, reason_code, properties):
        log.info("connected to MQTT (%s), subscribing to %s", reason_code, TOPIC_FILTER)
        client.subscribe(TOPIC_FILTER, qos=1)
        Path("/tmp/gateway-ready").touch()  # container health check: probes may start publishing

    client.on_connect = on_connect
    client.on_message = lambda c, u, m: gateway.handle(m.topic, m.payload)
    client.reconnect_delay_set(1, 30)
    client.connect_async(mqtt_host, mqtt_port, keepalive=30)
    client.loop_start()

    pending: tuple[list, list, list, list] = ([], [], [], [])
    last_report = time.monotonic()
    while True:
        time.sleep(flush_seconds)
        batch = gateway.drain()
        pending = tuple(p + b for p, b in zip(pending, batch, strict=True))  # type: ignore[assignment]
        if any(pending):
            try:
                write(dsn, *pending)
                pending = ([], [], [], [])
            except Exception as error:  # store and forward: keep the rows, retry next flush
                log.warning("database write failed, %d rows buffered: %s", len(pending[0]), error)
        if time.monotonic() - last_report > 60:
            last_report = time.monotonic()
            log.info("gateway stats %s", json.dumps(gateway.stats))
