import json
from datetime import UTC, datetime, timedelta

from farm.gateway import Gateway

T0 = datetime(2026, 11, 1, 6, 0, tzinfo=UTC)
TOPIC = "souss/biougra/BIO-A/probe-bio-a/telemetry"


def message(minutes: float, moisture: float = 30.0, interval_s: int = 900, **override) -> bytes:
    body = {
        "schema_version": 1,
        "device_id": "probe-bio-a",
        "farm_id": "biougra",
        "field_id": "BIO-A",
        "ts": (T0 + timedelta(minutes=minutes)).isoformat().replace("+00:00", "Z"),
        "interval_s": interval_s,
        "readings": {
            "soil_moisture_pct": moisture,
            "soil_temp_c": 18.0,
            "ec_ds_m": 1.1,
            "n_kg_ha": 90.0,
            "p_kg_ha": 20.0,
            "k_kg_ha": 50.0,
            "ph": 6.6,
        },
        "battery_v": 3.8,
        "rssi_dbm": -80,
    }
    body.update(override)
    return json.dumps(body).encode()


def test_short_gap_is_interpolated_and_flagged():
    g = Gateway()
    g.handle(TOPIC, message(0, moisture=30.0))
    g.handle(TOPIC, message(45, moisture=27.0))  # 2 readings missing (15 and 30 min)
    rows, *_ = g.drain()
    imputed = [r for r in rows if r[-2]]
    assert len(rows) == 4 and len(imputed) == 2
    assert [r[4] for r in sorted(rows, key=lambda r: r[3])] == [30.0, 29.0, 28.0, 27.0]


def test_long_gap_is_recorded_not_invented():
    g = Gateway()
    g.handle(TOPIC, message(0))
    g.handle(TOPIC, message(180))  # 11 readings missing
    rows, _, gaps, _ = g.drain()
    assert len(rows) == 2 and not any(r[-2] for r in rows)
    assert gaps == [("probe-bio-a", "BIO-A", T0, T0 + timedelta(minutes=180), 11)]


def test_switch_from_backfill_to_live_interval_is_not_a_gap():
    g = Gateway()
    g.handle(TOPIC, message(0, interval_s=900))
    g.handle(TOPIC, message(15, interval_s=60))
    rows, _, gaps, _ = g.drain()
    assert len(rows) == 2 and gaps == []


def test_duplicates_are_dropped_and_spikes_flagged():
    g = Gateway()
    g.handle(TOPIC, message(0, moisture=30.0))
    g.handle(TOPIC, message(0, moisture=30.0))
    g.handle(TOPIC, message(15, moisture=52.0))
    rows, *_ = g.drain()
    assert len(rows) == 2 and g.stats["duplicates"] == 1
    assert rows[-1][-1] is True  # suspect


def test_invalid_messages_are_quarantined_with_a_reason():
    g = Gateway()
    g.handle(TOPIC, b'{"device_id": "probe-bio-a", "ts": ')
    g.handle(
        TOPIC,
        message(
            0,
            readings={
                "soil_moisture_pct": 30.0,
                "soil_temp_c": 18.0,
                "ec_ds_m": 1.1,
                "n_kg_ha": 90.0,
                "p_kg_ha": 20.0,
                "k_kg_ha": 50.0,
                "ph": 14.2,
            },
        ),
    )
    g.handle("souss/biougra/BIO-B/probe-bio-a/telemetry", message(15))  # topic does not match the payload
    rows, quarantine, _, _ = g.drain()
    assert rows == []
    reasons = [q[3] for q in quarantine]
    assert reasons[0].startswith("json_invalid")
    assert "readings.ph" in reasons[1]
    assert reasons[2] == "topic does not match device and field"
