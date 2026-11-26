import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

from farm.contract import Telemetry
from farm.farms import FIELD_BY_ID, FIELDS, write_seed
from farm.simulator import Faults, backfill, build_probes
from farm.soil import SoilState
from farm.weather import WeatherHour

ROOT = Path(__file__).resolve().parents[1]
START = datetime(2026, 10, 1, tzinfo=UTC)


def dry_weather(days: int, rain_on: set[int] = frozenset()) -> list[WeatherHour]:
    """Hot, dry hours (ET0 0.3 mm/h at midday), optional 20 mm rain on chosen days."""
    out = []
    for farm in {f.farm_id for f in FIELDS}:
        for h in range(days * 24):
            ts = START + timedelta(hours=h)
            et0 = 0.3 if 9 <= ts.hour <= 17 else 0.02
            rain = 20.0 if ts.hour == 12 and h // 24 in rain_on else 0.0
            out.append(WeatherHour(farm, ts, 24.0, 55.0, rain, et0, False))
    return out


def test_seed_file_matches_the_field_registry(tmp_path):
    write_seed(tmp_path / "fields.csv")
    assert (tmp_path / "fields.csv").read_text() == (ROOT / "dbt" / "seeds" / "fields.csv").read_text()


def test_drip_irrigation_keeps_irrigated_fields_out_of_stress():
    soil = SoilState(FIELD_BY_ID["BIO-A"], random.Random(1))
    for h in range(24 * 20):
        soil.step_hour(h % 24, 25.0, 0.0, 0.3 if 9 <= h % 24 <= 17 else 0.02)
        assert 0 <= soil.water_mm <= soil.spec.taw_mm
    assert soil.irrigation_log, "a 20-day dry spell must trigger irrigation"
    assert soil.water_mm > 0.4 * soil.spec.taw_mm


def test_rainfed_field_dries_out_and_recovers_with_rain():
    soil = SoilState(FIELD_BY_ID["TIZ-B"], random.Random(1))
    for h in range(24 * 15):
        soil.step_hour(h % 24, 25.0, 0.0, 0.3 if 9 <= h % 24 <= 17 else 0.02)
    dry = soil.water_mm
    soil.step_hour(12, 20.0, 30.0, 0.1)
    assert not soil.irrigation_log
    assert dry < 0.3 * soil.spec.taw_mm and soil.water_mm > dry + 25


def test_backfill_produces_contract_valid_readings_every_15_minutes():
    probes = build_probes(3, Faults(dropouts_per_day=0, stuck_per_day=0, spike_rate=0, malformed_rate=0))
    messages = list(backfill(probes, dry_weather(2), START, START + timedelta(days=2)))
    assert len(messages) == len(FIELDS) * 2 * 96
    for topic, payload in messages[:200]:
        msg = Telemetry.model_validate_json(payload)
        assert topic == f"souss/{msg.farm_id}/{msg.field_id}/{msg.device_id}/telemetry"


def test_faults_create_gaps_and_bad_payloads():
    probes = build_probes(5, Faults(dropouts_per_day=2.0, stuck_per_day=0, spike_rate=0.01, malformed_rate=0.01))
    messages = list(backfill(probes, dry_weather(5, rain_on={2}), START, START + timedelta(days=5)))
    assert len(messages) < len(FIELDS) * 5 * 96  # dropouts removed readings
    invalid = 0
    for _, payload in messages:
        try:
            Telemetry.model_validate_json(payload)
        except Exception:
            invalid += 1
    assert invalid > 0
    assert any(json.loads(p)["readings"]["soil_moisture_pct"] > 45 for _, p in messages if p.startswith(b"{") and p.endswith(b"}"))
