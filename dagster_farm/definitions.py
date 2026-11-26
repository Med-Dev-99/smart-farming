"""Dagster code location: the platform as software-defined assets.

    weather_hourly  (Open-Meteo, hourly)  ─┐
    sensor_readings (edge gateway, live) ──┼─> dbt models (staging → marts) ─> field_crop_recommendations
    crop_recommendation (seed) ─> crop_recommender (model) ──────────────────────┘

`sensor_readings` is written continuously by the edge gateway, outside Dagster, so it is an
external asset with checks (freshness, every probe reporting, imputed share, quarantine rate).
"""

import os
import pickle
from pathlib import Path

import dagster as dg
import pandas as pd
import psycopg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from farm.crop_model import FEATURES, recommend, train
from farm.farms import FIELDS
from farm.loaders import upsert_weather
from farm.weather import fetch_all

DSN = os.environ.get("FARM_DSN", "postgresql://farm:farm@localhost:5432/farm")
DBT_DIR = Path(os.environ.get("DBT_PROJECT_DIR", Path(__file__).resolve().parents[1] / "dbt"))
MODEL_PATH = Path(os.environ.get("MODEL_DIR", "/data/models")) / "crop_recommender.pkl"

dbt_project = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR)
dbt_project.prepare_if_dev()


def query(sql: str, *params) -> pd.DataFrame:
    with psycopg.connect(DSN) as con:
        cur = con.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


# ------------------------------------------------------------------ ingestion

sensor_readings = dg.AssetSpec(
    "sensor_readings",
    group_name="ingestion",
    kinds={"mqtt", "timescaledb"},
    description="Soil probe readings, written continuously by the edge gateway (MQTT -> TimescaleDB hypertable).",
)


@dg.asset(group_name="ingestion", kinds={"api", "postgres"})
def weather_hourly(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Observed and forecast weather (Open-Meteo) for every farm: temperature, humidity, rain, ET0."""
    hours = fetch_all(past_days=92, forecast_days=7)
    rows = upsert_weather(DSN, hours)
    forecast = sum(h.is_forecast for h in hours)
    context.log.info("upserted %d hours (%d forecast)", rows, forecast)
    return dg.MaterializeResult(metadata={"rows": rows, "forecast_hours": forecast, "farms": len({h.farm_id for h in hours})})


# ------------------------------------------------------------------ transformations


@dbt_assets(manifest=dbt_project.manifest_path, project=dbt_project)
def farm_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    """dbt build: seeds, staging, intermediate and marts, with their tests."""
    yield from dbt.cli(["build"], context=context).stream()


# ------------------------------------------------------------------ machine learning


@dg.asset(deps=[dg.AssetKey("crop_recommendation")], group_name="ml", kinds={"scikitlearn"})
def crop_recommender() -> dg.MaterializeResult:
    """Random forest on the crop dataset, evaluated with stratified 5-fold cross-validation."""
    samples = pd.read_csv(DBT_DIR / "seeds" / "crop_recommendation.csv")  # the same file dbt seeds
    trained = train(samples)
    MODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
    MODEL_PATH.write_bytes(pickle.dumps(trained.model))
    worst = sorted(trained.per_crop_f1.items(), key=lambda kv: kv[1])[:5]
    return dg.MaterializeResult(
        metadata={
            "cv_accuracy": dg.MetadataValue.float(round(trained.accuracy, 4)),
            "cv_macro_f1": dg.MetadataValue.float(round(trained.macro_f1, 4)),
            "samples": len(samples),
            "hardest_crops_f1": dg.MetadataValue.md("\n".join(f"- {c}: {f:.3f}" for c, f in worst)),
            "feature_importance": dg.MetadataValue.md(
                "\n".join(f"- {k}: {v:.3f}" for k, v in sorted(trained.importances.items(), key=lambda kv: -kv[1]))
            ),
        }
    )


@dg.asset(deps=[crop_recommender, dg.AssetKey("int_field_conditions")], group_name="ml", kinds={"scikitlearn", "postgres"})
def field_crop_recommendations() -> dg.MaterializeResult:
    """Top 3 crops per field from its measured soil and climate (analytics.field_crop_recommendations)."""
    long = query("SELECT field_id, variable, value FROM analytics.int_field_conditions")
    wide = long.pivot(index="field_id", columns="variable", values="value").reset_index()
    conditions = wide.rename(
        columns={
            "n_kg_ha": "N",
            "p_kg_ha": "P",
            "k_kg_ha": "K",
            "temperature_c": "temperature",
            "humidity_pct": "humidity",
            "rainfall_mm": "rainfall",
        }
    ).dropna(subset=FEATURES)
    recs = recommend(pickle.loads(MODEL_PATH.read_bytes()), conditions)
    current = {f.field_id: f.crop for f in FIELDS}
    recs["is_current_crop"] = recs.apply(lambda r: current.get(r.field_id) == r.crop, axis=1)
    with psycopg.connect(DSN) as con, con.transaction():
        con.execute(
            "CREATE TABLE IF NOT EXISTS analytics.field_crop_recommendations (field_id text, rank int, crop text, "
            "probability double precision, is_current_crop boolean, scored_at timestamptz DEFAULT now(), PRIMARY KEY (field_id, rank))"
        )
        con.execute("DELETE FROM analytics.field_crop_recommendations")
        con.cursor().executemany(
            "INSERT INTO analytics.field_crop_recommendations (field_id, rank, crop, probability, is_current_crop) "
            "VALUES (%s, %s, %s, %s, %s)",
            recs[["field_id", "rank", "crop", "probability", "is_current_crop"]].itertuples(index=False, name=None),
        )
    top = recs[recs["rank"] == 1]
    return dg.MaterializeResult(
        metadata={
            "fields": len(top),
            "top_crop_matches_current": int(top["is_current_crop"].sum()),
            "preview": dg.MetadataValue.md(top[["field_id", "crop", "probability"]].to_markdown(index=False)),
        }
    )


# ------------------------------------------------------------------ data quality on the live feed


@dg.asset_check(asset=sensor_readings.key, description="The newest reading is less than 15 minutes old.")
def sensor_data_is_fresh() -> dg.AssetCheckResult:
    minutes = query("SELECT extract(epoch FROM now() - max(ts)) / 60 AS m FROM raw.sensor_readings")["m"].iloc[0]
    minutes = float(minutes) if minutes is not None else float("inf")
    return dg.AssetCheckResult(passed=minutes < 15, metadata={"minutes_since_last_reading": round(minutes, 1)})


@dg.asset_check(asset=sensor_readings.key, description="Every probe reported in the last 30 minutes.")
def all_probes_reporting() -> dg.AssetCheckResult:
    silent = query(
        "SELECT f.device_id FROM unnest(%s::text[]) AS f(device_id) LEFT JOIN raw.device_health h USING (device_id) "
        "WHERE h.last_reading_at IS NULL OR h.last_reading_at < now() - interval '30 minutes'",
        [f.device_id for f in FIELDS],
    )
    return dg.AssetCheckResult(
        passed=silent.empty, severity=dg.AssetCheckSeverity.WARN, metadata={"silent_probes": ", ".join(silent["device_id"]) or "none"}
    )


@dg.asset_check(asset=sensor_readings.key, description="Less than 5 % of the last 24 hours was filled in by the gateway.")
def imputed_share_below_5pct() -> dg.AssetCheckResult:
    share = query("SELECT avg(imputed::int) AS s FROM raw.sensor_readings WHERE ts > now() - interval '24 hours'")["s"].iloc[0]
    share = float(share or 0)
    return dg.AssetCheckResult(passed=share < 0.05, metadata={"imputed_share": round(share, 4)})


@dg.asset_check(asset=sensor_readings.key, description="Less than 1 % of messages in the last 24 hours were quarantined.")
def quarantine_rate_below_1pct() -> dg.AssetCheckResult:
    df = query(
        "SELECT (SELECT count(*) FROM raw.quarantine WHERE received_at > now() - interval '24 hours') AS q, "
        "(SELECT count(*) FROM raw.sensor_readings WHERE received_at > now() - interval '24 hours' AND NOT imputed) AS ok"
    )
    q, ok = int(df["q"].iloc[0]), int(df["ok"].iloc[0])
    rate = q / max(q + ok, 1)
    return dg.AssetCheckResult(passed=rate < 0.01, metadata={"quarantined": q, "rate": round(rate, 5)})


# ------------------------------------------------------------------ jobs and schedules

analytics_job = dg.define_asset_job(
    "analytics_job", selection=dg.AssetSelection.assets(farm_dbt) | dg.AssetSelection.assets(field_crop_recommendations)
)
weather_job = dg.define_asset_job("weather_job", selection=dg.AssetSelection.assets(weather_hourly))
model_job = dg.define_asset_job("model_job", selection=dg.AssetSelection.assets(crop_recommender))
sensor_checks_job = dg.define_asset_job("sensor_checks_job", selection=dg.AssetSelection.checks_for_assets(sensor_readings.key))

defs = dg.Definitions(
    assets=[sensor_readings, weather_hourly, farm_dbt, crop_recommender, field_crop_recommendations],
    asset_checks=[sensor_data_is_fresh, all_probes_reporting, imputed_share_below_5pct, quarantine_rate_below_1pct],
    jobs=[analytics_job, weather_job, model_job, sensor_checks_job],
    schedules=[
        dg.ScheduleDefinition(job=weather_job, cron_schedule="5 * * * *", default_status=dg.DefaultScheduleStatus.RUNNING),
        dg.ScheduleDefinition(job=analytics_job, cron_schedule="*/15 * * * *", default_status=dg.DefaultScheduleStatus.RUNNING),
        dg.ScheduleDefinition(job=sensor_checks_job, cron_schedule="*/10 * * * *", default_status=dg.DefaultScheduleStatus.RUNNING),
        dg.ScheduleDefinition(job=model_job, cron_schedule="0 3 * * *", default_status=dg.DefaultScheduleStatus.RUNNING),
    ],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
