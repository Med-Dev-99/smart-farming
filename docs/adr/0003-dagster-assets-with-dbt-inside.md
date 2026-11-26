# 3. Dagster software-defined assets, with dbt inside

**Status:** accepted

## Context

The platform mixes a continuous feed (probes), a periodic API load (weather), SQL models and an
ML model. Scheduling tasks blindly would hide what depends on what and whether each output is fresh.

## Decision

- Every output is a Dagster asset: `weather_hourly`, every dbt model and seed (via `dagster-dbt`),
  `crop_recommender`, `field_crop_recommendations`.
- The probe feed, written by the gateway outside Dagster, is an external asset (`sensor_readings`)
  with asset checks: freshness, every probe reporting, imputed share, quarantine rate.
- dbt tests appear as asset checks, so one view shows lineage, freshness and quality.
- Schedules: weather hourly, dbt and recommendations every 15 minutes, live checks every 10 minutes,
  model retraining daily.

## Consequences

- The asset graph *is* the documentation of the platform's lineage.
- A failing dbt test or check is visible on the asset it concerns, not buried in a task log.
