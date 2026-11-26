# 2. TimescaleDB for raw time series, dbt for everything after it

**Status:** accepted

## Context

Soil probes produce narrow, append-only time series; the analytics joins them with weather,
field metadata and crop requirements. Analysts should be able to read and change that logic in SQL.

## Decision

- `raw.sensor_readings` is a TimescaleDB hypertable (daily chunks), compressed after 7 days
  (segment by device, ordered by time).
- `raw.sensor_hourly` is a continuous aggregate refreshed every 5 minutes, with real-time
  aggregation on top so the current hour is always included. Spikes are excluded from averages.
- Everything else is dbt: staging views, intermediate views, and tables for the marts. dbt tests
  (generic, custom generic and singular) encode both data rules and agronomic rules, for example
  "a rainfed field never gets an irrigation advice".

## Consequences

- Hourly rollups cost nothing at query time, and old raw data takes a fraction of the space.
- Business logic is versioned SQL with tests and a lineage graph (`make dbt-docs`).
