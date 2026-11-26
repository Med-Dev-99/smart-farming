# 1. The edge gateway owns device context

**Status:** accepted

## Context

Field probes drop out, freeze, spike and send broken messages. The 2023 version consumed MQTT-like
messages straight into a database and checked thresholds afterwards in a notebook, so gaps were
invisible and bad values reached analytics.

## Decision

A gateway between the broker and the database does the work that needs per-device context:

- validate every message against the pydantic contract, and quarantine failures with the reason;
- deduplicate (same device and timestamp) and keep readings in order per device;
- **fill short gaps** (up to 3 missing intervals) by linear interpolation, flagged `imputed`;
- **record long gaps** in `raw.device_gaps` instead of inventing data;
- flag spikes (moisture moving more than 12 points in one interval) as `suspect`, keeping the value;
- keep `raw.device_health`, and buffer rows in memory while the database is unreachable
  (store and forward).

Inserts go through a staging table with `ON CONFLICT DO NOTHING`, so MQTT QoS 1 redeliveries are
harmless.

## Consequences

- Downstream models can trust that every row is valid, and they can see exactly what was imputed.
- Stuck sensors are not visible message by message; they are caught downstream as flat lines
  in the hourly aggregate (`mart_sensor_health`).
