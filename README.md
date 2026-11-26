# Smart Farming: IoT and analytics platform for Souss-Massa farms

Eight soil probes on four real farm locations around Agadir, Chtouka Aït Baha, Taroudant and
Tiznit report over MQTT. An edge gateway makes their data trustworthy, TimescaleDB stores it, real
weather from Open-Meteo adds the climate, and dbt turns it all into decisions a farmer can act on
today: **how many millimetres to irrigate, which field is under water stress, which probe is
lying, and which crops a field's soil and climate actually suit.** Dagster orchestrates it as
software-defined assets with data quality checks.

**Stack:** MQTT (Mosquitto) · Python edge gateway · TimescaleDB 2.30 (hypertable, compression,
continuous aggregate) · dbt 1.11 · Dagster 1.13 · scikit-learn · Open-Meteo API · Grafana 13 ·
Docker Compose · GitHub Actions

![Grafana dashboard](docs/images/grafana-farms.png)

## Architecture

```mermaid
flowchart LR
  subgraph field[Fields]
    probes["8 soil probes<br/>moisture, temperature, EC, N-P-K, pH<br/>+ dropouts, stuck sensors, spikes"]
  end
  subgraph edge[Edge]
    mqtt[("Mosquitto<br/>souss/farm/field/device/telemetry")]
    gw["Edge gateway<br/>contract · dedup · gap filling<br/>spike flags · device health"]
  end
  subgraph store["TimescaleDB (raw)"]
    readings[(sensor_readings<br/>hypertable, compressed)]
    hourly[(sensor_hourly<br/>continuous aggregate)]
    q[(quarantine · device_gaps<br/>device_health)]
    weather[(weather_hourly)]
  end
  meteo["Open-Meteo API<br/>observed + 7-day forecast"]
  subgraph dbt["dbt (analytics), orchestrated by Dagster"]
    stg[staging]
    int[intermediate<br/>daily soil, daily weather,<br/>crop profiles]
    marts["marts<br/>irrigation advice · field days<br/>crop suitability · sensor health"]
  end
  model["crop recommender<br/>random forest"]
  grafana[Grafana]
  probes --> mqtt --> gw --> readings --> hourly --> stg
  gw --> q
  meteo --> weather --> stg
  stg --> int --> marts --> grafana
  int --> model --> grafana
```

## What it does

1. **Probes with real-world behaviour.** Each field's soil follows a FAO-56 water balance driven by
   the *real* hourly weather of its farm. Rain and drip irrigation fill the root zone, and the crop
   draws Kc × ET0. Nutrients follow water uptake and weekly fertigation. The probes misbehave like
   real ones: they drop offline for hours, freeze on one value, spike, and sometimes send broken
   JSON. On start they backfill 30 days at 15-minute intervals, then report live every minute.
2. **An edge gateway that owns device context** ([ADR 1](docs/adr/0001-edge-gateway-owns-device-context.md)).
   It validates every message against a pydantic contract and quarantines failures with the reason.
   It deduplicates, fills gaps of up to 3 intervals by interpolation (flagged `imputed`), and records
   longer gaps instead of inventing data. It flags spikes as `suspect`, tracks battery and signal,
   and buffers rows while the database is down. Inserts are idempotent, so MQTT QoS 1 redeliveries
   are harmless.
3. **TimescaleDB raw layer** ([ADR 2](docs/adr/0002-timescaledb-for-the-raw-layer.md)): a hypertable
   with daily chunks and compression after 7 days, and an hourly continuous aggregate (real-time,
   spikes excluded) that dbt reads.
4. **dbt models with agronomy inside.**
   - `fct_field_daily` puts crop water use (Kc × ET0) next to probe measurements for every field and
     day, including the 7-day forecast.
   - `mart_irrigation_advice` applies FAO-56 management-allowed depletion: irrigate when current
     depletion plus 48 hours of crop use, minus forecast rain, exceeds the allowed fraction of the
     field's available water.
   - `mart_crop_suitability` scores every field against every crop's profile, built from the crop
     dataset's percentiles.
   - `mart_sensor_health` finds offline probes, gaps and stuck sensors (flat lines in the hourly
     aggregate).

   30 tests cover the models, including agronomic rules such as "a rainfed field never gets an
   irrigation advice".
5. **Crop recommender.** A random forest trained on the Crop Recommendation dataset (22 crops),
   evaluated with stratified 5-fold cross-validation and applied to each field's measured
   conditions.
6. **Dagster as the control plane** ([ADR 3](docs/adr/0003-dagster-assets-with-dbt-inside.md)).
   - Weather, every dbt model and seed, the model and the recommendations are assets, so lineage is
     explicit.
   - dbt tests show up as asset checks.
   - The live probe feed is an external asset with checks for freshness, every probe reporting,
     imputed share and quarantine rate.
   - Schedules: weather hourly, analytics every 15 minutes, checks every 10 minutes, the model daily.

![Dagster lineage](docs/images/dagster-lineage.png)

## Results from a run

| What | Result |
| --- | --- |
| Backfill | 30 days × 8 probes, about 22,000 readings through MQTT and the gateway in a few seconds |
| Gateway | 19 messages quarantined (impossible pH, broken JSON), 98 long gaps recorded (1,030 missing readings), 18 readings interpolated, 95 spikes flagged |
| Real weather | 6,424 hours for 4 farms. The storm of 11–13 November 2026 brought 78 mm to Taroudant and 66 mm to Ouled Teima; every field's soil moisture responds on the dashboard |
| Irrigation | on the day of the run: irrigate the muskmelon (35 mm) and pomegranate (31 mm) fields, 2,530 m³ in total; the rainfed chickpea field is under water stress |
| dbt | `dbt build`: 2 seeds, 12 models, 30 tests, PASS=44, 0 warnings |
| Crop model | 99.6 % cross-validated accuracy (macro F1 0.996). The current crop ranks first by profile fit on 6 of 8 fields |
| Probe health | stuck sensors detected as flat-line hours on the citrus probes; offline probes flagged within 30 minutes |

## Run it

Requirements: Docker with Compose v2, about 3 GB of free memory, and internet access for Open-Meteo.

```bash
make up          # build and start everything; the bootstrap job builds the marts after the backfill
make e2e         # waits until every layer is populated, then prints the counts
make dbt-docs    # dbt documentation and lineage graph on http://localhost:8082
make down        # stop (keeps data)    ·    make clean   # stop and delete all data
```

| Service | URL |
| --- | --- |
| Grafana (dashboard, no login) | http://localhost:3002 |
| Dagster (assets, lineage, checks, runs) | http://localhost:3001 |
| TimescaleDB | `postgresql://farm:farm@localhost:5433/farm` |
| MQTT broker | `localhost:1883` (`mosquitto_sub -t 'souss/#'`) |

The ports are chosen so this stack can run next to the
[predictive maintenance platform](https://github.com/Med-Dev-99/Predictive_maintenance).

## Repository

```
src/farm/         farms (registry) · contract · weather (Open-Meteo) · soil (water balance)
                  simulator (probes, faults) · gateway (edge) · loaders · crop_model · cli
dagster_farm/     assets, asset checks, jobs, schedules
dbt/              sources, staging, intermediate, marts, custom generic + singular tests, seeds
sql/              raw layer: hypertable, compression, continuous aggregate
grafana/          provisioned datasource and dashboard
docs/adr/         architecture decisions
scripts/          end-to-end check, CI data load
```

## Tests and CI

`make test` covers:
- the water balance: irrigation triggers, the rainfed field never irrigated, bounds;
- simulator faults;
- gateway gap filling, gap recording, deduplication, spike flags and quarantine reasons;
- the crop model's cross-validated accuracy;
- the dbt seed staying in sync with the field registry.

GitHub Actions runs lint and unit tests on every push. It also loads two days of probe data
through the real gateway logic into a TimescaleDB service container, runs `dbt build` (30 tests),
validates the Dagster definitions and builds the image. Actions are pinned to commit SHAs, images
to digests, and Python dependencies resolve only releases at least two weeks old.

## History

Version 1 (2023, Master's coursework) replayed the crop dataset's apple rows through Kafka into
MongoDB and applied fixed thresholds in notebooks; it is preserved in this repository's git
history. Its idea of handling missing sensor data at the edge became the gateway here.

Data: Crop Recommendation dataset (Kaggle, Atharva Ingle); weather by
[Open-Meteo](https://open-meteo.com) (CC BY 4.0). Code: MIT.
