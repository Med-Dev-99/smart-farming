"""Data contract for soil probe telemetry (MQTT topic `souss/<farm>/<field>/<device>/telemetry`)."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

TOPIC_FILTER = "souss/+/+/+/telemetry"

# Physically possible ranges; values outside are quarantined at the edge.
RANGES: dict[str, tuple[float, float]] = {
    "soil_moisture_pct": (0.0, 60.0),
    "soil_temp_c": (-5.0, 60.0),
    "ec_ds_m": (0.0, 20.0),
    "n_kg_ha": (0.0, 300.0),
    "p_kg_ha": (0.0, 300.0),
    "k_kg_ha": (0.0, 400.0),
    "ph": (3.0, 10.0),
}


class Readings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    soil_moisture_pct: float = Field(ge=RANGES["soil_moisture_pct"][0], le=RANGES["soil_moisture_pct"][1])
    soil_temp_c: float = Field(ge=RANGES["soil_temp_c"][0], le=RANGES["soil_temp_c"][1])
    ec_ds_m: float = Field(ge=RANGES["ec_ds_m"][0], le=RANGES["ec_ds_m"][1])
    n_kg_ha: float = Field(ge=RANGES["n_kg_ha"][0], le=RANGES["n_kg_ha"][1])
    p_kg_ha: float = Field(ge=RANGES["p_kg_ha"][0], le=RANGES["p_kg_ha"][1])
    k_kg_ha: float = Field(ge=RANGES["k_kg_ha"][0], le=RANGES["k_kg_ha"][1])
    ph: float = Field(ge=RANGES["ph"][0], le=RANGES["ph"][1])


class Telemetry(BaseModel):
    """One reading of one soil probe."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: int = Field(1, ge=1, le=1)
    device_id: str = Field(pattern=r"^probe-[a-z]{3}-[a-z]$")
    farm_id: str
    field_id: str = Field(pattern=r"^[A-Z]{3}-[A-Z]$")
    ts: datetime
    interval_s: int = Field(ge=10, le=3600, description="Reporting interval, used to detect gaps")
    readings: Readings
    battery_v: float = Field(ge=0.0, le=5.0)
    rssi_dbm: int = Field(ge=-140, le=0)
