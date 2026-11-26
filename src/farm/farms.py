"""The farms and fields of the platform: eight fields on four real farm locations in Souss-Massa.

Souss-Massa (Agadir, Chtouka Aït Baha, Taroudant, Tiznit) grows most of Morocco's citrus and
early vegetables under a semi-arid climate, so water is the constraint that matters. Crop
coefficients (Kc, mid-season) are FAO-56 values; soil water capacity follows the soil texture.

`dbt/seeds/fields.csv` is generated from this module (`farm seeds`), and a test keeps them equal.
"""

from __future__ import annotations

import csv
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class Farm:
    farm_id: str
    name: str
    commune: str
    latitude: float
    longitude: float


@dataclass(frozen=True)
class Field:
    field_id: str
    farm_id: str
    crop: str  # label used by the crop dataset
    area_ha: float
    soil: str
    taw_mm: float  # total available water in the root zone
    irrigated: bool
    kc: float  # FAO-56 crop coefficient, mid-season
    n_kg_ha: float  # typical nutrient levels kept by the farm's fertigation
    p_kg_ha: float
    k_kg_ha: float
    ph: float

    @property
    def device_id(self) -> str:
        return f"probe-{self.field_id.lower()}"


FARMS: tuple[Farm, ...] = (
    Farm("biougra", "Biougra market garden", "Chtouka Aït Baha", 30.215, -9.372),
    Farm("taroudant", "Taroudant citrus estate", "Taroudant", 30.471, -8.877),
    Farm("ouled-teima", "Ouled Teima orchards", "Ouled Teima", 30.396, -9.209),
    Farm("tiznit", "Tiznit dryland farm", "Tiznit", 29.698, -9.731),
)

FIELDS: tuple[Field, ...] = (
    Field("BIO-A", "biougra", "watermelon", 3.5, "sandy loam", 70, True, 1.00, 95, 20, 50, 6.6),
    Field("BIO-B", "biougra", "muskmelon", 2.8, "sandy loam", 70, True, 0.85, 98, 18, 48, 6.5),
    Field("TAR-A", "taroudant", "orange", 12.0, "loam", 110, True, 0.70, 22, 16, 12, 7.1),
    Field("TAR-B", "taroudant", "orange", 9.5, "sandy loam", 75, True, 0.70, 18, 20, 9, 7.4),
    Field("OTM-A", "ouled-teima", "banana", 4.0, "clay loam", 130, True, 1.10, 98, 80, 48, 6.2),
    Field("OTM-B", "ouled-teima", "grapes", 6.0, "loam", 100, True, 0.75, 25, 128, 195, 6.1),
    Field("TIZ-A", "tiznit", "pomegranate", 5.0, "sandy loam", 65, True, 0.80, 20, 18, 40, 6.6),
    Field("TIZ-B", "tiznit", "chickpea", 7.5, "loam", 95, False, 1.00, 40, 65, 78, 7.3),
)

FARM_BY_ID = {f.farm_id: f for f in FARMS}
FIELD_BY_ID = {f.field_id: f for f in FIELDS}
FIELD_BY_DEVICE = {f.device_id: f for f in FIELDS}


def write_seed(path: Path) -> None:
    """The field registry as a dbt seed (one row per field, farm attributes denormalised)."""
    rows = []
    for field in FIELDS:
        farm = FARM_BY_ID[field.farm_id]
        rows.append(
            {
                **asdict(field),
                "device_id": field.device_id,
                "farm_name": farm.name,
                "commune": farm.commune,
                "latitude": farm.latitude,
                "longitude": farm.longitude,
            }
        )
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
