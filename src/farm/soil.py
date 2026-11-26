"""Soil dynamics of one field, hour by hour, driven by real weather.

* Water: a single-bucket FAO-56 balance. Rain and irrigation fill the root zone, the crop
  draws Kc x ET0, anything above capacity drains. Drip-irrigated fields are checked at 06:00:
  below 55 % of the available water, the drip line runs for 3 hours to bring it back to 90 %.
  The rainfed field is never irrigated.
* Volumetric moisture maps the bucket onto 10 % (wilting point) .. 40 % (field capacity).
* Nutrients: the crop takes up N, P, K in proportion to its water use; weekly fertigation
  restores them. Fertigation raises EC (salinity); rain and irrigation leach it back down.
* Soil temperature follows air temperature with a lag.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from farm.farms import Field

WILTING_PCT, CAPACITY_PCT = 10.0, 40.0
IRRIGATION_TRIGGER, IRRIGATION_TARGET = 0.55, 0.90
DRIP_HOURS = 3


@dataclass
class SoilState:
    spec: Field
    rng: random.Random
    water_mm: float = 0.0
    soil_temp_c: float = 18.0
    n: float = 0.0
    p: float = 0.0
    k: float = 0.0
    ec: float = 1.2
    hours: int = 0
    irrigation_log: list = field(default_factory=list)
    _drip_left: list = field(default_factory=list)

    def __post_init__(self) -> None:
        self.water_mm = self.spec.taw_mm * 0.7
        self.n, self.p, self.k = self.spec.n_kg_ha, self.spec.p_kg_ha, self.spec.k_kg_ha

    def step_hour(self, hour_of_day: int, temperature_c: float, precipitation_mm: float, et0_mm: float) -> float:
        """Advance one hour; returns the irrigation applied (mm)."""
        s = self.spec
        if s.irrigated and hour_of_day == 6 and self.water_mm < IRRIGATION_TRIGGER * s.taw_mm:
            dose = IRRIGATION_TARGET * s.taw_mm - self.water_mm
            self.irrigation_log.append(dose)
            self._drip_left = [dose / DRIP_HOURS] * DRIP_HOURS  # drip runs for several hours
        irrigation = self._drip_left.pop(0) if self._drip_left else 0.0
        etc = s.kc * et0_mm
        self.water_mm = min(max(self.water_mm + precipitation_mm + irrigation - etc, 0.0), s.taw_mm)

        uptake = etc / max(s.taw_mm, 1.0)  # nutrient use follows water use
        self.n = max(self.n - 4.0 * uptake * self.n / max(s.n_kg_ha, 1), 0.0)
        self.p = max(self.p - 2.0 * uptake * self.p / max(s.p_kg_ha, 1), 0.0)
        self.k = max(self.k - 3.0 * uptake * self.k / max(s.k_kg_ha, 1), 0.0)
        self.hours += 1
        if s.irrigated and self.hours % (24 * 7) == 7:  # weekly fertigation through the drip line
            self.n, self.p, self.k = s.n_kg_ha, s.p_kg_ha, s.k_kg_ha
            self.ec = min(self.ec + 0.8, 4.0)
        leaching = (precipitation_mm + irrigation) / max(s.taw_mm, 1.0)
        self.ec = max(self.ec * (1 - 0.3 * leaching) - 0.002, 0.4)
        self.soil_temp_c += 0.15 * (temperature_c - 1.5 - self.soil_temp_c)
        return irrigation

    def readings(self) -> dict[str, float]:
        g = self.rng.gauss
        moisture = WILTING_PCT + (CAPACITY_PCT - WILTING_PCT) * self.water_mm / self.spec.taw_mm
        return {
            "soil_moisture_pct": round(moisture + g(0, 0.4), 2),
            "soil_temp_c": round(self.soil_temp_c + g(0, 0.2), 2),
            "ec_ds_m": round(max(self.ec + g(0, 0.03), 0.0), 3),
            "n_kg_ha": round(max(self.n + g(0, 1.0), 0.0), 1),
            "p_kg_ha": round(max(self.p + g(0, 1.0), 0.0), 1),
            "k_kg_ha": round(max(self.k + g(0, 1.0), 0.0), 1),
            "ph": round(self.spec.ph + g(0, 0.04), 2),
        }
