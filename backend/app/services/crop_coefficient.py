"""The season's crop coefficient (Kc) curve of a species, as the vertices of a piecewise line.

One source of values: data/fao56_stage_lengths.yaml (FAO-56 Tables 11 and 12), the same file the
irrigation planning reads. FAO-56 draws the curve (eq. 66) from four stage lengths and three Kc.

Two axes for the same Kc:

* ``days`` after sowing: the Table 11 row of the season the crop was sown in.
* ``thermal`` (wheat, durum wheat, barley): degree days from sowing, from the yield engine's own
  calendar (``crop_calendar``). FAO-56 defines the stages by ground cover: the initial one ends at
  about 10 %, development ends at effective full cover, the late season starts with senescence.
  Placing its Kc on the engine's dates is our combination of both, not a published FAO-56 table.

A crop without a defensible row has no curve and a reason, never a default value.
"""
from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import date

import yaml

from app.planning.irrigation import (
    CropStages,
    _crop_stages,
    _parameters_path,
    load_stage_table,
)
from app.services import crop_calendar as cc
from app.species_registry import get_lifecycle, get_species_info, resolve_species

# ASSUMPTION: September to January is an autumn sowing, the rest of the year a spring one. The
# autumn rows used here print October or November, the spring ones March to May.
AUTUMN_MONTHS = frozenset({9, 10, 11, 12, 1})
SEASONS = ("autumn", "spring")
# Rows of the main table sown in autumn; every other one prints a spring planting date.
_MAIN_AUTUMN = frozenset({"TRZAX", "TRZDU", "HORVX"})


@dataclass(frozen=True)
class SeasonalRow:
    stages: CropStages
    analogue_of: str | None = None


def season_of(sowing: date) -> str:
    return "autumn" if sowing.month in AUTUMN_MONTHS else "spring"


def day_points(crop: CropStages) -> list[list[float]]:
    """The curve by days after sowing; constant before the first and after the last point."""
    ini, dev, mid, late = crop.lengths
    return _points(crop, 0, ini, ini + dev, ini + dev + mid, ini + dev + mid + late)


def _points(crop: CropStages, *xs: float) -> list[list[float]]:
    return [[x, k] for x, k in zip(
        xs, (crop.kc_ini, crop.kc_ini, crop.kc_mid, crop.kc_mid, crop.kc_end), strict=True)]


@functools.lru_cache(maxsize=1)
def load_seasonal_rows() -> dict[tuple[str, str], SeasonalRow]:
    """(species slug, season) -> row: the planning table's plus ``seasonal_rows``.

    Raises ValueError when an entry is invalid, repeated or not a registry species.
    """
    table = {
        (slug, "autumn" if crop.eppo in _MAIN_AUTUMN else "spring"): SeasonalRow(crop)
        for slug, crop in load_stage_table().items()
    }
    raw = yaml.safe_load(_parameters_path().read_text(encoding="utf-8")).get("seasonal_rows") or []
    for entry in raw:
        eppo, season = str(entry.get("eppo")), entry.get("season")
        slug, analogue = resolve_species(eppo), entry.get("analogue_of")
        if slug is None or season not in SEASONS:
            raise ValueError(f"seasonal_rows: {eppo} {season!r} is not a registry species and a season")
        if (slug, season) in table:
            raise ValueError(f"seasonal_rows: {eppo} repeats {season}")
        if analogue is not None and resolve_species(str(analogue)) is None:
            raise ValueError(f"seasonal_rows: {eppo} names an unknown analogue {analogue!r}")
        table[(slug, season)] = SeasonalRow(_crop_stages(eppo, entry), analogue)
    return table


def _thermal(slug: str, crop: CropStages, lat: float | None, lon: float | None, irrigation: str) -> dict | None:
    if slug not in cc.cereal_slugs():
        return None
    cal = cc.effective_calendar(slug, lat=lat, lon=lon, irrigation=cc._ENGINE_REGIME[irrigation])
    full = min(cal.max_canopy, cal.senescence)
    return {
        "baseTemp": cal.tbase, "upperCutoff": cal.tupp, "gddMethod": cc.GDD_METHOD, "origin": "sowing",
        "points": _points(crop, 0.0, min(cal.canopy_10pct, full), full, cal.senescence, cal.maturity),
    }


def _none(species: str | None, reason: str, perennial: bool | None) -> dict:
    return {"species": species, "available": False, "reason": reason, "perennial": perennial,
            "basis": None, "analogueOf": None, "confidence": None, "kcBeforeSowing": None,
            "days": None, "thermal": None, "sources": []}


def crop_coefficient_curve(species: str, sowing: date | None, *, lat: float | None = None,
                           lon: float | None = None, irrigation: str = "rainfed") -> dict:
    """The curve of ``species`` sown on ``sowing``, or ``available: false`` with its reason."""
    slug = resolve_species(species)
    if slug is None or get_species_info(slug) is None:
        return _none(None, "unknown_species", None)
    if get_lifecycle(slug) == "perennial":
        return _none(slug, "perennial", True)
    rows = load_seasonal_rows()
    if not any((slug, s) in rows for s in SEASONS):
        return _none(slug, "no_stage_lengths", False)
    if sowing is None:
        return _none(slug, "sowing_unknown", False)
    season = season_of(sowing)
    row = rows.get((slug, season))
    if row is None:
        row = rows[(slug, next(s for s in SEASONS if s != season))]
        basis = "other_season"
    else:
        basis = "analogue" if row.analogue_of else "own_row"
    crop = row.stages
    thermal = _thermal(slug, crop, lat, lon, irrigation)
    sources = [{"short": "FAO-56", "detail": crop.kc_source}]
    if thermal:
        sources.append({"short": "AquaCrop", "detail": "Degree days of each stage: the yield engine's calendar; "
                                                       "FAO-56 Kc placed on them by this platform"})
    return {
        "species": slug, "available": True, "reason": None, "perennial": False,
        "basis": basis, "analogueOf": row.analogue_of,
        "confidence": "medium" if basis == "own_row" else "low",
        # Bare soil evaporates like the initial stage (FAO-56 chapter 11), here its tabulated value.
        "kcBeforeSowing": crop.kc_ini,
        "days": {"points": day_points(crop)}, "thermal": thermal, "sources": sources,
    }
