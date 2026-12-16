"""GET /crop-coefficient-curve: the vertices of the season's Kc curve, or why there is none."""
from __future__ import annotations

from unittest.mock import MagicMock

import numpy as np
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.v1 import graph as graph_mod
from app.auth import SKIP_AUTH_PREFIXES
from app.planning import irrigation as irr
from app.services import crop_calendar as cc
from app.services import crop_coefficient as kc


def _get(**params) -> dict:
    app = FastAPI()
    app.include_router(graph_mod.router, prefix="/api/graph")
    app.dependency_overrides[graph_mod.get_neo4j_driver] = lambda: MagicMock()
    r = TestClient(app).get("/api/graph/crop-coefficient-curve", params=params)
    assert r.status_code == 200, r.text
    return r.json()


def _at(points, x):
    return float(np.interp(x, *zip(*points, strict=True)))


def test_the_route_is_reachable_like_the_other_reference_tables():
    assert SKIP_AUTH_PREFIXES["/api/graph/crop-coefficient-curve"] == {"GET"}


def test_durum_wheat_starts_at_its_initial_value_and_not_at_mid_season():
    body = _get(species="TRZDU", sowing="2026-11-21")
    assert (body["available"], body["reason"], body["basis"], body["confidence"]) == (True, None, "own_row", "medium")
    assert body["days"]["points"] == [[0, 0.7], [30, 0.7], [170, 1.15], [210, 1.15], [240, 0.25]]
    assert body["kcBeforeSowing"] == 0.7 and body["perennial"] is False


@pytest.mark.parametrize("slug", sorted(irr.load_stage_table()))
def test_the_day_points_are_the_planning_curve(slug):
    crop = irr.load_stage_table()[slug]
    points = kc.day_points(crop)
    assert [_at(points, d) for d in range(1, sum(crop.lengths) + 1)] == pytest.approx(irr.kc_curve(crop))


@pytest.mark.parametrize("code", ["TRZAX", "TRZDU", "HORVX"])
def test_cereals_also_advance_by_the_engines_degree_days(code):
    body = _get(species=code, sowing="2026-11-01")
    cal, t = cc.effective_calendar(body["species"]), body["thermal"]
    assert (t["baseTemp"], t["upperCutoff"], t["gddMethod"]) == (cal.tbase, cal.tupp, cc.GDD_METHOD)
    xs = [x for x, _ in t["points"]]
    assert xs == sorted(xs) and xs[0] == 0 and xs[-2:] == [cal.senescence, cal.maturity]
    assert [k for _, k in t["points"]] == [k for _, k in body["days"]["points"]]


def test_the_canopy_points_are_the_librarys():
    wheat, barley = cc.effective_calendar("wheat"), cc.effective_calendar("barley")
    assert (wheat.canopy_10pct, wheat.max_canopy) == (229, 1186)
    assert (barley.canopy_10pct, barley.max_canopy) == (255, 804)


def test_the_regional_calibration_reaches_the_thermal_curve():
    plain = _get(species="TRZAX", sowing="2026-11-01")["thermal"]["points"]
    local = _get(species="TRZAX", sowing="2026-11-01", lat=42.7, lon=-1.6)["thermal"]["points"]
    assert plain[-1] != local[-1]


def test_an_autumn_pea_uses_a_named_analogue_and_says_so():
    autumn = _get(species="PIBSX", sowing="2026-11-25")
    spring = _get(species="PIBSX", sowing="2026-03-10")
    assert (autumn["basis"], autumn["analogueOf"], autumn["confidence"]) == ("analogue", "VICFX", "low")
    assert autumn["days"]["points"] == [[0, 0.4], [90, 0.4], [135, 1.15], [175, 1.15], [235, 0.3]]
    assert (spring["basis"], spring["analogueOf"], spring["confidence"]) == ("own_row", None, "medium")
    assert spring["days"]["points"][-1][0] == 100
    assert autumn["thermal"] is None and spring["thermal"] is None


@pytest.mark.parametrize("code,ini,mid,end,total,analogue", [
    ("VICFX", 0.5, 1.15, 0.30, 235, None),
    ("VICSA", 0.4, 1.15, 0.55, 235, "VICFX"),
    ("LTHSA", 0.4, 1.15, 0.55, 235, "VICFX"),
    ("LENCU", 0.4, 1.10, 0.30, 170, None),
    ("CIEAR", 0.4, 1.00, 0.35, 170, "LENCU"),
    ("LIUUT", 0.35, 1.10, 0.25, 220, None),
    ("AVESA", 0.3, 1.15, 0.25, 200, None),
    ("TTLSS", 0.7, 1.15, 0.25, 240, "TRZAX"),
])
def test_autumn_rows(code, ini, mid, end, total, analogue):
    body = _get(species=code, sowing="2026-11-10")
    p = body["days"]["points"]
    assert (p[0][1], p[2][1], p[4][1], p[4][0]) == (ini, mid, end, total)
    assert body["analogueOf"] == analogue and body["confidence"] == ("low" if analogue else "medium")
    assert "FAO-56" in body["sources"][0]["detail"]


def test_a_row_of_the_other_season_is_low_confidence():
    body = _get(species="HELAN", sowing="2026-10-10")
    assert (body["available"], body["basis"], body["confidence"]) == (True, "other_season", "low")


@pytest.mark.parametrize("code,reason,perennial", [
    ("BRSNN", "no_stage_lengths", False), ("FAGES", "no_stage_lengths", False),
    ("OLVEU", "perennial", True), ("VITVI", "perennial", True), ("PRNDU", "perennial", True),
    ("MEDSA", "perennial", True), ("something-else", "unknown_species", None),
])
def test_no_curve_gives_a_reason_and_never_a_number(code, reason, perennial):
    body = _get(species=code, sowing="2026-11-10")
    assert (body["available"], body["reason"], body["perennial"]) == (False, reason, perennial)
    assert body["days"] is None and body["thermal"] is None and body["kcBeforeSowing"] is None


def test_without_a_sowing_date_there_is_no_curve():
    assert _get(species="TRZAX")["reason"] == "sowing_unknown"
    assert _get(species="OLVEU")["reason"] == "perennial"


def test_an_invalid_table_is_an_error_and_not_a_missing_crop(monkeypatch):
    def broken():
        raise ValueError("bad table")
    monkeypatch.setattr(kc, "load_seasonal_rows", broken)
    app = FastAPI()
    app.include_router(graph_mod.router, prefix="/api/graph")
    app.dependency_overrides[graph_mod.get_neo4j_driver] = lambda: MagicMock()
    r = TestClient(app).get("/api/graph/crop-coefficient-curve", params={"species": "TRZAX", "sowing": "2026-11-01"})
    assert r.status_code == 503
