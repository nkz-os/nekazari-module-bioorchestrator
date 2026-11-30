"""The platform SDK's crop table is generated from this repo's species registry: they must agree.

The SDK ships ``nkz_platform_sdk/data/crops.json``, built from ``data/species_registry.yaml`` by its
``scripts/generate_crops.py``. A species added or changed here without a new SDK release would make
the platform resolve crops differently from this module; this test fails until the SDK is republished.
Fallow is the only entry the SDK adds that is not a species.
"""
import json
from importlib import resources
from pathlib import Path

import pytest
import yaml

REGISTRY = Path(__file__).resolve().parents[1] / "data" / "species_registry.yaml"
FALLOW = {
    "key": "c_34007", "eppo": None, "aliases": [], "slug": "fallow", "name": "fallow",
    "scientific_name": None, "agrovoc": "http://aims.fao.org/aos/agrovoc/c_34007",
    "group": None, "lifecycle": None, "woody": False, "cover_only": False,
}


def registry_entries(species: dict) -> dict[str, dict]:
    """The SDK row each registry species must produce, by key (same mapping as the SDK generator)."""
    out = {}
    for slug, spec in species.items():
        eppo = spec["eppo_code"]
        out[eppo] = {
            "key": eppo,
            "eppo": eppo,
            "aliases": sorted(spec.get("eppo_aliases") or []),
            "slug": slug,
            "name": (spec.get("common_names") or {}).get("en") or slug.replace("_", " "),
            "scientific_name": spec.get("scientific_name"),
            "agrovoc": spec.get("agrovoc_uri"),
            "group": spec.get("crop_group"),
            "lifecycle": spec.get("lifecycle"),
            "woody": bool(spec.get("woody", False)),
            "cover_only": bool(spec.get("cover_only", False)),
        }
    return out


def mismatches(expected: dict[str, dict], sdk_rows: list[dict]) -> list[str]:
    """Human-readable differences between the registry's rows plus fallow and the SDK table."""
    sdk = {row["key"]: row for row in sdk_rows}
    wanted = {**expected, FALLOW["key"]: FALLOW}
    problems = [f"missing in SDK: {k}" for k in sorted(wanted.keys() - sdk.keys())]
    problems += [f"not in registry: {k}" for k in sorted(sdk.keys() - wanted.keys())]
    problems += [f"differs: {k}" for k in sorted(wanted.keys() & sdk.keys()) if wanted[k] != sdk[k]]
    if len(sdk) != len(sdk_rows):
        problems.append("duplicate key in SDK table")
    return problems


@pytest.fixture(scope="module")
def species() -> dict:
    return yaml.safe_load(REGISTRY.read_text(encoding="utf-8"))["species"]


@pytest.fixture(scope="module")
def sdk_rows() -> list[dict]:
    # A missing table is a failure, never a skip: it means the installed SDK predates the table.
    table = resources.files("nkz_platform_sdk") / "data" / "crops.json"
    assert table.is_file(), "installed nkz-platform-sdk has no data/crops.json (needs >= 0.24.0)"
    return json.loads(table.read_text(encoding="utf-8"))


def test_sdk_crop_table_matches_registry(species, sdk_rows):
    assert mismatches(registry_entries(species), sdk_rows) == []


def test_fallow_is_the_only_entry_not_in_registry(species, sdk_rows):
    extra = [row for row in sdk_rows if row["key"] not in registry_entries(species)]
    assert extra == [FALLOW]


def test_a_changed_species_is_reported(species, sdk_rows):
    # Negative control: the comparison must catch a registry edit the SDK has not picked up.
    slug = next(iter(species))
    changed = {**species, slug: {**species[slug], "lifecycle": "changed"}}
    assert mismatches(registry_entries(changed), sdk_rows) == [f"differs: {species[slug]['eppo_code']}"]


def test_a_new_species_is_reported(species, sdk_rows):
    added = {**species, "test_species": {"eppo_code": "TSTXX"}}
    assert mismatches(registry_entries(added), sdk_rows) == ["missing in SDK: TSTXX"]
