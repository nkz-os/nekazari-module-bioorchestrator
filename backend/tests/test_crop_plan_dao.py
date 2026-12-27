import httpx
import pytest
from fastapi import HTTPException

from app.graph.crop_plan import build_segment_entity
from app.graph.dao import GraphDAO


class _FakeOrion:
    def __init__(self):
        self.created = []
        self.patched = []
        self.entities = []
        self.fail_create_on_seq = None
        self.fail_query = None
        self.parcel_type = "AgriParcel"
        self.fail_read = None
        self.read = []
        # What actually landed per entity, with Orion semantics: PATCH /attrs only
        # updates attributes the entity already has; POST /attrs appends or overwrites.
        self.state = {}
    def _stored(self, eid):
        if eid not in self.state:
            seeded = next((e for e in self.entities if e.get("id") == eid), {})
            self.state[eid] = {k: v for k, v in seeded.items() if k != "id"}
        return self.state[eid]
    async def get_entity(self, eid, options=None):
        self.read.append(eid)
        if self.fail_read is not None:
            raise self.fail_read
        return {"id": eid, "type": self.parcel_type}
    async def create_entity(self, e):
        if self.fail_create_on_seq is not None and e["seq"]["value"] == self.fail_create_on_seq:
            raise httpx.ConnectError("boom")
        self.created.append(e)
    async def update_entity_attrs(self, eid, attrs):
        self.patched.append((eid, attrs))
        stored = self._stored(eid)
        stored.update({k: v for k, v in attrs.items() if k in stored})
    async def append_entity_attrs(self, eid, attrs):
        self.patched.append((eid, attrs))
        self._stored(eid).update(attrs)
    async def query_entities(self, **kw):
        if self.fail_query is not None:
            raise self.fail_query
        return self.entities
    async def close(self): pass


@pytest.fixture
def dao(monkeypatch):
    d = GraphDAO.__new__(GraphDAO)
    fake = _FakeOrion()
    import app.graph.dao as dao_mod
    monkeypatch.setattr(dao_mod, "OrionClient", lambda *a, **k: fake)
    return d, fake


@pytest.mark.asyncio
async def test_create_plan_creates_one_agricrop_per_segment_none_active(dao):
    d, fake = dao
    segs = [
        {"crop": "Vicia sativa", "role": "cover_crop", "sowing_window": ["2025-11-01", "2025-11-20"],
         "termination_method": "roller_crimper", "expected_termination": "2026-03-15"},
        {"crop": "Zea mays", "variety": "MAS 26 T", "role": "main_crop",
         "sowing_window": ["2026-04-10", "2026-05-01"], "termination_method": "harvest",
         "expected_termination": "2026-09-20"},
    ]
    out = await d.create_crop_plan("urn:ngsi-ld:AgriParcel:acmefarm:p-1", "2026", segs, "acmefarm")
    assert len(fake.created) == 2
    assert all(e["status"]["value"] == "planned" for e in fake.created)
    assert fake.created[0]["seq"]["value"] == 0 and fake.created[1]["seq"]["value"] == 1
    # the parcel is not touched at all: no season bounds copy, hasAgriCrop NOT patched (nothing active yet)
    parcel_patches = [p for p in fake.patched if p[0] == "urn:ngsi-ld:AgriParcel:acmefarm:p-1"]
    assert not parcel_patches
    assert not any("hasAgriCrop" in attrs for _, attrs in fake.patched)
    assert out["status"] == "committed" and len(out["segments"]) == 2


@pytest.mark.asyncio
async def test_create_plan_segment_transport_error_is_collected_not_aborted(dao):
    d, fake = dao
    fake.fail_create_on_seq = 0  # first segment raises a transport error
    segs = [
        {"crop": "Vicia sativa", "role": "cover_crop", "sowing_window": ["2025-11-01", "2025-11-20"],
         "termination_method": "roller_crimper", "expected_termination": "2026-03-15"},
        {"crop": "Zea mays", "variety": "MAS 26 T", "role": "main_crop",
         "sowing_window": ["2026-04-10", "2026-05-01"], "termination_method": "harvest",
         "expected_termination": "2026-09-20"},
    ]
    # Must not raise — a transport error on one segment cannot abort the batch.
    out = await d.create_crop_plan("urn:ngsi-ld:AgriParcel:acmefarm:p-1", "2026", segs, "acmefarm")

    assert out["status"] == "committed"
    # seq 0 failed and was collected as a warning, never created
    assert any(w.get("seq") == 0 and "boom" in w.get("error", "") for w in out["warnings"])
    # seq 1 succeeded despite seq 0's failure
    assert len(fake.created) == 1
    assert fake.created[0]["seq"]["value"] == 1
    assert len(out["segments"]) == 1


@pytest.mark.asyncio
async def test_create_plan_409_appends_attrs_the_existing_entity_lacks(dao):
    d, fake = dao
    parcel = "urn:ngsi-ld:AgriParcel:acmefarm:p-1"
    seg = {"crop": "Zea mays", "role": "main_crop", "sowing_window": ["2026-04-10", "2026-05-01"],
           "termination_method": "harvest", "expected_termination": "2026-09-20"}
    built = build_segment_entity("acmefarm", parcel, "2026", 0, seg)
    assert "cropLifecycle" in built  # the attribute this regression is about
    eid = built["id"]
    # An earlier commit left the segment without cropLifecycle.
    fake.entities = [{"id": eid, "seq": 0, "status": "planned"}]

    async def conflict(entity):
        request = httpx.Request("POST", "http://orion.test/ngsi-ld/v1/entities")
        raise httpx.HTTPStatusError("Conflict", request=request,
                                    response=httpx.Response(409, request=request))

    calls = []
    append, update = fake.append_entity_attrs, fake.update_entity_attrs

    async def spy_append(entity_id, attrs):
        calls.append(("append", entity_id, attrs))
        await append(entity_id, attrs)

    async def spy_update(entity_id, attrs):
        calls.append(("update", entity_id, attrs))
        await update(entity_id, attrs)

    fake.create_entity = conflict
    fake.append_entity_attrs = spy_append
    fake.update_entity_attrs = spy_update

    out = await d.create_crop_plan(parcel, "2026", [seg], "acmefarm")

    # PATCH /attrs drops attributes the entity lacks, so the 409 path must append.
    assert [c[0] for c in calls] == ["append"]
    assert calls[0][1] == eid
    assert calls[0][2]["cropLifecycle"] == built["cropLifecycle"]
    assert fake.state[eid]["cropLifecycle"] == built["cropLifecycle"]
    assert out["segments"] == [eid] and out["warnings"] == []


@pytest.mark.asyncio
async def test_create_plan_includes_sanity_warnings_in_output(dao):
    d, _fake = dao
    segs = [
        {"crop": "Vicia sativa", "role": "bogus_role", "sowing_window": ["2025-11-01", "2025-12-20"],
         "termination_method": "roller_crimper", "expected_termination": "2026-03-15"},
        {"crop": "Zea mays", "variety": "MAS 26 T", "role": "main_crop",
         "sowing_window": ["2025-12-01", "2026-05-01"], "termination_method": "bogus_method",
         "expected_termination": "2026-09-20"},
    ]
    out = await d.create_crop_plan("urn:ngsi-ld:AgriParcel:acmefarm:p-1", "2026", segs, "acmefarm")

    # never blocks — segments still committed
    assert out["status"] == "committed"
    assert len(out["segments"]) == 2

    types = {w.get("type") for w in out["warnings"]}
    assert "invalid_role" in types
    assert "invalid_termination_method" in types
    assert "window_overlap" in types


@pytest.mark.asyncio
async def test_get_crop_plan_orders_by_seq_and_resolves_active(dao):
    d, fake = dao
    fake.entities = [
        {"id": "urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:1", "seq": 1, "status": "planned"},
        {"id": "urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:0", "seq": 0, "status": "active"},
    ]
    out = await d.get_crop_plan("urn:ngsi-ld:AgriParcel:acmefarm:p-1", "2026", "acmefarm")

    assert [s["seq"] for s in out["segments"]] == [0, 1]
    assert out["active"] == "urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:0"


@pytest.mark.asyncio
async def test_advance_activates_target_demotes_prior_patches_hasagricrop(dao):
    d, fake = dao
    # prior active = seg 0 (cover_crop, roller_crimper); advancing to seg 1 (main, harvest)
    fake.entities = [
        {"id": "urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:0", "seq": 0, "status": "active",
         "terminationMethod": "roller_crimper"},
        {"id": "urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:1", "seq": 1, "status": "planned",
         "terminationMethod": "harvest"},
    ]
    out = await d.advance_segment("urn:ngsi-ld:AgriParcel:acmefarm:p-1", "2026", 1, "2026-04-15", "acmefarm")
    patched = {eid: attrs for eid, attrs in fake.patched}
    # target activated with real plantingDate
    tgt = patched["urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:1"]
    assert tgt["status"]["value"] == "active"
    assert tgt["plantingDate"]["value"]["@value"] == "2026-04-15"
    assert tgt["plantingDateSource"] == {"type": "Property", "value": "manual"}
    # prior demoted: roller_crimper -> terminated, terminationDate set
    prior = patched["urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:0"]
    assert prior["status"]["value"] == "terminated"
    assert prior["terminationDate"]["value"]["@value"] == "2026-04-15"
    # parcel hasAgriCrop -> target
    parcel = patched["urn:ngsi-ld:AgriParcel:acmefarm:p-1"]
    assert parcel["hasAgriCrop"]["object"] == "urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:1"
    assert out["status"] == "advanced"


@pytest.mark.asyncio
async def test_advance_declared_dates_land_on_segments_without_those_attributes(dao):
    d, fake = dao
    # A planned segment has no plantingDate/plantingDateSource and the active one no
    # terminationDate: PATCH /attrs would drop them (notUpdated), so they must be appended.
    fake.entities = [
        {"id": "urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:0", "seq": 0, "status": "active",
         "terminationMethod": "roller_crimper"},
        {"id": "urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:1", "seq": 1, "status": "planned",
         "terminationMethod": "harvest"},
    ]
    await d.advance_segment("urn:ngsi-ld:AgriParcel:acmefarm:p-1", "2026", 1, "2026-04-15", "acmefarm")

    target = fake.state["urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:1"]
    assert target["status"]["value"] == "active"
    assert target["plantingDate"]["value"]["@value"] == "2026-04-15"
    assert target["plantingDateSource"] == {"type": "Property", "value": "manual"}
    prior = fake.state["urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:0"]
    assert prior["terminationDate"]["value"]["@value"] == "2026-04-15"


@pytest.mark.asyncio
async def test_advance_aborts_if_active_query_fails(dao):
    d, fake = dao
    fake.fail_query = Exception("orion down")

    with pytest.raises(HTTPException):
        await d.advance_segment("urn:ngsi-ld:AgriParcel:acmefarm:p-1", "2026", 1, "2026-04-15", "acmefarm")

    # target must NOT have been activated, and parcel hasAgriCrop must NOT have been patched —
    # failing safe means we never proceed past an unreadable "currently active" state.
    assert not any(
        attrs.get("status", {}).get("value") == "active" or "hasAgriCrop" in attrs
        for _, attrs in fake.patched
    )
    assert fake.patched == []


@pytest.mark.asyncio
async def test_get_crop_plan_unwraps_typed_literal_dates(dao):
    """keyValues returns date attrs as RDF typed literals ({"@type":"Date",
    "@value":"…"}); the read path must return plain strings so the frontend
    does not render an object (React invariant #31)."""
    d, fake = dao
    fake.entities = [
        {
            "id": "urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:0",
            "type": "AgriCrop",
            "seq": 0,
            "status": "planned",
            "sowingWindowStart": {"@type": "Date", "@value": "2025-11-01"},
            "sowingWindowEnd": {"@type": "Date", "@value": "2025-11-20"},
            "expectedTerminationDate": {"@type": "Date", "@value": "2026-03-15"},
        },
    ]
    out = await d.get_crop_plan("urn:ngsi-ld:AgriParcel:acmefarm:p-1", "2026", "acmefarm")
    seg = out["segments"][0]
    assert seg["sowingWindowStart"] == "2025-11-01"
    assert seg["sowingWindowEnd"] == "2025-11-20"
    assert seg["expectedTerminationDate"] == "2026-03-15"
    # Scalar attrs must pass through untouched (no str()-coercion of ints).
    assert seg["seq"] == 0


PARCEL = "urn:ngsi-ld:AgriParcel:acmefarm:p-1"
SEGMENTS = [{"crop": "Zea mays", "role": "main_crop"}]


async def _create(d, parcel_id, season="2026"):
    return await d.create_crop_plan(parcel_id, season, SEGMENTS, "acmefarm")


async def _advance(d, parcel_id, season="2026"):
    return await d.advance_segment(parcel_id, season, 0, "2026-04-15", "acmefarm")


def _status_error(code):
    request = httpx.Request("GET", "http://orion.test/ngsi-ld/v1/entities/x")
    return httpx.HTTPStatusError("x", request=request, response=httpx.Response(code, request=request))


both_writes = pytest.mark.parametrize("write", [_create, _advance])


@both_writes
@pytest.mark.parametrize("parcel_id", [
    "urn:ngsi-ld:Device:acmefarm:d-1", "urn:ngsi-ld:AgriCrop:acmefarm:c-1", "urn:x", "",
    f"{PARCEL}/../../subscriptions/s-1", f'{PARCEL}";status=="active', f"{PARCEL}\n", 7, None])
@pytest.mark.asyncio
async def test_plan_writes_refuse_other_ids(dao, write, parcel_id):
    d, fake = dao
    with pytest.raises(HTTPException) as refused:
        await write(d, parcel_id)
    assert refused.value.status_code == 422
    assert (fake.read, fake.created, fake.patched) == ([], [], [])


@both_writes
@pytest.mark.parametrize("stored", ["Device", "nkz:Other", ["AgriParcel", "Device"], [], None])
@pytest.mark.asyncio
async def test_plan_writes_refuse_an_entity_that_is_not_a_parcel(dao, write, stored):
    d, fake = dao
    fake.parcel_type = stored
    with pytest.raises(HTTPException) as refused:
        await write(d, PARCEL)
    assert refused.value.status_code == 404
    assert (fake.created, fake.patched) == ([], [])


@both_writes
@pytest.mark.parametrize("failure, status", [
    (_status_error(404), 404), (_status_error(500), 502), (httpx.ConnectError("down"), 502)])
@pytest.mark.asyncio
async def test_plan_writes_stop_when_the_parcel_is_not_read(dao, write, failure, status):
    d, fake = dao
    fake.fail_read = failure
    with pytest.raises(HTTPException) as refused:
        await write(d, PARCEL)
    assert refused.value.status_code == status
    assert (fake.created, fake.patched) == ([], [])


@both_writes
@pytest.mark.parametrize("stored", [
    "AgriParcel", ["AgriParcel"], "sdm:AgriParcel", "https://smartdatamodels.org/dataModel.Agrifood/AgriParcel"])
@pytest.mark.parametrize("parcel_id", [PARCEL, "acmefarm:p-1", "AgriParcel:acmefarm:p-1"])
@pytest.mark.asyncio
async def test_plan_writes_accept_a_parcel(dao, write, stored, parcel_id):
    d, fake = dao
    fake.parcel_type = stored
    await write(d, parcel_id)
    assert fake.read == [PARCEL]
    assert fake.created or fake.patched


@both_writes
@pytest.mark.parametrize("season", [
    "x/../urn:ngsi-ld:Device:d1/attrs?", "2026/..", "2026?x=1", "2026#a", "%2e%2e", '2026"|status=="active',
    "2026:1", "2026\n", "", "x" * 33, ["2026"], {"a": 1}, None])
@pytest.mark.asyncio
async def test_plan_writes_refuse_other_seasons(dao, write, season):
    d, fake = dao
    with pytest.raises(HTTPException) as refused:
        await write(d, PARCEL, season)
    assert refused.value.status_code == 422
    assert (fake.read, fake.created, fake.patched) == ([], [], [])


@both_writes
@pytest.mark.parametrize("season", ["2026", "2025-2026", "autumn_2026", 2026])
@pytest.mark.asyncio
async def test_plan_writes_accept_a_campaign_id(dao, write, season):
    d, fake = dao
    await write(d, PARCEL, season)
    ids = [e["id"] for e in fake.created] or [eid for eid, _ in fake.patched]
    assert f"urn:ngsi-ld:AgriCrop:acmefarm:p-1:{season}:0" in ids


@pytest.mark.parametrize("prior_id", [
    "urn:ngsi-ld:AgriCrop:x/../urn:ngsi-ld:Device:d1/attrs?", "urn:ngsi-ld:Device:d1", "c-1", None])
@pytest.mark.asyncio
async def test_advance_stops_at_a_malformed_active_segment(dao, prior_id):
    d, fake = dao
    fake.entities = [{"id": "urn:ngsi-ld:AgriCrop:acmefarm:p-1:2026:1", "status": "active"},
                     {"id": prior_id, "status": "active"}]
    with pytest.raises(HTTPException) as refused:
        await _advance(d, PARCEL)
    assert refused.value.status_code == 502
    assert fake.patched == []
