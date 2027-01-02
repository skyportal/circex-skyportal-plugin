"""The write gate: nothing reaches the database unless `live` is set."""

import sys
import types
from dataclasses import replace

import pytest
from circex.bot.skyportal_map import SourceUpsert

from skyportal_db import SkyPortalWriter, render_plan


class _Source:
    id, ra, dec = "GRB260604C", 224.4, 28.8


class _Point:
    def __init__(self, instrument_id=4, mjd=61195.0):
        self.obj_id, self.instrument_id, self.mjd = "GRB260604C", instrument_id, mjd
        self.filter, self.magsys = "ztfg", "ab"
        self.mag, self.magerr, self.limiting_mag = 19.5, 0.05, 20.1
        self.altdata = {"circex_circular_id": 44834}


async def test_dry_run_plans_but_writes_nothing():
    writer = SkyPortalWriter(live=False)
    await writer.write_source(None, _Source(), [1])
    assert [p["op"] for p in writer.plan] == ["source"]


async def test_photometry_is_grouped_by_instrument():
    """add_external_photometry takes one column-oriented payload per instrument."""
    writer = SkyPortalWriter(live=False)
    n = await writer.write_photometry(None, [_Point(4), _Point(4), _Point(7)], [1])
    assert n == 3
    payloads = [p["payload"] for p in writer.plan]
    assert sorted(p["instrument_id"] for p in payloads) == [4, 7]
    assert sorted(p["n"] for p in payloads) == [1, 2]


async def test_photometry_is_tagged_with_an_origin():
    """origin is part of SkyPortal's dedup index, so it must be set."""
    writer = SkyPortalWriter(live=False)
    await writer.write_photometry(None, [_Point()], [])
    assert writer.plan[0]["payload"]["origin"] == ["circex"]


async def test_writes_are_attributed_to_the_configured_user():
    assert SkyPortalWriter(user_id=42).user_id == 42


def test_render_plan_is_readable():
    assert "source" in render_plan([{"op": "source", "payload": {"id": "X"}}])


async def test_extraction_is_planned_but_not_written_in_dry_run():
    writer = SkyPortalWriter(live=False)
    await writer.write_extraction(None, "2026-06-04T20:20:37", 44834, {"event": "x"})
    assert [p["op"] for p in writer.plan] == ["extraction"]
    assert writer.plan[0]["payload"]["circular_id"] == 44834


async def test_photometry_and_extraction_share_one_origin():
    """Both are tagged by the same producer name, so they can be found together."""
    from skyportal_db import ORIGIN

    writer = SkyPortalWriter(live=False)
    await writer.write_photometry(None, [_Point()], [])
    assert writer.plan[0]["payload"]["origin"] == [ORIGIN]


ARCSEC = 1 / 3600
UPSERT = SourceUpsert("GRB261007A", 11.614167, -17.692222, position_error=ARCSEC)


async def test_a_new_source_keeps_its_error_and_a_held_one_is_sent_no_position():
    """post_source_async re-indexes a held object's healpix to any ra/dec posted."""
    writer = SkyPortalWriter(live=False)
    await writer.write_source(None, UPSERT, [1])
    await writer.write_source(None, replace(UPSERT, exists=True), [1])

    assert [p["payload"] for p in writer.plan] == [
        {
            "id": "GRB261007A",
            "ra": 11.614167,
            "dec": -17.692222,
            "ra_err": ARCSEC,
            "dec_err": ARCSEC,
            "group_ids": [1],
        },
        {"id": "GRB261007A", "group_ids": [1]},
    ]


class _MoveSession:
    """Answers the candidate lookup, then the object lookup."""

    def __init__(self, candidate, obj):
        self.answers = [candidate, obj]
        self.rolled_back = False

    async def flush(self):
        pass

    async def scalar(self, _stmt):
        return self.answers.pop(0)

    def begin_nested(self):
        session = self

        class Savepoint:
            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, *rest):
                session.rolled_back = exc_type is not None
                return False

        return Savepoint()


@pytest.fixture
def skyportal_stubs(monkeypatch):
    """The modules a live move imports; healpix fails for a dec of 99."""
    dropped = []

    class Query:
        def where(self, *a):
            return self

        def limit(self, *a):
            return self

    def lonlat_to_healpix(lon, lat):
        if lat.value == 99:
            raise ValueError("bad latitude")
        return (lon.value, lat.value)

    sa = types.ModuleType("sqlalchemy")
    sa.select = lambda *a: Query()
    models = types.ModuleType("skyportal.models")
    models.Candidate = models.Obj = types.SimpleNamespace(id=None, obj_id=None)
    source = types.ModuleType("skyportal.handlers.api.source")
    source.remove_obj_thumbnails = dropped.append
    ha = types.ModuleType("healpix_alchemy")
    ha.constants = types.SimpleNamespace(
        HPX=types.SimpleNamespace(lonlat_to_healpix=lonlat_to_healpix)
    )
    for name, module in {
        "sqlalchemy": sa,
        "skyportal.models": models,
        "skyportal.handlers.api.source": source,
        "healpix_alchemy": ha,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)
    return dropped


def _obj():
    return types.SimpleNamespace(ra=11.6137, dec=-17.6933, ra_err=None, dec_err=None, healpix=None)


async def test_a_live_move_updates_the_object_as_patch_does(skyportal_stubs):
    obj = _obj()
    moved = await SkyPortalWriter(live=True).move_source(_MoveSession(None, obj), UPSERT)

    assert moved
    assert (obj.ra, obj.dec, obj.ra_err, obj.dec_err) == (11.614167, -17.692222, ARCSEC, ARCSEC)
    assert obj.healpix == (11.614167, -17.692222)
    assert skyportal_stubs == ["GRB261007A"], "cutouts of the old field are dropped"


async def test_an_object_with_candidates_is_not_moved(skyportal_stubs):
    """SkyPortal refuses to move one; asking would only fail."""
    obj = _obj()
    moved = await SkyPortalWriter(live=True).move_source(_MoveSession(7, obj), UPSERT)

    assert not moved
    assert (obj.ra, obj.dec) == (11.6137, -17.6933)
    assert not skyportal_stubs


async def test_a_failed_move_is_undone_alone_and_does_not_raise(skyportal_stubs):
    """A refined position is not worth failing the circular over."""
    session = _MoveSession(None, _obj())
    moved = await SkyPortalWriter(live=True).move_source(session, replace(UPSERT, dec=99.0))

    assert not moved
    assert session.rolled_back
    assert not skyportal_stubs


def _row(id, circular_id, obj_id="GRB260604C"):
    return types.SimpleNamespace(id=id, obj_id=obj_id, altdata={"circex_circular_id": circular_id})


@pytest.mark.parametrize(("ids", "deleted"), [([11], [1, 2]), (None, [])])
async def test_a_circular_read_again_replaces_its_earlier_points(monkeypatch, ids, deleted):
    """A failed upload returns no ids, and must not cost the earlier points."""
    stored = [_row(1, 44834), _row(2, 44834), _row(3, 44835), _row(11, 44834)]
    stats, gone = [], []

    class Query:
        def where(self, *a):
            return self

    class Column:
        def in_(self, _values):
            return True

    class Session:
        async def scalar(self, _stmt):
            return None

        async def scalars(self, _stmt):
            result = types.SimpleNamespace(all=lambda: stored)
            return types.SimpleNamespace(unique=lambda: result)

        async def delete(self, row):
            gone.append(row.id)

        async def flush(self):
            pass

    async def add_external_photometry(*a, **kw):
        return ids, None

    async def full_update_phot_stats(_session, obj_ids):
        stats.extend(obj_ids)

    sa = types.ModuleType("sqlalchemy")
    sa.select = lambda *a: Query()
    models = types.ModuleType("skyportal.models")
    models.User = types.SimpleNamespace(id=None)
    models.Photometry = types.SimpleNamespace(obj_id=Column(), origin=None, owner_id=None)
    photometry = types.ModuleType("skyportal.handlers.api.photometry")
    photometry.add_external_photometry = add_external_photometry
    photometry.full_update_phot_stats = full_update_phot_stats
    for name, module in {
        "sqlalchemy": sa,
        "skyportal.models": models,
        "skyportal.handlers.api.photometry": photometry,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)

    await SkyPortalWriter(live=True).write_photometry(Session(), [_Point()], [1])

    assert gone == deleted
    assert stats == (["GRB260604C"] if deleted else [])
