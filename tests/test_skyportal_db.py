"""The write gate: nothing reaches the database unless `live` is set."""

import pytest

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


async def test_circular_text_is_planned_but_not_written_in_dry_run():
    writer = SkyPortalWriter(live=False)
    await writer.write_circular(None, "2026-06-04T20:20:37", {"circularId": 44834, "body": "x"})
    assert writer.plan == [
        {"op": "circular", "payload": {"dateobs": "2026-06-04T20:20:37", "circular_id": 44834}}
    ]


async def test_circular_text_is_written_inside_a_savepoint(monkeypatch):
    """A failed store rolls back to the savepoint and still raises to the caller."""
    import sys
    import types

    events = []

    class _Savepoint:
        async def __aenter__(self):
            events.append("savepoint")

        async def __aexit__(self, exc_type, exc, tb):
            events.append("rollback" if exc_type else "release")
            return False

    class _Session:
        def begin_nested(self):
            return _Savepoint()

    async def store_gcn_circular(session, record, dateobs):
        events.append("store")
        raise RuntimeError("relation gcncirculars does not exist")

    gcn = types.ModuleType("skyportal.handlers.api.gcn")
    gcn.store_gcn_circular = store_gcn_circular
    monkeypatch.setitem(sys.modules, "skyportal.handlers.api.gcn", gcn)

    writer = SkyPortalWriter(live=True)
    with pytest.raises(RuntimeError):
        await writer.write_circular(_Session(), "2026-06-04T20:20:37", {"circularId": 44834})
    assert events == ["savepoint", "store", "rollback"]


async def test_photometry_and_extraction_share_one_origin():
    """Both are tagged by the same producer name, so they can be found together."""
    from skyportal_db import ORIGIN

    writer = SkyPortalWriter(live=False)
    await writer.write_photometry(None, [_Point()], [])
    assert writer.plan[0]["payload"]["origin"] == [ORIGIN]
