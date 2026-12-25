"""What one circular plans to write, in dry run and without a database."""

import sys
import types
from dataclasses import dataclass, field, replace
from typing import Any

import pytest
from circex.bot.skyportal_map import PhotometryPoint, SkyPortalActions, SourceUpsert

import gcn_event
import main
import pipeline
from skyportal_db import SkyPortalWriter

# One circular's record; the match below carries the same time, so nothing
# is re-aggregated.
RECORDS = [{"circularId": 1, "createdOn": 1_796_000_000_000, "subject": "s"}]


@dataclass
class Source:
    id: str
    ra: float = 2.76
    dec: float = -51.05


@dataclass
class Point:
    obj_id: str
    filter: str = "sdssr"
    instrument_id: int = 4
    mjd: float = 61375.4
    magsys: str = "ab"
    altdata: dict = field(default_factory=dict)
    mag: float | None = 19.1
    magerr: float | None = 0.1
    limiting_mag: float | None = None


@dataclass
class Extraction:
    circular_id: int = 1
    retraction: bool = False
    event: Any = None
    localization: Any = None
    classification: Any = None
    photometry: list = field(default_factory=list)
    extraction_meta: Any = field(
        default_factory=lambda: types.SimpleNamespace(extractor="regex-v1", notes=[])
    )


def actions(**fields):
    """Circex's SkyPortalActions as of candidates, without `retracted_ids` unless given.

    Tests built on these run against a circex of that age (circex_before_routing).
    """
    base = {
        "source": None,
        "candidate_sources": (),
        "photometry": [],
        "redshift": None,
        "candidate_redshifts": (),
        "source_aliases": (),
        "existing_targets": (),
        "skipped_reasons": (),
        "comments": [],
        "extractions": (Extraction(),),
    }
    return types.SimpleNamespace(**{**base, **fields})


@pytest.fixture(autouse=True)
def stored(monkeypatch):
    """SkyPortal's sources by id, as the lookup reads them: only the ids circex
    may ask about are read. Empty unless filled."""
    held = {}

    async def lookup(session, actions):
        ids = pipeline._lookup_ids(actions)
        return {obj_id: record for obj_id, record in held.items() if obj_id in ids}

    monkeypatch.setattr(pipeline, "stored_sources", lookup)
    return held


@pytest.fixture(autouse=True)
def linked(monkeypatch):
    """The event's GcnEventObj sources by the id circex names, as counterpart_id
    finds them. Empty unless filled: every source keeps its own id."""
    links = {}

    async def counterpart_id(session, match, names, obj_id):
        return links.get(obj_id, obj_id)

    monkeypatch.setattr(gcn_event, "counterpart_id", counterpart_id)
    return links


@pytest.fixture
def circex_before_routing(monkeypatch):
    """A circex whose actions predate routing has no routing helpers either."""
    monkeypatch.setitem(sys.modules, "circex.consume.routing", None)


async def run(cfg, built):
    writer = SkyPortalWriter(live=False)
    match = gcn_event.EventMatch(dateobs=pipeline._trigger_time(RECORDS), localizations=["fermi"])
    result = await pipeline.process_circular(
        RECORDS[0],
        session=None,
        extractor=None,
        writer=writer,
        fetch=None,
        cfg=cfg,
        prepared=(RECORDS, built),
        match=match,
    )
    return result, writer.plan


def ops(plan, op):
    return [p["payload"] for p in plan if p["op"] == op]


@pytest.mark.usefixtures("circex_before_routing")
async def test_a_candidates_only_circular_writes_each_candidate(cfg):
    """GCN 46404: two GOTO sources in a Fermi box, so no source for the event."""
    built = actions(
        candidate_sources=(Source("AT2026alij"),),
        photometry=[Point("AT2026alij"), Point("AT2026alij", mjd=61375.5)],
        source_aliases=("GRB261201A",),
    )
    result, plan = await run(cfg, built)

    assert result.status == "posted"
    assert result.obj_id == "AT2026alij"
    assert [s["id"] for s in ops(plan, "source")] == ["AT2026alij"]
    assert [(p["obj_id"], p["n"]) for p in ops(plan, "photometry")] == [("AT2026alij", 2)]
    # proposed for vetting, like any other candidate the event turns up
    assert [(o["source_id"], o["status"]) for o in ops(plan, "gcn_event_obj")] == [
        ("AT2026alij", "pending")
    ]
    assert "Candidate source `AT2026alij`" in ops(plan, "comment")[0]["text"]


@pytest.mark.usefixtures("circex_before_routing")
async def test_photometry_for_an_id_nothing_creates_is_not_written(cfg):
    """GCN 41431 keys rows to GOTO25fzq, which no gathered circular places.

    SkyPortal refuses photometry for an object that does not exist, and the
    refusal would fail the whole circular.
    """
    built = actions(
        source=Source("GRB250818B"),
        photometry=[Point("GRB250818B"), Point("GOTO25fzq"), Point("GOTO25fzq", mjd=61375.5)],
        source_aliases=("GRB250818B",),
    )
    result, plan = await run(cfg, built)

    assert [p["obj_id"] for p in ops(plan, "photometry")] == ["GRB250818B"]
    assert result.photometry == 1
    assert "2 photometry row(s): no source for GOTO25fzq" in ops(plan, "comment")[0]["text"]


@pytest.mark.usefixtures("circex_before_routing")
async def test_photometry_for_an_existing_target_is_written(cfg):
    built = actions(
        source=Source("GRB250818B"),
        photometry=[Point("GRB250818B"), Point("GOTO25fzq")],
        existing_targets=("GOTO25fzq",),
    )
    _, plan = await run(cfg, built)

    assert sorted(p["obj_id"] for p in ops(plan, "photometry")) == ["GOTO25fzq", "GRB250818B"]


@pytest.mark.usefixtures("circex_before_routing")
async def test_redshifts_go_to_whichever_source_takes_them(cfg):
    """With no event source the event's redshift goes to its canonical id, and
    only when that already exists; a candidate's goes to the candidate."""
    built = actions(
        candidate_sources=(Source("AT2026alij"),),
        redshift=(0.32, 0.01),
        candidate_redshifts=(("AT2026alij", 0.1, None), ("AT2026alhu", 0.2, None)),
        source_aliases=("GRB261201A",),
        existing_targets=("GRB261201A",),
    )
    _, plan = await run(cfg, built)

    assert [(r["obj_id"], r["redshift"]) for r in ops(plan, "redshift")] == [
        ("GRB261201A", 0.32),
        ("AT2026alij", 0.1),
    ]
    assert "redshift z = 0.2: no source for AT2026alhu" in ops(plan, "comment")[0]["text"]


@pytest.mark.usefixtures("circex_before_routing")
async def test_a_retraction_without_a_source_flags_the_event_photometry(cfg):
    """GCN 45503 withdrew GCN 45501's counterpart. A retraction leaves the event
    with no source, which used to stop the circular before anything was flagged.
    Without circex's `retracted_ids` the event's canonical id stands in."""
    built = actions(
        source_aliases=("GRB260903A", "sb26090302"),
        extractions=(Extraction(circular_id=45503, retraction=True),),
    )
    result, plan = await run(cfg, built)

    assert result.status == "posted"
    assert result.obj_id == "GRB260903A"
    assert ops(plan, "reject_photometry") == [
        {"obj_id": "GRB260903A", "explanation": "Counterpart retracted by GCN 45503."}
    ]
    assert not ops(plan, "source") and not ops(plan, "photometry")
    assert not ops(plan, "gcn_event_obj")
    assert "`GRB260903A` marked unreliable" in ops(plan, "comment")[0]["text"]


@pytest.mark.usefixtures("circex_before_routing")
@pytest.mark.parametrize(
    ("named", "rejected"),
    [
        (("GRB260903A", "AT2026xyz"), ["GRB260903A", "AT2026xyz"]),
        ((), []),  # circex found nothing posted to withdraw
    ],
)
async def test_circex_names_what_a_retraction_withdraws(cfg, named, rejected):
    built = actions(
        source_aliases=("GRB260903A",),
        extractions=(Extraction(circular_id=45503, retraction=True),),
        retracted_ids=named,
    )
    _, plan = await run(cfg, built)

    assert [r["obj_id"] for r in ops(plan, "reject_photometry")] == rejected


def test_only_a_circular_with_something_to_write_resolves_its_event():
    assert pipeline.has_writes(actions(candidate_sources=(Source("AT2026alij"),)))
    assert pipeline.has_writes(
        actions(extractions=(Extraction(retraction=True),), source_aliases=("GRB260903A",))
    )
    # a candidate named without a position has no source to take its rows
    assert not pipeline.has_writes(actions(photometry=[Point("AT2026alhu")]))


# --- sources SkyPortal already holds ---------------------------------------

ARCSEC = 1 / 3600
# GRB 261007A's afterglow, and the 20-arcsec EP position near it.
AFTERGLOW = (11.614167, -17.692222)
EP_POSITION = (11.6137, -17.6933)


def upsert(obj_id, position=AFTERGLOW, error=ARCSEC):
    return SourceUpsert(
        obj_id, *position, group_ids=[1988], refined=True, position_error=error, error_stated=True
    )


def point(obj_id):
    return PhotometryPoint(
        obj_id=obj_id,
        mjd=61320.3,
        filter="sdssr",
        magsys="ab",
        instrument_id=4,
        mag=19.1,
        magerr=0.1,
        limiting_mag=None,
    )


def circex_actions(**fields):
    """Circex's own SkyPortalActions, which routing rebuilds with `replace`."""
    base = {
        "source": None,
        "photometry": [],
        "redshift": None,
        "comments": [],
        "skipped_rows": 0,
        "extractions": (Extraction(),),
    }
    return SkyPortalActions(**{**base, **fields})


def held(position=EP_POSITION, error=20 * ARCSEC):
    return {"ra": position[0], "dec": position[1], "ra_err": error, "dec_err": error}


async def test_an_event_held_under_another_name_is_written_there(cfg, stored):
    """GCN 45837 names GRB 261007A / EP261007a. With EP261007a on SkyPortal,
    writing under the canonical GRB name would split the event in two."""
    stored["EP261007a"] = held()
    built = circex_actions(
        source=upsert("GRB261007A"),
        photometry=[point("GRB261007A")],
        redshift=(2.101, None),
        source_aliases=("GRB261007A", "EP261007a", "sb26100701"),
    )
    _, plan = await run(cfg, built)

    assert [s["id"] for s in ops(plan, "source")] == ["EP261007a"]
    assert [p["obj_id"] for p in ops(plan, "photometry")] == ["EP261007a"]
    assert [r["obj_id"] for r in ops(plan, "redshift")] == ["EP261007a"]
    assert [o["source_id"] for o in ops(plan, "gcn_event_obj")] == ["EP261007a"]


async def test_a_follow_up_redshift_reaches_the_source_an_earlier_circular_created(cfg, stored):
    """GCN 46419 gives GRB 261205A's redshift with only a 0.26-degree LAT box,
    so it creates no source; an earlier circular placed GRB261205A."""
    built = circex_actions(redshift=(4.322, None), source_aliases=("GRB261205A",))
    assert not pipeline.has_writes(pipeline.route_to_stored(built, {}, 46419))

    stored["GRB261205A"] = held()
    result, plan = await run(cfg, built)

    assert (result.status, result.obj_id) == ("posted", "GRB261205A")
    assert ops(plan, "redshift") == [
        {"obj_id": "GRB261205A", "redshift": 4.322, "redshift_error": None}
    ]
    assert not ops(plan, "source")


@pytest.mark.parametrize(
    ("stored_error", "moves"),
    [
        (20 * ARCSEC, True),  # the afterglow refines the EP position
        (ARCSEC, False),  # no better than the one in place
        (None, False),  # nothing says how good the stored one is
    ],
)
async def test_a_held_source_moves_only_onto_a_strictly_better_position(
    cfg, stored, stored_error, moves
):
    """A held source is posted without ra/dec: post_source_async would keep its
    position but re-index its healpix to the one posted."""
    stored["GRB261007A"] = held(error=stored_error)
    built = circex_actions(source=upsert("GRB261007A"), source_aliases=("GRB261007A",))
    _, plan = await run(cfg, built)

    assert ops(plan, "source") == [{"id": "GRB261007A", "group_ids": [1988]}]
    expected = {"id": "GRB261007A", "ra": AFTERGLOW[0], "dec": AFTERGLOW[1]}
    expected.update(ra_err=ARCSEC, dec_err=ARCSEC)
    assert ops(plan, "move_source") == ([expected] if moves else [])
    comment = ops(plan, "comment")[0]["text"]
    if moves:
        assert f"Source `GRB261007A` moved to RA={AFTERGLOW[0]}" in comment
    else:
        assert "Source `GRB261007A`, already on SkyPortal, kept in place" in comment


def test_a_retraction_lets_the_counterpart_found_instead_move_the_source(stored):
    """GCN 41696 withdraws one 0.5-arcsec candidate and reports another to the
    same accuracy: the source may sit on the withdrawn one."""
    stored["GRB250101A"] = held(position=(10.0, 20.0), error=0.5 * ARCSEC)
    built = circex_actions(
        source=upsert("GRB250101A", position=(10.0, 20.01), error=0.5 * ARCSEC),
        source_aliases=("GRB250101A",),
        retracted_ids=("GRB250101A",),
        extractions=(Extraction(circular_id=41696, retraction=True),),
    )

    assert pipeline.route_to_stored(built, stored, 41696).source.refined
    # only the retracting circular itself: another one is held to the stored error
    assert not pipeline.route_to_stored(built, stored, 41697).source.refined


def located(p, circular_id, **fields):
    """A point keyed to the circular that reported it, as circex keys its rows."""
    return replace(p, altdata={"circex_circular_id": circular_id}, **fields)


async def test_a_candidate_held_under_another_name_is_not_created_again(cfg, stored):
    """GCN 42677 created ZTF25aceekwp; GCN 42722 lists the same transient as AT
    2025adhu, 0.17 arcsec away. Only AT2025adhu was read, so it was created too."""
    stored["ZTF25aceekwp"] = held(position=(181.804049, 55.653636), error=ARCSEC)
    built = circex_actions(
        candidate_sources=(upsert("AT2025adhu", position=(181.8041, 55.6536)),),
        candidate_aliases=(("ZTF25aceekwp", "AT2025adhu"),),
        photometry=[point("AT2025adhu")],
        source_aliases=("S251112cm",),
    )
    _, plan = await run(cfg, built)

    assert not ops(plan, "source")
    assert [p["obj_id"] for p in ops(plan, "photometry")] == ["ZTF25aceekwp"]


async def test_an_event_circulars_rows_reach_the_one_candidate_skyportal_holds(cfg, stored):
    """GCN 41103 names AT 2025rhc alone, which no gathered circular places, and
    GRB 250716A has no source: AT2025rhc was not read, so the rows went nowhere."""
    stored["AT2025rhc"] = held()
    built = circex_actions(
        photometry=[
            located(point("GRB250716A"), 41103),
            located(point("GRB250716A"), 41103, mjd=61320.4),
        ],
        source_aliases=("GRB250716A",),
        sole_candidates=((41103, "AT2025rhc"),),
    )
    result, plan = await run(cfg, built)

    assert (result.status, result.obj_id) == ("posted", "AT2025rhc")
    assert [(p["obj_id"], p["n"]) for p in ops(plan, "photometry")] == [("AT2025rhc", 2)]


async def test_a_candidate_created_here_takes_the_event_rows_with_nothing_held(cfg):
    """GCN 44026 detects AT 2026fpm, which GCN 44023 places, in g, r and z. With
    nothing on SkyPortal yet routing was skipped, and the rows, keyed to
    IceCube-260315A, were dropped."""
    built = circex_actions(
        candidate_sources=(upsert("AT2026fpm", position=(176.158292, -2.60375)),),
        photometry=[
            located(point("IceCube-260315A"), 44026, filter=band)
            for band in ("sdssg", "sdssr", "sdssz")
        ],
        source_aliases=("IceCube-260315A",),
        sole_candidates=((44026, "AT2026fpm"),),
    )
    _, plan = await run(cfg, built)

    assert [s["id"] for s in ops(plan, "source")] == ["AT2026fpm"]
    assert [(p["obj_id"], p["n"]) for p in ops(plan, "photometry")] == [("AT2026fpm", 3)]


@pytest.fixture
def sessions(monkeypatch):
    """baselayer's session factory for handle_record, with no database behind it."""

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    models = types.ModuleType("baselayer.app.models")
    models.async_plain_session_factory = Session
    app = types.ModuleType("baselayer.app")
    app.models = models
    monkeypatch.setitem(sys.modules, "baselayer", types.ModuleType("baselayer"))
    monkeypatch.setitem(sys.modules, "baselayer.app", app)
    monkeypatch.setitem(sys.modules, "baselayer.app.models", models)


# GRB 260310A's GBM box, and a radio circular placing AT2026fgk: after GCN 44045
# moved GRB260310A onto AT2026fgk, GCN 44160's gather places the counterpart but
# not the burst.
GRB260310A = [
    {
        "circularId": 44160,
        "createdOn": 1_774_600_000_000,
        "eventId": "GRB 260310A",
        "subject": "GRB 260310A / AT 2026fgk: radio detection with the VLA",
        "body": "",
    },
    {
        "circularId": 43975,
        "createdOn": 1_773_200_000_000,
        "eventId": "GRB 260310A",
        "subject": "GRB 260310A: Fermi GBM Final Real-time Localization",
        "body": "",
    },
]


class Grb260310aExtractor:
    """What the extraction says of each circular, so the test needs no model."""

    extractor_id = "stub"

    def extract(self, circular):
        from circex.schema import (
            CircularExtraction,
            ExtractionMeta,
            Localization,
            PhotometryExt,
            Redshift,
        )

        fields = {
            43975: {"localization": Localization(ra=213.6, dec=78.7, ra_dec_error=4.3)},
            44160: {
                "localization": Localization(ra=219.31726, dec=71.84176),
                "photometry": [
                    PhotometryExt(
                        filter="r", bandpass="sdssr", mag=18.3, mag_error=0.1, obs_mjd=61126.3
                    )
                ],
                "redshift": Redshift(redshift=0.11, redshift_measure="photometric"),
            },
        }.get(circular.circular_id, {})
        return CircularExtraction(
            circular_id=circular.circular_id,
            extraction_meta=ExtractionMeta(extractor="stub"),
            **fields,
        )


async def test_a_candidate_on_the_events_held_source_is_the_event(
    cfg, stored, monkeypatch, sessions
):
    """With GRB260310A held at AT2026fgk's position, GCN 44160 created AT2026fgk
    as a second source there and gave it the event's redshift: the aggregation
    knew nothing of what SkyPortal holds. It is redone with that outside the
    write transaction, and not again inside it."""
    stored["GRB260310A"] = held(position=(219.31726, 71.84176), error=ARCSEC)
    monkeypatch.setattr("circex.bot.aggregate.gather_by_xref", lambda *a, **k: GRB260310A)
    prepared = []
    prepare = pipeline.prepare_circular

    def counted(record, **kwargs):
        prepared.append(kwargs.get("stored"))
        return prepare(record, **kwargs)

    async def resolve(session, *, records, **kwargs):
        return gcn_event.EventMatch(dateobs=pipeline._trigger_time(records))

    monkeypatch.setattr(pipeline, "prepare_circular", counted)
    monkeypatch.setattr(pipeline, "resolve_circular", resolve)
    writer = SkyPortalWriter(live=False)
    ctx = {"extractor": Grb260310aExtractor(), "fetch": None, "cfg": cfg, "writer": writer}
    result = await main.handle_record(GRB260310A[0], ctx)

    assert (result.status, result.obj_id) == ("posted", "GRB260310A")
    assert prepared == [None, {"GRB260310A": stored["GRB260310A"]}]
    assert not ops(writer.plan, "source")
    assert [p["obj_id"] for p in ops(writer.plan, "photometry")] == ["GRB260310A"]
    assert [(r["obj_id"], r["redshift"]) for r in ops(writer.plan, "redshift")] == [
        ("GRB260310A", 0.11)
    ]


@pytest.mark.parametrize(("held_ids", "resolves"), [({"GRB261205A"}, True), (set(), False)])
async def test_handle_record_resolves_a_follow_up_to_a_held_source(
    cfg, stored, monkeypatch, sessions, held_ids, resolves
):
    """The gate before the write transaction routes too: a follow-up whose only
    write is a held source's redshift is resolved and re-timed outside it."""
    stored.update({i: held() for i in held_ids})
    built = circex_actions(redshift=(4.322, None), source_aliases=("GRB261205A",))
    monkeypatch.setattr(pipeline, "prepare_circular", lambda *a, **k: (RECORDS, built))

    async def resolve(session, **kwargs):
        return gcn_event.EventMatch(dateobs=pipeline._trigger_time(RECORDS))

    handed = {}

    async def process(record, **kwargs):
        handed.update(kwargs)
        return pipeline.ProcessResult(circular_id=1)

    monkeypatch.setattr(pipeline, "resolve_circular", resolve)
    monkeypatch.setattr(pipeline, "process_circular", process)
    ctx = {"extractor": None, "fetch": None, "cfg": cfg, "writer": SkyPortalWriter(live=False)}
    await main.handle_record(RECORDS[0], ctx)

    assert (handed["match"] is not None) is resolves


async def test_a_source_renamed_to_the_events_linked_counterpart_is_gated_there(
    cfg, stored, linked
):
    """The GcnEvent already links EP261007a, a name circex did not know the
    event by. Written under it, the source is held: posted without ra/dec, and
    moved only because the afterglow beats EP261007a's 20-arcsec position."""
    linked["GRB261007A"] = "EP261007a"
    stored["EP261007a"] = held()
    built = circex_actions(
        source=upsert("GRB261007A"),
        photometry=[point("GRB261007A")],
        source_aliases=("GRB261007A",),
    )
    _, plan = await run(cfg, built)

    assert ops(plan, "source") == [{"id": "EP261007a", "group_ids": [1988]}]
    assert [m["id"] for m in ops(plan, "move_source")] == ["EP261007a"]
    assert [p["obj_id"] for p in ops(plan, "photometry")] == ["EP261007a"]
