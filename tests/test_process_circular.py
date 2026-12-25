"""What one circular plans to write, in dry run and without a database."""

import types
from dataclasses import dataclass, field
from typing import Any

import pytest

import gcn_event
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
    """Circex's SkyPortalActions as of candidates, without `retracted_ids` unless given."""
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


async def test_photometry_for_an_existing_target_is_written(cfg):
    built = actions(
        source=Source("GRB250818B"),
        photometry=[Point("GRB250818B"), Point("GOTO25fzq")],
        existing_targets=("GOTO25fzq",),
    )
    _, plan = await run(cfg, built)

    assert sorted(p["obj_id"] for p in ops(plan, "photometry")) == ["GOTO25fzq", "GRB250818B"]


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
