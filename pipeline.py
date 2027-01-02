"""One circular in, SkyPortal writes out.

Extraction lives in `circex`; this module is the binding. For each circular it
reconstructs the whole event from the GCN cross-reference graph, aggregates it
into one counterpart, resolves which SkyPortal GcnEvent that belongs to, and
writes the source and the event-level attachments.

Photometry is not deduplicated here. SkyPortal has a unique index over
(obj_id, instrument_id, origin, mjd, fluxerr, flux) and `add_external_photometry`
resolves collisions against it, so re-seeing an event is idempotent by
construction and survives restarts. A circular read differently the next time
has its earlier points replaced.

Circex imports are deferred so this module loads without a model server or the
archive.
"""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Collection
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import gcn_event

log = logging.getLogger("circex_plugin.pipeline")

_MJD_EPOCH = datetime(1858, 11, 17, tzinfo=UTC)


def mjd_to_iso(mjd: float) -> str:
    return (_MJD_EPOCH + timedelta(days=mjd)).isoformat()


def build_extractor(cfg: dict[str, Any]) -> Any:
    """regex | llama | hybrid, per config."""
    ecfg = cfg.get("extractor") or {}
    kind = (ecfg.get("kind") or "regex").lower()

    from circex.extract.regex.extractor import RegexExtractor

    classifier = None
    if model_path := ecfg.get("sn_type_model"):
        from circex.classify.sn_type import SNTypeClassifier

        classifier = SNTypeClassifier.load(Path(model_path))

    regex = RegexExtractor(sn_classifier=classifier) if classifier else RegexExtractor()
    if kind == "regex":
        return regex

    cache = None
    if cache_path := ecfg.get("cache_path"):
        from circex.cache.llm import LLMCache

        Path(cache_path).parent.mkdir(parents=True, exist_ok=True)
        cache = LLMCache(Path(cache_path))

    llm_name = (ecfg.get("llm") or "llama").lower()
    if llm_name == "llama":
        from circex.extract.llm.llama_server import LlamaServerExtractor

        llm = LlamaServerExtractor(
            base_url=ecfg.get("llama_url") or "http://localhost:8080",
            model_id=ecfg.get("llama_model") or "mistral-7b",
            cache=cache,
            timeout=float(ecfg.get("llama_timeout") or 300),
            require_fields=bool(ecfg.get("llama_require_fields", False)),
            api_key=ecfg.get("llama_api_key") or None,
        )
    else:
        from circex.extract.llm.claude import CLAUDE_MODELS, ClaudeExtractor

        if llm_name not in CLAUDE_MODELS:
            raise ValueError(
                f"unknown extractor llm {llm_name!r} (expected llama, {', '.join(CLAUDE_MODELS)})"
            )
        llm = ClaudeExtractor(
            model_id=CLAUDE_MODELS[llm_name],
            cache=cache,
            api_key=ecfg.get("anthropic_api_key") or None,
        )
    if kind == "llama":
        return llm
    if kind == "hybrid":
        from circex.extract.hybrid import HybridExtractor

        # Keep the trained classifier as a fallback when the LLM abstains; the
        # default routing drops regex classification as noise.
        overrides = {"classification": ("llm", "regex")} if classifier else None
        return HybridExtractor(regex, llm, routing_overrides=overrides)
    raise ValueError(f"unknown extractor kind {kind!r} (expected regex, llama, or hybrid)")


def event_names(actions: Any) -> list[str]:
    """Candidate event names, designations first.

    A counterpart name (AT2017gfo) never resolves an event, so designations sort
    ahead of it; both are still written as aliases.
    """
    names: list[str] = []
    for extraction in getattr(actions, "extractions", ()):
        event = getattr(extraction, "event", None)
        raw = getattr(event, "event_name", None) if event is not None else None
        if raw is None:
            continue
        names.extend(n for n in (raw if isinstance(raw, list) else [raw]) if n)
    return sorted(dict.fromkeys(names), key=lambda n: gcn_event.parse_designation(n) is None)


def detection_window(points: list[Any], pad_days: float = 1.0) -> tuple[str, str] | None:
    """ISO bracket around the counterpart's detections, for sources_in_gcn."""
    mjds = [p.mjd for p in points if getattr(p, "mjd", None) is not None]
    if not mjds:
        return None
    return mjd_to_iso(min(mjds) - pad_days), mjd_to_iso(max(mjds) + pad_days)


def retracted_ids(actions: Any) -> list[str]:
    """Ids whose earlier Circex photometry a retraction in the gather withdraws.

    A circex without `retracted_ids` withdraws the whole event on a retraction,
    so the event's own id stands in: its source, or with none (a retraction now
    creates none) the canonical id that source was posted under.
    """
    named = getattr(actions, "retracted_ids", None)
    if named is not None:
        return list(named)
    if not any(getattr(e, "retraction", False) for e in actions.extractions):
        return []
    if actions.source is not None:
        return [actions.source.id]
    return list(getattr(actions, "source_aliases", ())[:1])


@dataclass
class Writable:
    """What the actions can write, and what has no source to take it."""

    sources: list[Any] = field(default_factory=list)
    photometry: list[Any] = field(default_factory=list)
    redshifts: list[tuple[str, float, float | None]] = field(default_factory=list)
    orphaned_photometry: list[Any] = field(default_factory=list)
    orphaned_redshifts: list[tuple[str, float, float | None]] = field(default_factory=list)


def writable(actions: Any) -> Writable:
    """Points and redshifts only for a source written here or one circex marked existing.

    Photometry for an object that does not exist fails `add_external_photometry`
    and with it the whole circular; this is the rule circex's own poster applies.
    """
    sources: dict[str, Any] = {}
    for upsert in (actions.source, *getattr(actions, "candidate_sources", ())):
        if upsert is not None:
            sources.setdefault(upsert.id, upsert)
    out = Writable(sources=list(sources.values()))
    targets = set(sources) | set(getattr(actions, "existing_targets", ()))
    for point in actions.photometry:
        (out.photometry if point.obj_id in targets else out.orphaned_photometry).append(point)

    aliases = getattr(actions, "source_aliases", ())
    event_id = actions.source.id if actions.source is not None else next(iter(aliases), None)
    redshifts = list(getattr(actions, "candidate_redshifts", ()))
    if actions.redshift is not None and event_id is not None:
        redshifts.insert(0, (event_id, *actions.redshift))
    for entry in redshifts:
        (out.redshifts if entry[0] in targets else out.orphaned_redshifts).append(entry)
    return out


def has_writes(actions: Any) -> bool:
    """Whether there is anything to resolve the event for.

    Candidates are sources in their own right and a retraction flags rows
    posted earlier, so neither needs the event to have a source.
    """
    return bool(
        writable(actions).sources
        or getattr(actions, "existing_targets", ())
        or retracted_ids(actions)
        or _position(actions) is not None
    )


def _lookup_ids(actions: Any) -> set[str]:
    """Every id circex may ask about while routing the actions to stored sources,
    or while aggregating them again with what SkyPortal holds."""
    try:
        from circex.consume.routing import lookup_ids
    except ImportError:  # a circex without it routes nothing (see route_to_stored)
        return set()
    return lookup_ids(actions)


async def stored_sources(session: Any, actions: Any) -> dict[str, dict[str, Any]]:
    """SkyPortal's position record of each source the actions could write to, by id.

    Circex asks whether an id exists synchronously, so everything it may ask
    about is read up front in one query.
    """
    ids = _lookup_ids(actions)
    if not ids:
        return {}
    import sqlalchemy as sa
    from skyportal.models import Obj

    rows = await session.execute(
        sa.select(Obj.id, Obj.ra, Obj.dec, Obj.ra_err, Obj.dec_err).where(Obj.id.in_(ids))
    )
    return {row.id: dict(row._mapping) for row in rows}


def route_to_stored(actions: Any, stored: dict[str, dict[str, Any]], circular_id: int) -> Any:
    """The actions bound to the sources SkyPortal holds, as circex's consumer binds them.

    The event and each candidate go under whichever of their ids exists, rows
    and redshifts reach a source an earlier circular created or the one
    candidate a circular names, and an upsert of a held source is marked
    `exists` and `refined` only onto a strictly better position. Runs with
    nothing held too: a candidate created here can take the event's rows.
    """
    try:
        from circex.consume.routing import route_actions
    except ImportError:  # a circex without it writes as before
        return actions
    return route_actions(actions, circular_id, stored=stored.get)


def _held(stored: dict[str, dict[str, Any]] | None) -> dict[str, Any]:
    """aggregate_event's `held` argument for what SkyPortal holds, if circex takes one."""
    if stored is None:
        return {}
    try:
        from circex.consume.routing import held_lookup
    except ImportError:
        return {}
    return {"held": held_lookup(stored=stored.get)}


# Identifies this event's Circex comment so later circulars update it in place.
COMMENT_MARKER = "Extracted by Circex"

GCN_CIRCULAR_URL = "https://gcn.nasa.gov/circulars/{circular_id}"

# Enough measurement lines to see what the circular said, not so many that a
# large table buries the rest of the comment.
_MAX_REPORTED_LINES = 12


def build_comment(actions: Any, records: list[dict[str, Any]], moved: Collection[str] = ()) -> str:
    """The event-level comment: what the circular reported, and what was written.

    Both halves matter to a reader — the measurements restate the circular, and
    the written/not-written sections say what actually reached the database, so a
    thin light curve is distinguishable from data that was dropped. `moved` names
    the held sources whose position this circular moved.
    """
    lines: list[str] = []
    for record in records:
        circular_id = record.get("circularId")
        subject = (record.get("subject") or "").strip()
        header = f"**GCN {circular_id}**" if circular_id else "**GCN circular**"
        if subject:
            header += f" — {subject}"
        lines.append(header)
        if circular_id:
            lines.append(GCN_CIRCULAR_URL.format(circular_id=circular_id))

    reported = _reported_lines(actions)
    if reported:
        lines.append("")
        lines.append("**Reported**")
        lines.extend(reported)

    planned = writable(actions)
    written = _written_lines(actions, planned, moved)
    lines.append("")
    lines.append("**Written to SkyPortal**")
    lines.extend(written or ["- nothing postable from this circular"])

    counts = Counter(actions.skipped_reasons)
    counts.update(f"no source for {p.obj_id}" for p in planned.orphaned_photometry)
    if counts or planned.orphaned_redshifts:
        lines.append("")
        lines.append("**Not written**")
        for reason, n in sorted(counts.items()):
            lines.append(f"- {n} photometry row(s): {reason}")
        for obj_id, z, _ in planned.orphaned_redshifts:
            lines.append(f"- redshift z = {z}: no source for {obj_id}")

    notes = list(dict.fromkeys(n for e in actions.extractions for n in e.extraction_meta.notes))
    if notes:
        lines.append("")
        lines.append("**Notes**")
        lines.extend(f"- {note}" for note in notes)

    if actions.extractions:
        lines.append("")
        lines.append(f"_{COMMENT_MARKER} ({actions.extractions[0].extraction_meta.extractor})._")
    return "\n".join(lines)


def _reported_lines(actions: Any) -> list[str]:
    """One line per measurement, as the circular states it."""
    rows = [row for extraction in actions.extractions for row in extraction.photometry]
    out: list[str] = []
    for row in rows[:_MAX_REPORTED_LINES]:
        measurement = _radio_measurement(row) if row.frequency_ghz else _optical_measurement(row)
        if measurement is None:
            continue
        context = ", ".join(p for p in (row.telescope, _epoch(row)) if p)
        out.append(f"- {measurement}" + (f" ({context})" if context else ""))
    if len(rows) > _MAX_REPORTED_LINES:
        out.append(f"- ...and {len(rows) - _MAX_REPORTED_LINES} more row(s)")
    return out


def _radio_measurement(row: Any) -> str | None:
    unit = row.flux_density_unit or ""
    band = f"{row.frequency_ghz:g} GHz"
    if row.flux_density is not None:
        error = f" +/- {row.flux_density_error:g}" if row.flux_density_error is not None else ""
        return f"{band}: {row.flux_density:g}{error} {unit}".strip()
    if row.limiting_flux_density is not None:
        sigma = row.limiting_mag_sigma or 3.0
        return f"{band}: < {row.limiting_flux_density:g} {unit} ({sigma:g} sigma)".strip()
    return None


def _optical_measurement(row: Any) -> str | None:
    band = row.filter or row.bandpass or "unfiltered"
    if row.mag is not None:
        error = f" +/- {row.mag_error:g}" if row.mag_error is not None else ""
        return f"{band} = {row.mag:g}{error}"
    if row.limiting_mag is not None:
        sigma = row.limiting_mag_sigma or 3.0
        return f"{band} > {row.limiting_mag:g} ({sigma:g} sigma)"
    return None


def _epoch(row: Any) -> str:
    return (row.obs_time or "").replace("T", " ").replace("Z", " UT").strip()


def _written_lines(actions: Any, planned: Writable, moved: Collection[str] = ()) -> list[str]:
    lines: list[str] = []
    for upsert in planned.sources:
        kind = "Source" if upsert is actions.source else "Candidate source"
        if not getattr(upsert, "exists", False):
            lines.append(f"- {kind} `{upsert.id}` at RA={upsert.ra}, Dec={upsert.dec}")
        elif upsert.id in moved:
            lines.append(f"- {kind} `{upsert.id}` moved to RA={upsert.ra}, Dec={upsert.dec}")
        else:
            # Posting a held source changes nothing about where it sits.
            lines.append(f"- {kind} `{upsert.id}`, already on SkyPortal, kept in place")
    bands: dict[str, list[str]] = {}
    for point in planned.photometry:
        bands.setdefault(point.obj_id, []).append(point.filter)
    for obj_id, filters in bands.items():
        lines.append(
            f"- {len(filters)} photometry point(s) on `{obj_id}`: {', '.join(sorted(set(filters)))}"
        )
    for obj_id, z, z_err in planned.redshifts:
        error = f" +/- {z_err}" if z_err is not None else ""
        lines.append(f"- Redshift z = {z}{error} on `{obj_id}`")
    for obj_id in retracted_ids(actions):
        lines.append(f"- Earlier Circex photometry on `{obj_id}` marked unreliable (retracted)")
    for label in _classifications(actions):
        lines.append(f"- Classification: {label}")
    return lines


def _classifications(actions: Any) -> list[str]:
    """Class names from the extractions, in order, without repeats."""
    labels = []
    for extraction in actions.extractions:
        classification = getattr(extraction, "classification", None)
        name = getattr(classification, "classification", None) if classification else None
        if name:
            labels.append(str(name))
    return list(dict.fromkeys(labels))


@dataclass
class ProcessResult:
    circular_id: int
    obj_id: str | None = None
    dateobs: str | None = None
    matched_by: str = ""
    photometry: int = 0
    rejected: int = 0
    status: str = "nothing-postable"  # posted | unresolved-event | nothing-postable
    names: list[str] = field(default_factory=list)


def prepare_circular(
    record: dict[str, Any],
    *,
    extractor: Any,
    fetch: Any,
    cfg: dict[str, Any],
    trigger_time: Any = None,
    stored: dict[str, dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], Any]:
    """Fetch the cross-referenced circulars and extract them.

    Kept out of `process_circular` because both steps are slow — the extraction
    can take minutes against a language model — and a database session held open
    across them is closed under `idle_in_transaction_session_timeout`. `stored`
    is what SkyPortal holds of the ids a first pass found (see stored_sources).
    """
    from circex.bot.aggregate import aggregate_event, gather_by_xref

    spcfg = cfg.get("skyportal") or {}
    records = gather_by_xref(int(record.get("circularId") or 0), fetch, max_hops=1)
    actions = aggregate_event(
        records,
        extractor,
        # Without this every "N hours after the trigger" epoch stays unresolved
        # and the row is dropped for having no observation time. The caller
        # passes the event's dateobs once it is known; the fallback is the first
        # circular's timestamp, which trails the burst by the time it took to
        # write about it.
        trigger_time=trigger_time or _trigger_time(records),
        instrument_map=spcfg.get("instrument_map") or {},
        bandpass_instrument_map=spcfg.get("bandpass_instrument_map") or {},
        default_instrument_id=spcfg.get("default_instrument_id"),
        group_ids=spcfg.get("group_ids") or [],
        # A candidate on the source the event already has is the event, even
        # when no gathered circular places the event; routing cannot fold it in
        # afterwards.
        **_held(stored),
    )
    if filters := spcfg.get("instrument_filters"):
        actions = drop_undeclared(actions, filters)
    return records, actions


def drop_undeclared(actions: Any, filters: dict[int, list[str]]) -> Any:
    """SkyPortal refuses a whole upload over one filter its instrument does not declare."""
    kept = [p for p in actions.photometry if p.filter in filters.get(p.instrument_id, (p.filter,))]
    dropped = len(actions.photometry) - len(kept)
    if not dropped:
        return actions
    return replace(
        actions,
        photometry=kept,
        skipped_rows=actions.skipped_rows + dropped,
        skipped_reasons=(*actions.skipped_reasons, *["filter not on the instrument"] * dropped),
    )


def renamed(actions: Any, obj_id: str) -> Any:
    old = actions.source.id
    return replace(
        actions,
        source=replace(actions.source, id=obj_id),
        photometry=[
            replace(p, obj_id=obj_id) if p.obj_id == old else p for p in actions.photometry
        ],
    )


def regated(actions: Any, stored: dict[str, dict[str, Any]]) -> Any:
    """The actions' sources marked held, and moved only as circex's gate allows,
    by what SkyPortal holds under their ids now."""
    try:
        from circex.bot.aggregate import gate_position_moves, locate_sources
    except ImportError:  # a circex without the gate writes as before
        return actions
    sitting, absent = locate_sources(actions, stored=stored.get)
    return gate_position_moves(actions, sitting, absent)


async def resolve_circular(
    session: Any, *, records: list[dict[str, Any]], actions: Any, cfg: dict[str, Any]
) -> Any:
    """The GcnEvent this circular belongs to, or None. Reads only."""
    rcfg = cfg.get("resolver") or {}
    return await gcn_event.resolve_event(
        session,
        names=event_names(actions),
        trigger_time=_trigger_time(records),
        order=rcfg.get("order"),
        window_hours=float(rcfg.get("window_hours") or 12),
        text=" ".join(str(r.get("body") or "") for r in records),
        position=_position(actions),
        cumprob=float(rcfg.get("localization_cumprob") or 0.95),
    )


def needs_reaggregation(records: list[dict[str, Any]], match: Any) -> bool:
    """Whether the epochs were resolved against the wrong reference time."""
    return match.dateobs is not None and match.dateobs != _trigger_time(records)


def reaggregated(
    record: dict[str, Any],
    match: Any,
    *,
    extractor: Any,
    fetch: Any,
    cfg: dict[str, Any],
    stored: dict[str, dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], Any]:
    """Redo the aggregation against the event's dateobs and what SkyPortal holds.

    The first pass timed relative epochs against the earliest circular, which
    trails the burst, and knew nothing of the sources already there. Runs
    outside the transaction: it fetches and extracts, and a transaction left
    idle that long is closed by the database.
    """
    return prepare_circular(
        record, extractor=extractor, fetch=fetch, cfg=cfg, trigger_time=match.dateobs, stored=stored
    )


async def process_circular(
    record: dict[str, Any],
    *,
    session: Any,
    extractor: Any,
    writer: Any,
    fetch: Any,
    cfg: dict[str, Any],
    prepared: tuple[list[dict[str, Any]], Any] | None = None,
    match: Any | None = None,
) -> ProcessResult:
    """Bind one circular's extraction to its SkyPortal GcnEvent and write it.

    Pass `prepared` and `match` to reuse work done outside the transaction;
    without them the fetch, extraction and event resolution run here, holding
    the session open for their duration.
    """
    circular_id = int(record.get("circularId") or 0)
    spcfg = cfg.get("skyportal") or {}
    rcfg = cfg.get("resolver") or {}
    writes = cfg.get("writes") or {}
    group_ids = spcfg.get("group_ids") or []

    records, actions = (
        prepared
        if prepared is not None
        else prepare_circular(record, extractor=extractor, fetch=fetch, cfg=cfg)
    )
    result = ProcessResult(circular_id=circular_id)
    stored = await stored_sources(session, actions)
    actions = route_to_stored(actions, stored, circular_id)
    if not has_writes(actions):
        return result
    ids = [
        *(s.id for s in writable(actions).sources),
        *getattr(actions, "existing_targets", ()),
        *retracted_ids(actions),
    ]
    result.obj_id = ids[0] if ids else None

    names = event_names(actions)
    result.names = names
    # A caller passing both has redone the aggregation outside the transaction.
    reaggregate = prepared is None or match is None
    if match is None:
        match = await resolve_circular(session, records=records, actions=actions, cfg=cfg)
    if match is None:
        # The event usually appears within minutes; the caller parks the
        # circular and retries rather than dropping the extraction.
        result.status = "unresolved-event"
        return result
    result.dateobs, result.matched_by = str(match.dateobs), match.matched_by

    if reaggregate and (needs_reaggregation(records, match) or stored):
        records, actions = reaggregated(
            record, match, extractor=extractor, fetch=fetch, cfg=cfg, stored=stored
        )
        actions = route_to_stored(actions, await stored_sources(session, actions), circular_id)

    if actions.source is not None:
        result.obj_id = await gcn_event.counterpart_id(session, match, names, actions.source.id)
        if result.obj_id != actions.source.id:
            actions = renamed(actions, result.obj_id)
            # Routing placed the source under its old id; under the one the
            # event already has, it is upserted without a position and moved
            # only onto a strictly better one.
            actions = regated(actions, await stored_sources(session, actions))

    # A retraction cannot un-post what an earlier circular already wrote, so the
    # rows are marked unreliable instead — the reader sees the measurement and
    # the reason it is no longer trusted.
    withdrawn = [e.circular_id for e in actions.extractions if e.retraction]
    for obj_id in retracted_ids(actions):
        result.rejected += await writer.reject_photometry(
            session,
            obj_id,
            "Counterpart retracted by " + ", ".join(f"GCN {c}" for c in withdrawn) + ".",
        )

    planned = writable(actions)
    moved: list[str] = []
    if writes.get("source", True):
        # Each source goes in before the photometry that keys to it.
        for upsert in planned.sources:
            await writer.write_source(session, upsert, group_ids)
        # An upsert never moves a held source; circex marks the strictly
        # better position of one `refined`.
        for upsert in planned.sources:
            held = getattr(upsert, "exists", False)
            if held and upsert.refined and await writer.move_source(session, upsert):
                moved.append(upsert.id)
        result.photometry = await writer.write_photometry(session, planned.photometry, group_ids)
        for obj_id, z, z_err in planned.redshifts:
            await writer.set_redshift(session, obj_id, z, z_err)

    if writes.get("extraction", False):
        # Needs skyportal with the gcneventextractions table; a deployment
        # without it should leave this off rather than fail every circular.
        try:
            published = {r.get("circularId"): _circular_datetime(r) for r in records}
            subjects = {r.get("circularId"): (r.get("subject") or "").strip() for r in records}
            for extraction in actions.extractions:
                data = extraction.model_dump(mode="json")
                # The circular's title, alongside the extracted values: it is
                # what describes a circular that yielded no measurements, and
                # the schema has no field for it.
                if subject := subjects.get(extraction.circular_id):
                    data["subject"] = subject
                await writer.write_extraction(
                    session,
                    match.dateobs,
                    extraction.circular_id,
                    data,
                    published.get(extraction.circular_id),
                )
        except Exception as exc:
            log.warning("could not store the extraction: %s", exc)

    await gcn_event.write_event_bindings(
        session,
        writer,
        match,
        names=names,
        obj_id=actions.source.id if actions.source is not None else None,
        candidate_ids=[s.id for s in planned.sources if s is not actions.source],
        comment=build_comment(actions, records, moved),
        detection_window=detection_window(actions.photometry),
        position=_position(actions),
        localization_cumprob=float(rcfg.get("localization_cumprob") or 0.95),
        writes=writes,
    )
    result.status = "posted"
    return result


def _position(actions: Any) -> tuple[float, float, Any] | None:
    """(ra, dec, ra_dec_error) for a synthesized localization.

    Read from the extraction rather than the source: an error region localizes
    the event but is deliberately not written as a source, and that is precisely
    the case a synthesized skymap exists for.
    """
    for extraction in actions.extractions:
        localization = getattr(extraction, "localization", None)
        if localization is None or localization.ra is None or localization.dec is None:
            continue
        return localization.ra, localization.dec, localization.ra_dec_error
    if actions.source is not None and actions.source.ra is not None:
        return actions.source.ra, actions.source.dec, None
    return None


def _circular_datetime(record: dict[str, Any]) -> datetime | None:
    """When GCN published this circular, from the feed's millisecond timestamp."""
    raw = record.get("createdOn")
    if raw is None:
        return None
    try:
        return datetime.fromtimestamp(int(raw) / 1000, UTC).replace(tzinfo=None)
    except (TypeError, ValueError, OSError):
        return None


def _trigger_time(records: list[dict[str, Any]]) -> datetime | None:
    """Earliest circular timestamp in the event, as a proxy for the trigger."""
    stamps = []
    for record in records:
        raw = record.get("createdOn") or record.get("trigger_time")
        if raw is None:
            continue
        try:
            when = (
                datetime.fromtimestamp(raw / 1000, tz=UTC)
                if isinstance(raw, int | float)
                else datetime.fromisoformat(str(raw))
            )
        except (ValueError, OSError, OverflowError):
            continue
        stamps.append(when if when.tzinfo else when.replace(tzinfo=UTC))
    return min(stamps) if stamps else None
