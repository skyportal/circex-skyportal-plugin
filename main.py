"""Circex -> SkyPortal GcnEvent service.

Runs inside SkyPortal: it loads the app's config, connects to the same database,
and writes through SkyPortal's own model functions. There is no HTTP surface and
no API token.

Circulars arrive from the live GCN stream (or a replay directory), and each is
extracted and attached to the GcnEvent it reports on. One whose event is not in
the database yet is parked and retried, since a circular routinely beats the
notice that creates the event.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pipeline
from skyportal_db import SkyPortalWriter, render_plan

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("circex_plugin")

PENDING: list[tuple[datetime, dict[str, Any]]] = []


def load_config() -> dict[str, Any]:
    """Config from SkyPortal's own stack.

    baselayer is started with several --config flags and load_env merges them in
    order; parsing them here instead would take only the last, which is the
    secret overlay without the defaults under it.
    """
    from baselayer.app.env import load_env

    _, app_cfg = load_env()
    return app_cfg["services.external.circex.params"]


def build_fetch(cfg: dict[str, Any]) -> Any:
    """fetch(circular_id) -> record. A local archive dir, else gcn.nasa.gov."""
    if archive_dir := (cfg.get("archive") or {}).get("dir"):
        from circex.consume.sources import dir_fetch

        return dir_fetch(Path(archive_dir))

    import requests

    def fetch(circular_id: int) -> dict[str, Any] | None:
        try:
            resp = requests.get(f"https://gcn.nasa.gov/circulars/{circular_id}.json", timeout=30)
            return resp.json() if resp.status_code == 200 else None
        except Exception as exc:
            log.warning("fetch of circular %s failed: %s", circular_id, exc)
            return None

    return fetch


async def handle_record(record: dict[str, Any], ctx: dict[str, Any]) -> pipeline.ProcessResult:
    """Run one circular through the pipeline in its own transaction."""
    from baselayer.app import models

    # Fetch and extract before opening the session: an extraction can take
    # minutes, and Postgres closes a transaction left idle that long. This runs
    # on the event loop's thread deliberately — the LLM cache holds a SQLite
    # connection that cannot be used from another one.
    prepared = pipeline.prepare_circular(
        record,
        extractor=ctx["extractor"],
        fetch=ctx["fetch"],
        cfg=ctx["cfg"],
    )

    # Resolve the event in its own short transaction. The re-aggregation that
    # follows fetches and extracts again, which is far longer than the database
    # leaves a transaction idle. Which sources exist already decides whether
    # there is anything to write: a follow-up's rows and redshift can go to one
    # an earlier circular created. It also decides the aggregation, so it is
    # redone with them: a candidate on the event's stored source is the event.
    records, actions = prepared
    match = None
    async with models.async_plain_session_factory() as session:
        stored = await pipeline.stored_sources(session, actions)
        circular_id = int(record.get("circularId") or 0)
        if pipeline.has_writes(pipeline.route_to_stored(actions, stored, circular_id)):
            match = await pipeline.resolve_circular(
                session, records=records, actions=actions, cfg=ctx["cfg"]
            )
    if match is not None and (pipeline.needs_reaggregation(records, match) or stored):
        prepared = pipeline.reaggregated(
            record,
            match,
            extractor=ctx["extractor"],
            fetch=ctx["fetch"],
            cfg=ctx["cfg"],
            stored=stored,
        )

    async with models.async_plain_session_factory() as session:
        result = await pipeline.process_circular(
            record,
            session=session,
            extractor=ctx["extractor"],
            writer=ctx["writer"],
            fetch=ctx["fetch"],
            cfg=ctx["cfg"],
            prepared=prepared,
            match=match,
        )
        if ctx["writer"].live:
            await session.commit()

    if result.status == "unresolved-event":
        published = pipeline._circular_datetime(record)
        now = datetime.now(UTC).replace(tzinfo=None)
        if published is not None and now - published > retry_max_age(ctx):
            log.info(
                "circular %s dropped: no GcnEvent for %s, published %s",
                result.circular_id,
                result.names,
                published,
            )
        else:
            PENDING.append((datetime.now(UTC), record))
            log.info("circular %s parked: no GcnEvent for %s", result.circular_id, result.names)
    else:
        log.info(
            "circular %s %s obj=%s dateobs=%s via=%s %d photometry, %d rejected",
            result.circular_id,
            result.status,
            result.obj_id,
            result.dateobs,
            result.matched_by,
            result.photometry,
            result.rejected,
        )
    return result


def retry_max_age(ctx: dict[str, Any]) -> timedelta:
    rcfg = ctx["cfg"].get("resolver") or {}
    return timedelta(hours=float(rcfg.get("retry_max_age_hours") or 72))


async def retry_pending(ctx: dict[str, Any]) -> None:
    """Re-try parked circulars; the notice that creates the event often lands later."""
    rcfg = ctx["cfg"].get("resolver") or {}
    interval = float(rcfg.get("retry_interval_seconds") or 900)
    max_age = retry_max_age(ctx).total_seconds()
    while True:
        await asyncio.sleep(interval)
        if not PENDING:
            continue
        now = datetime.now(UTC)
        batch, PENDING[:] = list(PENDING), []
        for parked_at, record in batch:
            if (now - parked_at).total_seconds() > max_age:
                log.info("giving up on circular %s", record.get("circularId"))
                continue
            result = await handle_record(record, ctx)
            # Keep the original timestamp so max_age measures age since first
            # sighting, not since the last retry.
            if result.status == "unresolved-event" and PENDING and PENDING[-1][1] is record:
                PENDING[-1] = (parked_at, record)


def gcn_credentials(ccfg: dict[str, Any]) -> tuple[str | None, str | None]:
    """Consumer credentials, falling back to SkyPortal's own.

    SkyPortal's notice service already holds GCN credentials, and its stream is
    the same account. Reading those keeps one copy to rotate.
    """
    client_id, client_secret = ccfg.get("client_id"), ccfg.get("client_secret")
    if client_id and client_secret:
        return client_id, client_secret
    try:
        from baselayer.app.env import load_env

        _, app_cfg = load_env()
        return app_cfg["gcn.client_id"], app_cfg["gcn.client_secret"]
    except Exception:
        return client_id, client_secret


def _kafka_consumer(ccfg: dict[str, Any], client_id: str, client_secret: str) -> Any:
    """A stable consumer group, so a restart resumes where it stopped."""
    from gcn_kafka import Consumer

    consumer = Consumer(
        config={
            "group.id": ccfg["group_id"],
            "auto.offset.reset": ccfg.get("offset_reset") or "latest",
            "enable.auto.commit": False,
        },
        client_id=client_id,
        client_secret=client_secret,
        domain=ccfg.get("server") or "gcn.nasa.gov",
    )
    consumer.subscribe([ccfg.get("topic") or "gcn.circulars"])
    return consumer


def _seek_back(consumer: Any, message: Any) -> None:
    """Rewind to this message so the next poll delivers it again."""
    from confluent_kafka import TopicPartition

    consumer.seek(TopicPartition(message.topic(), message.partition(), message.offset()))


def _reset_scoped_session() -> None:
    """Discard the scoped session after a failure.

    SkyPortal loads models through marshmallow, which uses the scoped session
    rather than the async one opened per write. A failed write leaves that
    session in an aborted transaction, and it outlives the attempt: without
    this every retry raises PendingRollbackError before reaching the work, so
    the attempts burn in a second and the circular is dropped for a fault that
    may well have been transient.
    """
    try:
        from baselayer.app import models

        models.DBSession.remove()
    except Exception:
        log.warning("could not reset the scoped session", exc_info=True)


async def consume_batch(
    consumer: Any,
    messages: list[Any],
    ctx: dict[str, Any],
    failures: dict[tuple[int, int], int],
    max_attempts: int,
) -> None:
    """Handle one poll's messages, committing only what is safely behind us.

    A commit is a position, not an acknowledgement of one message: it carries
    every earlier offset with it. Committing after a failure would bury the
    failed circular rather than retry it, so a failure ends the batch and its
    offset is left for the next poll. A circular that keeps failing is given up
    on loudly rather than blocking the partition behind it.
    """
    for message in messages:
        if message.error():
            # Swallowing this made a stuck consumer group indistinguishable
            # from an empty topic.
            log.warning("kafka error: %s", message.error())
            continue
        if message.value() is None:
            continue
        try:
            record = json.loads(message.value())
        except json.JSONDecodeError as exc:
            log.warning("undecodable circular: %s", exc)
            consumer.commit(message)
            continue
        key = (message.partition(), message.offset())
        try:
            await handle_record(record, ctx)
        except Exception:
            attempts = failures[key] = failures.get(key, 0) + 1
            log.exception(
                "failed to handle circular %s (attempt %d of %d)",
                record.get("circularId"),
                attempts,
                max_attempts,
            )
            _reset_scoped_session()
            if attempts < max_attempts:
                _seek_back(consumer, message)
                return
            log.error(
                "giving up on circular %s after %d attempts; it will not be seen again",
                record.get("circularId"),
                attempts,
            )
        failures.pop(key, None)
        consumer.commit(message)


async def run_consumer(ctx: dict[str, Any]) -> None:
    ccfg = ctx["cfg"].get("consumer") or {}
    loop = asyncio.get_running_loop()

    if replay_dir := ccfg.get("replay_dir"):
        from circex.consume.sources import replay_dir_records

        log.info("replaying circulars from %s", replay_dir)
        for record in replay_dir_records(Path(replay_dir)):
            await handle_record(record, ctx)
        return

    client_id, client_secret = gcn_credentials(ccfg)
    if not (client_id and client_secret):
        log.warning("no GCN credentials, here or in gcn.*; consumer not starting")
        return
    if not ccfg.get("group_id"):
        log.warning("consumer.group_id not set; consumer not starting")
        return

    consumer = await loop.run_in_executor(None, _kafka_consumer, ccfg, client_id, client_secret)
    log.info("subscribed as group %s", ccfg["group_id"])
    # A consumer that is subscribed but unassigned looks exactly like a quiet
    # night, so say so periodically rather than going silent for hours.
    idle_since = datetime.now(UTC)
    failures: dict[tuple[int, int], int] = {}
    max_attempts = int(ccfg.get("max_attempts") or 3)
    while True:
        messages = await loop.run_in_executor(None, consumer.consume, 10, 1.0)
        if not messages:
            idle = datetime.now(UTC) - idle_since
            if idle > timedelta(minutes=30):
                log.info(
                    "no circulars for %d min; partitions assigned: %s",
                    idle.total_seconds() // 60,
                    consumer.assignment() or "NONE",
                )
                idle_since = datetime.now(UTC)
            continue
        idle_since = datetime.now(UTC)
        await consume_batch(consumer, messages, ctx, failures, max_attempts)


def merge_routing(derived: dict[str, int], configured: dict[str, int] | None) -> dict[str, int]:
    """Derived routing, with any configured entry taking precedence."""
    return {**derived, **(configured or {})}


async def learn_instruments(cfg: dict[str, Any]) -> None:
    """Fill the routing maps from the instance's own instruments, in place.

    A mission bandpass names its instrument exactly — only EP/FXT declares
    epfxt — so the mapping is a fact about the database rather than a decision,
    and reading it beats maintaining it by hand. Configured entries win, so an
    instance can still override. Bands several instruments share are left out;
    those rows fall back to the configured default.
    """
    from baselayer.app import models
    from circex.bot.instrument_map import (
        derive_bandpass_instrument_map,
        derive_instrument_map,
    )

    spcfg = cfg.setdefault("skyportal", {})
    try:
        async with models.async_plain_session_factory() as session:
            import sqlalchemy as sa
            from skyportal.models import Instrument
            from sqlalchemy.orm import selectinload

            # The telescope must be loaded with the instrument: touching the
            # relationship afterwards is IO, which an async session refuses.
            rows = (
                (
                    await session.scalars(
                        sa.select(Instrument).options(selectinload(Instrument.telescope))
                    )
                )
                .unique()
                .all()
            )
            records = [
                {
                    "id": r.id,
                    "type": r.type,
                    "filters": list(r.filters or []),
                    "telescope": {
                        "name": getattr(r.telescope, "name", None),
                        "nickname": getattr(r.telescope, "nickname", None),
                    },
                }
                for r in rows
            ]
    except Exception as exc:
        log.warning("could not read instruments; routing falls back to the default: %s", exc)
        return

    # The default instrument's filters must not make a band look shared.
    default = spcfg.get("default_instrument_id")
    named = [r for r in records if r["id"] != default]
    spcfg["instrument_filters"] = {r["id"]: r["filters"] for r in records if r["type"] == "imager"}
    for key, derived in (
        ("bandpass_instrument_map", derive_bandpass_instrument_map(named)),
        ("instrument_map", derive_instrument_map(records)),
    ):
        spcfg[key] = merge_routing(derived, spcfg.get(key))
        log.info("%s: %d entries (%d derived)", key, len(spcfg[key]), len(derived))


def build_context(cfg: dict[str, Any]) -> dict[str, Any]:
    spcfg = cfg.get("skyportal") or {}
    return {
        "cfg": cfg,
        "writer": SkyPortalWriter(
            user_id=int(spcfg.get("user_id") or 1),
            live=bool((cfg.get("writes") or {}).get("live", False)),
        ),
        "fetch": build_fetch(cfg),
        "extractor": pipeline.build_extractor(cfg),
    }


async def amain(cfg: dict[str, Any]) -> None:
    from baselayer.app.env import load_env
    from baselayer.app.models import init_db
    from skyportal.utils.services import is_loaded

    _, app_cfg = load_env()
    init_db(**app_cfg["database"])

    while not await asyncio.to_thread(is_loaded):
        log.info("waiting for the app to start")
        await asyncio.sleep(10)
    await learn_instruments(cfg)
    ctx = build_context(cfg)
    if not ctx["writer"].live:
        log.warning("DRY RUN: writes are planned and logged, nothing is committed")

    tasks = [asyncio.create_task(retry_pending(ctx))]
    if (cfg.get("consumer") or {}).get("enabled", False):
        tasks.append(asyncio.create_task(run_consumer(ctx)))
    await asyncio.gather(*tasks)


async def replay(cfg: dict[str, Any], directory: Path) -> int:
    """Run a directory of circulars through the pipeline and print the plan."""
    from baselayer.app.env import load_env
    from baselayer.app.models import init_db
    from circex.consume.sources import dir_fetch, replay_dir_records

    _, app_cfg = load_env()
    init_db(**app_cfg["database"])

    cfg = {**cfg, "archive": {"dir": str(directory)}}
    ctx = build_context(cfg)
    ctx["fetch"] = dir_fetch(directory)
    for record in replay_dir_records(directory):
        await handle_record(record, ctx)
    if not ctx["writer"].live:
        print(render_plan(ctx["writer"].plan))
    print(json.dumps({"pending": len(PENDING)}, indent=2))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay", type=Path, help="Process a directory of circulars and exit")
    # baselayer passes its own --config flags through; leave them to load_env.
    args, _ = parser.parse_known_args()

    cfg = load_config()
    if args.replay is not None:
        return asyncio.run(replay(cfg, args.replay))
    asyncio.run(amain(cfg))
    return 0


if __name__ == "__main__":
    sys.exit(main())
