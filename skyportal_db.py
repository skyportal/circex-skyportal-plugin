"""Write Circex extractions through SkyPortal's own models.

The plugin runs inside SkyPortal, so it writes through the same functions
SkyPortal uses on itself rather than over the REST API. `post_source_async` and
`add_external_photometry` carry the permission checks, the default-share groups
and the photometry deduplication index, none of which we want to reimplement.

Nothing is written unless `live` is set. In dry run the planned operations are
recorded on `plan` and logged, which is what the tests assert against.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

log = logging.getLogger("circex_plugin.skyportal")

# Names this producer in GcnEventExtraction.origin and in Photometry.origin.
ORIGIN = "circex"


@dataclass
class SkyPortalWriter:
    # Writes are attributed to this user; 1 is the super admin a fresh
    # deployment provisions. Point it at a bot user to keep the provenance clean.
    user_id: int = 1
    live: bool = False
    plan: list[dict[str, Any]] = field(default_factory=list)

    def _record(self, op: str, payload: dict[str, Any]) -> None:
        self.plan.append({"op": op, "payload": payload})
        if not self.live:
            log.info("dry-run %s %s", op, payload)

    async def write_source(self, session: Any, source: Any, group_ids: list[int]) -> None:
        payload: dict[str, Any] = {"id": source.id}
        # post_source_async keeps a held object's ra/dec but re-indexes its
        # healpix to whatever is posted, so a held source is sent no position.
        if not getattr(source, "exists", False):
            if hasattr(source, "position_payload"):
                # ra_err/dec_err keep how good the position is for later circulars.
                payload.update(source.position_payload())
            else:
                payload.update(ra=source.ra, dec=source.dec)
        if group_ids:
            payload["group_ids"] = group_ids
        self._record("source", payload)
        if not self.live:
            return
        from skyportal.handlers.api.source import post_source_async

        await post_source_async(payload, self.user_id, session, refresh_source=False)

    async def move_source(self, session: Any, source: Any) -> bool:
        """Move a held source onto a better position, as PATCH /sources does.

        SkyPortal refuses to move an object with candidates or alerts, so one is
        left in place, and a failed move is undone alone: a refined position is
        not worth failing the circular over. True when the source moved.
        """
        self._record("move_source", {"id": source.id, **source.position_payload()})
        if not self.live:
            return True
        import asyncio

        import astropy.units as u
        import healpix_alchemy as ha
        import sqlalchemy as sa
        from skyportal.handlers.api.source import remove_obj_thumbnails
        from skyportal.models import Candidate, Obj

        # Flushed first, so a failure inside the savepoint is the move's own.
        await session.flush()
        try:
            async with session.begin_nested():
                candidate = await session.scalar(
                    sa.select(Candidate.id).where(Candidate.obj_id == source.id).limit(1)
                )
                if candidate is not None:
                    log.info("not moving %s: it has candidates", source.id)
                    return False
                obj = await session.scalar(sa.select(Obj).where(Obj.id == source.id))
                shifted = (obj.ra, obj.dec) != (source.ra, source.dec)
                obj.ra, obj.dec = source.ra, source.dec
                obj.ra_err = obj.dec_err = source.position_error
                obj.healpix = ha.constants.HPX.lonlat_to_healpix(
                    source.ra * u.deg, source.dec * u.deg
                )
        except Exception as exc:
            log.warning("could not move %s: %s", source.id, exc)
            return False
        if shifted:
            # Its cutouts show the old field; SkyPortal drops them on a move too.
            try:
                await asyncio.to_thread(remove_obj_thumbnails, source.id)
            except Exception as exc:
                log.warning("could not drop the thumbnails of %s: %s", source.id, exc)
        log.info("moved %s to %s, %s", source.id, source.ra, source.dec)
        return True

    async def write_photometry(self, session: Any, points: list[Any], group_ids: list[int]) -> int:
        """Post photometry, one call per instrument.

        The payload is column-oriented (PhotMagFlexible), and duplicates are
        resolved against SkyPortal's unique deduplication index rather than by
        tracking what this process has already sent. A circular read again, after
        GCN corrected it or circex improved, replaces the points of its earlier
        reading on the same source.
        """
        # Mag-space and flux-space rows carry different required keys, so they are
        # grouped separately: one payload cannot be validated as both.
        by_instrument: dict[tuple[str, int, bool], list[Any]] = defaultdict(list)
        for point in points:
            flux_space = getattr(point, "is_flux_space", False)
            by_instrument[(point.obj_id, point.instrument_id, flux_space)].append(point)

        written = 0
        posted: set[int] = set()
        failed = False
        for (obj_id, instrument_id, flux_space), rows in by_instrument.items():
            payload: dict[str, Any] = {
                "obj_id": obj_id,
                "instrument_id": instrument_id,
                "mjd": [r.mjd for r in rows],
                "filter": [r.filter for r in rows],
                "magsys": [r.magsys for r in rows],
                "altdata": [r.altdata for r in rows],
                "origin": [ORIGIN] * len(rows),
            }
            if flux_space:
                payload["flux"] = [r.flux for r in rows]
                payload["fluxerr"] = [r.fluxerr for r in rows]
                payload["zp"] = [r.zp for r in rows]
            else:
                payload["mag"] = [r.mag for r in rows]
                payload["magerr"] = [r.magerr for r in rows]
                payload["limiting_mag"] = [r.limiting_mag for r in rows]
            if group_ids:
                payload["group_ids"] = group_ids
            self._record("photometry", {**payload, "n": len(rows)})
            written += len(rows)
            if not self.live:
                continue
            import sqlalchemy as sa
            from skyportal.handlers.api.photometry import add_external_photometry
            from skyportal.models import User

            user = await session.scalar(sa.select(User).where(User.id == self.user_id))
            ids, _ = await add_external_photometry(
                payload, user, session, duplicates="update", refresh=False
            )
            if ids is None:
                failed = True
            else:
                posted.update(ids)

        if not self.live or not points:
            return written
        if failed:
            log.warning("an upload failed: the points of earlier readings are kept")
            return written

        import sqlalchemy as sa
        from skyportal.handlers.api.photometry import full_update_phot_stats
        from skyportal.models import Photometry

        read = {
            (p.obj_id, circular_id)
            for p in points
            if (circular_id := p.altdata.get("circex_circular_id"))
        }
        stored = await session.scalars(
            sa.select(Photometry).where(
                Photometry.obj_id.in_({obj_id for obj_id, _ in read}),
                Photometry.origin == ORIGIN,
                Photometry.owner_id == self.user_id,
            )
        )
        stale = [
            row
            for row in stored.unique().all()
            if row.id not in posted
            and (row.obj_id, (row.altdata or {}).get("circex_circular_id")) in read
        ]
        for row in stale:
            await session.delete(row)
        if stale:
            await session.flush()
            await full_update_phot_stats(session, {row.obj_id for row in stale})
            log.info("replaced %d photometry point(s) of earlier readings", len(stale))
        return written

    async def write_extraction(
        self,
        session: Any,
        dateobs: Any,
        circular_id: int | None,
        data: dict[str, Any],
        circular_created_at: Any = None,
    ) -> None:
        """Store the structured extraction alongside the values derived from it.

        The derived writes lose everything the SkyPortal schema has no place for
        — provenance spans, redshift bounds, per-row telescopes — so keep the
        extraction itself for anything that wants to read it back.
        """
        self._record(
            "extraction",
            {
                "dateobs": str(dateobs),
                "circular_id": circular_id,
                "circular_created_at": str(circular_created_at) if circular_created_at else None,
            },
        )
        if not self.live:
            return
        import sqlalchemy as sa
        from skyportal.models import GcnEventExtraction

        existing = await session.scalar(
            sa.select(GcnEventExtraction).where(
                GcnEventExtraction.dateobs == dateobs,
                GcnEventExtraction.origin == ORIGIN,
                GcnEventExtraction.circular_id == circular_id,
            )
        )
        if existing is not None:
            existing.data = data
            if circular_created_at is not None:
                existing.circular_created_at = circular_created_at
            return
        session.add(
            GcnEventExtraction(
                dateobs=dateobs,
                origin=ORIGIN,
                circular_id=circular_id,
                circular_created_at=circular_created_at,
                data=data,
                sent_by_id=self.user_id,
            )
        )

    async def set_redshift(self, session: Any, obj_id: str, z: float, z_err: float | None) -> None:
        self._record("redshift", {"obj_id": obj_id, "redshift": z, "redshift_error": z_err})
        if not self.live:
            return
        import sqlalchemy as sa
        from skyportal.models import Obj

        obj = await session.scalar(sa.select(Obj).where(Obj.id == obj_id))
        if obj is None:
            log.warning("cannot set redshift: no source %s", obj_id)
            return
        obj.redshift = z
        obj.redshift_error = z_err

    async def reject_photometry(self, session: Any, obj_id: str, explanation: str) -> int:
        """Mark this producer's photometry on a source unreliable.

        A retracted counterpart's measurements are kept: deleting them would
        erase the record of what was reported, and a reader who saw the earlier
        value needs to find it marked rather than missing.
        """
        self._record("reject_photometry", {"obj_id": obj_id, "explanation": explanation})
        if not self.live:
            return 0
        import sqlalchemy as sa
        from skyportal.models import Photometry, PhotometryValidation

        rows = (
            (
                await session.scalars(
                    sa.select(Photometry).where(
                        Photometry.obj_id == obj_id, Photometry.origin == ORIGIN
                    )
                )
            )
            .unique()
            .all()
        )
        marked = 0
        for row in rows:
            existing = await session.scalar(
                sa.select(PhotometryValidation).where(PhotometryValidation.photometry_id == row.id)
            )
            if existing is not None:
                if existing.validated is not False:
                    existing.validated = False
                    existing.explanation = explanation
                    marked += 1
                continue
            session.add(
                PhotometryValidation(
                    photometry_id=row.id,
                    validated=False,
                    validator_id=self.user_id,
                    explanation=explanation,
                )
            )
            marked += 1
        if marked:
            log.info("marked %d photometry point(s) on %s unreliable", marked, obj_id)
        return marked


def render_plan(plan: list[dict[str, Any]]) -> str:
    """Human-readable dump of planned writes, for dry-run output."""
    return "\n".join(f"{p['op']}: {p['payload']}" for p in plan)
