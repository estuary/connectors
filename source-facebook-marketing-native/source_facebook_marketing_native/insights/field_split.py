"""
Recovers a single-ad insights job that keeps failing. The job can't be split
by entity any further, so this splits its fields instead.
"""

import asyncio
from collections.abc import Awaitable, Callable
from logging import Logger

from estuary_cdk.http import HTTPError

from .. import diagnostics
from ..graph_api_client import FacebookAPIError
from ..models import FacebookInsightsResource

from .errors import (
    CannotSplitFurtherError,
    DataLimitExceededError,
    try_parse_facebook_api_error,
)
from .job_client import InsightsJobClient
from .metrics import JobMetrics
from .types import (
    FieldSplitPart,
    InsightRecord,
    InsightsJob,
    JobOutcome,
    JobSuccess,
    TimeRange,
)


# Retries for a single-field job before the field is declared unfetchable.
# Only the leaf retries: an internal node failing just means "split further",
# which is cheap and self-correcting, while dropping a field is irreversible.
MAX_FIELD_LEAF_RETRIES: int = 2


class FieldSplitter:
    """
    Runs a single-ad job's fields in halves until each part succeeds, then
    merges the parts back into whole rows.
    """

    def __init__(self, job_client: InsightsJobClient, download_slots: asyncio.Semaphore):
        self._job_client = job_client
        self._download_slots = download_slots

    @diagnostics.tracks_field_split
    async def run(
        self,
        log: Logger,
        job: InsightsJob,
        model: type[FacebookInsightsResource],
        account_id: str,
        time_range: TimeRange,
        job_desc: str,
        put_row: Callable[[InsightRecord], Awaitable[None]],
        metrics: JobMetrics,
        error: Exception | None = None,
    ) -> JobOutcome:
        """
        Recover an atomic job by splitting its field set instead of its entities.

        Losing some fields is the point of this fallback, but losing every one of
        them is not degradation - it means Facebook will not report on this
        entity at all, which no amount of splitting explains. Raise rather than
        let the cursor advance past data we never obtained.
        """
        pk_fields = requested_key_fields(model)
        splittable = [f for f in model.fields if f not in pk_fields]
        unfetched: list[str] = []

        log.info(
            f"{job_desc} cannot be split by entity; splitting its "
            f"{len(model.fields)} fields instead. Triggered by: {error}"
        )

        parts = await self._bisect_fields(
            log, job, model, account_id, time_range, job_desc,
            list(model.fields), pk_fields, unfetched, depth=0,
        )

        # A chunk that succeeded with no rows while a sibling returned rows
        # yielded no values for its fields, which is the same loss as a field
        # Facebook refused - only reached by a different route, and otherwise
        # invisible, since the records simply come out without those columns.
        # Gated on a sibling having rows: an entity with no activity in the
        # window empties every chunk, and that is not degradation.
        if any(part.records for part in parts):
            for part in parts:
                if not part.records:
                    unfetched.extend(f for f in part.fields if f not in pk_fields)

        if len(unfetched) == len(splittable):
            raise CannotSplitFurtherError(
                f"{job_desc}: Facebook would not report on any of its "
                f"{len(splittable)} fields, even one at a time. Last error: {error}"
            )

        records = merge_by_primary_key(parts, join_key(model))
        for record in records:
            await put_row(record)

        if unfetched:
            metrics.track_degraded(unfetched)

        log.info(
            f"Completed {job_desc} by field splitting: {len(records)} records "
            f"from {len(parts)} parts, "
            f"{len(model.fields) - len(unfetched)}/{len(model.fields)} fields",
            extra={"unfetched_fields": unfetched},
        )
        return JobSuccess(records_count=len(records))

    async def _bisect_fields(
        self,
        log: Logger,
        job: InsightsJob,
        model: type[FacebookInsightsResource],
        account_id: str,
        time_range: TimeRange,
        job_desc: str,
        fields: list[str],
        pk_fields: list[str],
        unfetched: list[str],
        depth: int,
    ) -> list[FieldSplitPart]:
        """
        Halve the field set until each part succeeds, dropping what never succeeds.

        Primary keys ride along in both halves so the parts can be re-joined.
        Returns one part per successful chunk; fields that fail even alone are
        appended to `unfetched` and contribute no part at all.
        """
        part_desc = f"{job_desc} fields[{len(fields)}] d={depth}"
        non_pk = [f for f in fields if f not in pk_fields]
        last_error: Exception | None = None

        attempts = MAX_FIELD_LEAF_RETRIES if len(non_pk) <= 1 else 1
        for attempt in range(1, attempts + 1):
            try:
                return [
                    FieldSplitPart(
                        fields=fields,
                        records=await self._run_with_fields(
                            log, job, model, account_id, time_range, fields, part_desc
                        ),
                    )
                ]
            except HTTPError as e:
                # Only Facebook's own rejections mean "this request is too big".
                # A transport failure must propagate, or a network blip would be
                # silently recorded as a field Facebook cannot report on.
                converted = try_parse_facebook_api_error(e)
                if converted is None:
                    raise
                last_error = converted
            except (FacebookAPIError, DataLimitExceededError) as e:
                last_error = e

            if attempt < attempts:
                log.warning(
                    f"{part_desc} failed (attempt {attempt}/{attempts}), retrying",
                    extra={"fields": fields, "depth": depth},
                )

        if not non_pk:
            raise CannotSplitFurtherError(
                f"{job_desc} cannot be reduced below its primary keys "
                f"({pk_fields}): {last_error}"
            )

        if len(non_pk) == 1:
            dropped = str(non_pk[0])
            log.warning(
                f"{job_desc}: Facebook cannot report on field '{dropped}' for "
                f"this entity; dropping it.",
                extra={
                    "unfetched_field": dropped,
                    "entity_ids": job.entity_ids,
                    "since": time_range["since"],
                    "until": time_range["until"],
                },
            )
            unfetched.append(dropped)
            return []

        mid = len(non_pk) // 2
        halves = (pk_fields + non_pk[:mid], pk_fields + non_pk[mid:])
        log.info(
            f"Field split {part_desc}: {len(non_pk)} fields -> "
            f"{mid} + {len(non_pk) - mid}"
        )

        results: list[FieldSplitPart] = []
        for half in halves:
            results.extend(
                await self._bisect_fields(
                    log, job, model, account_id, time_range, job_desc,
                    half, pk_fields, unfetched, depth + 1,
                )
            )
        return results

    async def _run_with_fields(
        self,
        log: Logger,
        job: InsightsJob,
        model: type[FacebookInsightsResource],
        account_id: str,
        time_range: TimeRange,
        fields: list[str],
        job_desc: str,
    ) -> list[InsightRecord]:
        """Run one field subset to completion, returning its verified rows."""
        job_id = await self._job_client.submit_job(
            log=log,
            account_id=account_id,
            level=model.level,
            fields=fields,
            time_range=time_range,
            breakdowns=model.breakdowns,
            action_breakdowns=model.action_breakdowns,
            action_attribution_windows=model.action_attribution_windows,
            filtering=job.filter(),
            job_desc=job_desc,
        )

        await self._job_client.wait_for_completion(log, job_id, job_desc)

        async with self._download_slots:
            records = [
                record
                async for record in self._job_client.fetch_results(
                    log, job_id, account_id, model.level
                )
            ]

        # Checked per chunk rather than on the merged output: this fails before
        # the remaining chunks are run, and before a bad key can collapse rows
        # into a record that no longer shows what went wrong.
        verify_join_key(records, join_key(model), fields, job_desc)
        diagnostics.add_field_split_rows(len(records))

        return records


def join_key(model: type[FacebookInsightsResource]) -> list[str]:
    """
    Every column that identifies a row, used to re-join field-split parts.

    This is the model's full primary key, which is not the same thing as
    the key columns that have to be requested: a breakdown stream is keyed
    on its breakdown columns, and those arrive because `breakdowns` is set,
    not because they were asked for as fields. Joining on the requestable
    subset alone would collapse every breakdown row of an entity-day into
    one record.

    Which columns Facebook returns unasked is not knowable from the model:
    breakdown columns come from `breakdowns`, `date_start` and `date_stop`
    from the unconditional `time_increment=1`, and `account_id` is stamped
    on by `InsightsJobClient.fetch_results`. Custom insights models rely on
    that - they key on `/date_start` without listing it in `fields`.
    `verify_join_key` checks the returned rows instead of trying to
    predict them.
    """
    pointers = [key.lstrip("/") for key in model.primary_keys]
    assert all("/" not in p for p in pointers), (
        f"{model.name} has a nested primary key; the field-split join key "
        f"assumes top-level pointers: {model.primary_keys}"
    )
    return pointers


def requested_key_fields(model: type[FacebookInsightsResource]) -> list[str]:
    """
    The key columns that are requestable fields, so ride along in every part.

    Breakdown columns are deliberately excluded: Facebook rejects them as
    fields, and every part gets them anyway from the unchanged `breakdowns`
    parameter.
    """
    return [p for p in join_key(model) if p in model.fields]


def verify_join_key(
    records: list[InsightRecord],
    join_key: list[str],
    fields: list[str],
    job_desc: str,
) -> None:
    """
    Refuse a chunk whose rows do not all carry the whole join key.

    A key column missing from a row makes that row indistinguishable from
    every other row missing it, so merging would silently collapse unrelated
    rows and still report success. Nothing downstream catches it either:
    custom insights models make their breakdown columns optional, so the
    collapsed record validates cleanly. Fail the day and leave the cursor
    where it is instead.
    """
    missing: set[str] = set()
    for record in records:
        missing.update(key for key in join_key if key not in record)

    if missing:
        raise CannotSplitFurtherError(
            f"{job_desc}: Facebook returned rows without the key "
            f"column(s) {sorted(missing)} while {len(fields)} fields were "
            f"requested, so the field-split parts cannot be re-joined"
        )


def merge_by_primary_key(
    parts: list[FieldSplitPart], pk_fields: list[str]
) -> list[InsightRecord]:
    """
    Re-join field-split parts into whole records, keyed on the primary key.

    `pk_fields` must be the model's whole key (see `join_key`), not just
    the part of it that was requested as fields.
    """
    merged: dict[tuple, InsightRecord] = {}

    for part in parts:
        for record in part.records:
            key = tuple(record.get(f) for f in pk_fields)
            merged.setdefault(key, {}).update(record)

    return list(merged.values())
