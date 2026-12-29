"""Quotes whose detail requests keep failing, end to end across restarts. One such
quote may only fail a few syncs, but an outage has to fail every one."""

import asyncio
import copy
import logging
from datetime import timedelta
from typing import Any

import pytest
from estuary_cdk.http import HTTPError

from source_dealhub import api

from .test_api import (
    DETAILS_UNAVAILABLE,
    SERVER_ERROR,
    FakeHTTP,
    always_failing,
    needs_upgrade,
    quote_row,
)
from .test_failed_syncs import (
    BOTH,
    Capture,
    new_emit_lock,  # noqa: F401  # pyright: ignore[reportUnusedImport] (a fixture)
    quotes,
)

LIMIT = api.MAX_FAILED_SYNCS_PER_QUOTE


@pytest.fixture(autouse=True)
def give_up_at_once(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(api, "SERVER_ERROR_PATIENCE_SECONDS", 0)


def quote_id(i: int) -> str:
    return quote_row(i)["dealhub_quote_id"]


def reads(http: FakeHTTP) -> list[int]:
    return [int(url[-16:]) for url, _ in http.calls if "/api/v2/quote/" in url]


def failing(capture: Capture, binding: str) -> dict[int, int]:
    saved = capture.saved(binding)["sync_history"].get("failing_quotes", [])
    return {int(quote["dealhub_quote_id"]): quote["syncs"] for quote in saved}


async def next_sync(capture: Capture, http: FakeHTTP) -> str | None:
    """Restart the capture when its next sync is due, and stop it once that sync is
    stored. Returns the error if it fails instead."""
    if capture.state:
        capture.pass_time(timedelta(days=1))
    http.calls.clear()
    before = snapshots(capture)
    run = asyncio.create_task(capture.run(http, 30))
    while not run.done() and snapshots(capture) == before:  # noqa: ASYNC110
        await asyncio.sleep(0.005)
    if not run.done():
        run.cancel()
        await asyncio.wait([run])
        return None
    error = run.result()
    assert error, "the sync neither finished nor failed"
    return error


def snapshots(capture: Capture) -> list[Any]:
    bindings = capture.state.get("bindingStateV1", {})
    # The sync's record is saved on its own, before the snapshot.
    return [copy.deepcopy(b["snapshot"]) for b in bindings.values() if "snapshot" in b]


def with_details(capture: Capture, binding: str) -> set[int]:
    """The quotes stored with their details, or with their line items."""
    return {
        int(row["dealhub_quote_id"])
        for row in capture.rows[binding].values()
        if binding == "line_items" or row["details_available"]
    }


class DownAfter(FakeHTTP):
    """Every detail request fails after this many of them."""

    def __init__(self, http: FakeHTTP, answers: int):
        super().__init__(http.responses)
        self.answers = answers

    async def request(self, log: Any, url: str, *args: Any, **kwargs: Any):
        body = await super().request(log, url, *args, **kwargs)
        if len(reads(self)) > self.answers:
            raise SERVER_ERROR
        return body


@BOTH
@pytest.mark.asyncio
async def test_a_stuck_quote_stops_blocking_and_recovers(
    binding: str, caplog: pytest.LogCaptureFixture
):
    capture = Capture(binding)
    assert await next_sync(capture, quotes(0, 20)) is None
    rows = dict(capture.rows[binding])

    # Each sync runs in a new process, so the count has to come from saved state.
    for syncs in range(1, LIMIT + 1):
        error = await next_sync(capture, always_failing(quotes(0, 20), 3))
        assert error and quote_id(3) in error
        assert failing(capture, binding) == {3: syncs}
        assert capture.rows[binding] == rows

    everything_else = set(range(20)) - {3}
    for syncs in (LIMIT + 1, LIMIT + 2):
        http = always_failing(quotes(0, 20), 3)
        caplog.clear()
        assert await next_sync(capture, http) is None
        assert reads(http).count(3) == 1
        assert failing(capture, binding) == {3: syncs}
        assert capture.saved(binding)["sync_history"]["failures"] == 0
        assert with_details(capture, binding) == everything_else
        # It isn't a refusal, so it doesn't loosen that check.
        assert capture.saved(binding)["sync_history"]["refused"] == 0
        warnings = [
            record.args
            for record in caplog.records
            if record.levelno == logging.WARNING and "keeps failing" in record.msg
        ]
        assert [w["dealhub_quote_id"] for w in warnings] == [quote_id(3)]  # type: ignore[call-overload,index]
    if binding == "quotes":
        stored = [
            r for r in capture.rows[binding].values() if int(r["dealhub_quote_id"]) == 3
        ]
        assert [{k: v for k, v in r.items() if k != "_meta"} for r in stored] == [
            {**quote_row(3), "details_available": False}
        ]

    assert await next_sync(capture, quotes(0, 20)) is None
    assert with_details(capture, binding) == set(range(20))
    assert "failing_quotes" not in capture.saved(binding)["sync_history"]


@BOTH
@pytest.mark.parametrize("size", [1, 5, 40])
@pytest.mark.parametrize("stuck_before", [False, True])
@pytest.mark.asyncio
async def test_an_outage_always_fails(binding: str, size: int, stuck_before: bool):
    capture = Capture(binding)
    assert await next_sync(capture, quotes(0, size)) is None
    if stuck_before and size > 1:
        for _ in range(LIMIT + 1):
            await next_sync(capture, always_failing(quotes(0, size), 0))
        assert failing(capture, binding) == {0: LIMIT + 1}
    before = failing(capture, binding)
    rows = dict(capture.rows[binding])
    for _ in range(LIMIT + 2):
        assert await next_sync(capture, always_failing(quotes(0, size), *range(size)))
        assert failing(capture, binding) == before
        assert capture.rows[binding] == rows


@BOTH
@pytest.mark.asyncio
async def test_an_outage_that_starts_during_each_sync_always_fails(binding: str):
    # Few enough quotes fail that they aren't an outage by their number.
    capture = Capture(binding)
    assert await next_sync(capture, quotes(0, 20)) is None
    rows = dict(capture.rows[binding])
    for _ in range(LIMIT + 2):
        error = await next_sync(capture, DownAfter(quotes(0, 20), 15))
        assert error and "looks like an outage" in error
        assert failing(capture, binding) == {}
        assert capture.rows[binding] == rows


@BOTH
@pytest.mark.asyncio
async def test_a_refused_second_quote_does_not_show_that_dealhub_answers(binding: str):
    class RefusesLater(FakeHTTP):
        async def request(self, log: Any, url: str, *args: Any, **kwargs: Any):
            body = await super().request(log, url, *args, **kwargs)
            if len(reads(self)) > 20:
                raise DETAILS_UNAVAILABLE
            return body

    capture = Capture(binding)
    assert await next_sync(capture, quotes(0, 20)) is None
    http = RefusesLater(always_failing(quotes(0, 20), 3).responses)
    error = await next_sync(capture, http)
    assert error and "looks like an outage" in error
    assert failing(capture, binding) == {}


@BOTH
@pytest.mark.asyncio
async def test_upgrade_drafts_do_not_show_that_dealhub_answers(binding: str):
    # They can answer without details while DealHub returns no quote's details.
    http = quotes(0, 20)
    for i in range(12):
        http.responses[(f"/api/v2/quote/{quote_id(i)}", None)] = needs_upgrade(
            quote_row(i)
        )
    capture = Capture(binding)
    assert await next_sync(capture, http) is None
    rows = dict(capture.rows[binding])
    always_failing(http, *range(12, 20))
    for _ in range(LIMIT + 2):
        error = await next_sync(capture, http)
        assert error and "looks like an outage" in error
        assert failing(capture, binding) == {}
        assert capture.rows[binding] == rows


@pytest.mark.parametrize("fixed", [True, False])
@BOTH
@pytest.mark.asyncio
async def test_an_outage_that_ends_while_checking_does_not_count(
    binding: str, fixed: bool, monkeypatch: pytest.MonkeyPatch
):
    """The other quote is only returned after a while. By then the failing one may
    be fine too, so it is read once more."""
    monkeypatch.setattr(api, "QUICK_ANSWER_SECONDS", 0.05)

    class EndsDuringCheck(FakeHTTP):
        async def request(self, log: Any, url: str, *args: Any, **kwargs: Any):
            answer = await super().request(log, url, *args, **kwargs)
            if "/api/v2/quote/" not in url:
                return answer
            number = len(reads(self))
            if reads(self)[-1] == 3 and (number <= 21 or not fixed):
                raise SERVER_ERROR
            if number == 22:
                await asyncio.sleep(0.1)
            return answer

    capture = Capture(binding)
    http = EndsDuringCheck(quotes(0, 20).responses)
    error = await next_sync(capture, http)
    assert reads(http)[20:] == ([3, 19, 3] if fixed else [3, 19, 3, 19])
    assert (error is None) == fixed
    assert failing(capture, binding) == ({} if fixed else {3: 1})


@pytest.mark.asyncio
async def test_no_warning_when_the_sync_fails_for_another_quote(
    caplog: pytest.LogCaptureFixture,
):
    capture = Capture("quotes")
    for _ in range(LIMIT):
        assert await next_sync(capture, always_failing(quotes(0, 20), 3))
    assert await next_sync(capture, always_failing(quotes(0, 20), 3, 9))
    # Nothing was captured, so nothing was captured without details.
    assert not [r for r in caplog.records if "keeps failing" in r.getMessage()]


@pytest.mark.asyncio
async def test_a_refusal_does_not_show_that_dealhub_answers():
    # Error code 10 can be a temporary failure too.
    capture = Capture("quotes")
    http = quotes(3, 1)
    for _ in range(LIMIT + 2):
        assert await next_sync(capture, always_failing(http, 3))
        assert failing(capture, "quotes") == {}


@pytest.mark.asyncio
async def test_several_stuck_quotes_are_counted_together():
    capture = Capture("quotes")
    assert await next_sync(capture, quotes(0, 20)) is None
    for syncs in range(1, LIMIT + 1):
        assert await next_sync(capture, always_failing(quotes(0, 20), 3, 7))
        assert failing(capture, "quotes") == {3: syncs, 7: syncs}
    assert await next_sync(capture, always_failing(quotes(0, 20), 3, 7)) is None
    assert with_details(capture, "quotes") == set(range(20)) - {3, 7}

    # A new one gets its own three syncs.
    assert await next_sync(capture, always_failing(quotes(0, 20), 3, 7, 9))
    assert failing(capture, "quotes") == {3: LIMIT + 2, 7: LIMIT + 2, 9: 1}


@pytest.mark.asyncio
async def test_known_stuck_quotes_are_not_an_outage_by_their_number():
    capture = Capture("quotes")
    assert await next_sync(capture, quotes(0, 40)) is None
    first = range(api.MAX_QUOTES_SET_ASIDE - 1)
    for _ in range(LIMIT):
        assert await next_sync(capture, always_failing(quotes(0, 40), *first))
    more = range(api.MAX_QUOTES_SET_ASIDE + 3)
    for _ in range(LIMIT):
        assert await next_sync(capture, always_failing(quotes(0, 40), *more))
    assert await next_sync(capture, always_failing(quotes(0, 40), *more)) is None
    assert with_details(capture, "quotes") == set(range(40)) - set(more)


@pytest.mark.asyncio
async def test_the_count_starts_over_when_dealhub_answers():
    capture = Capture("quotes")
    assert await next_sync(capture, quotes(0, 20)) is None
    for _ in range(LIMIT - 1):
        assert await next_sync(capture, always_failing(quotes(0, 20), 3))
    assert await next_sync(capture, quotes(0, 20)) is None
    assert await next_sync(capture, always_failing(quotes(0, 20), 3))
    assert failing(capture, "quotes") == {3: 1}

    # A refusal is an answer too. The sync still fails, for the other quote.
    http = always_failing(quotes(0, 20), 4)
    http.responses[(f"/api/v2/quote/{quote_id(3)}", None)] = DETAILS_UNAVAILABLE
    assert await next_sync(capture, http)
    assert failing(capture, "quotes") == {4: 1}

    # Quotes that aren't listed any more are forgotten.
    assert await next_sync(capture, quotes(0, 4)) is None
    assert failing(capture, "quotes") == {}


@pytest.mark.asyncio
async def test_a_sync_that_fails_for_another_reason_keeps_the_count():
    capture = Capture("quotes")
    assert await next_sync(capture, quotes(0, 20)) is None
    for _ in range(LIMIT):
        assert await next_sync(capture, always_failing(quotes(0, 20), 3))
    denied = quotes(0, 20)
    denied.responses[(f"/api/v2/quote/{quote_id(0)}", None)] = HTTPError(
        "Forbidden", 403, b"no"
    )
    error = await next_sync(capture, denied)
    assert error and "Forbidden" in error
    assert failing(capture, "quotes") == {3: LIMIT}
    assert await next_sync(capture, always_failing(quotes(0, 20), 3)) is None


@pytest.mark.asyncio
async def test_the_only_quote_with_line_items_getting_stuck_deletes_nothing():
    http = quotes(0, 20)
    for i in range(1, 20):
        http.responses[(f"/api/v2/quote/{quote_id(i)}", None)]["line_items"] = []
    capture = Capture("line_items")
    assert await next_sync(capture, http) is None
    assert len(capture.rows["line_items"]) == 1
    for _ in range(LIMIT):
        assert await next_sync(capture, always_failing(http, 0))
    error = await next_sync(capture, http)
    assert error and "the last snapshot had rows" in error
    # A reset would delete the stored row, and support needs the ID.
    assert quote_id(0) in error and "reset" not in error
    assert len(capture.rows["line_items"]) == 1
