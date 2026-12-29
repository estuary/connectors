import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from typing import Any

import aiohttp
import pytest
from estuary_cdk.flow import ValidationError
from estuary_cdk.http import HTTPError

from source_dealhub import api, resources
from source_dealhub.models import EndpointConfig
from source_dealhub.models import DEFAULT_BASE_URL

LOG = logging.getLogger(__name__)
BASE = DEFAULT_BASE_URL


class FakeHTTP:
    """Answers requests from a table keyed by (path, offset). A value that is
    an HTTPError is raised; anything else is returned as JSON."""

    def __init__(self, responses: dict[tuple[str, int | None], Any]):
        self.responses = responses
        self.calls: list[tuple[str, dict[str, Any] | None]] = []

    async def request(
        self,
        log: logging.Logger,
        url: str,
        params: dict[str, Any] | None = None,
        should_retry: Any = None,
        timeout: Any = None,
    ):
        self.calls.append((url, params))
        # Without a timeout, one request that hangs holds up both quote snapshots.
        assert timeout or "/api/v2/quote/" not in url
        path = url.removeprefix(BASE)
        response = self.responses[(path, (params or {}).get("offset"))]
        if isinstance(response, HTTPError):
            raise response
        return json.dumps(response).encode()


def page(field: str, rows: list[dict], offset: int, limit: int, more: bool) -> dict:
    return {
        "info": {
            "offset": offset,
            "limit": limit,
            "more_results_matching_the_request": more,
        },
        field: rows,
    }


def quote_row(i: int) -> dict:
    return {
        "dealhub_quote_id": f"{i:016d}",
        "status": "Won",
        "quote_upgrade_required": False,
    }


DETAILS_UNAVAILABLE = HTTPError("Bad request", 400, b'{"data": "x", "errorCode": 10}')


def not_found(row: dict) -> HTTPError:
    # The body DealHub sent live for a quote ID that doesn't exist.
    return HTTPError(
        "Bad request",
        400,
        f"Entity (ID = {row['dealhub_quote_id']}) not found.".encode(),
    )


async def collect[T](items: AsyncIterator[T]) -> list[T]:
    return [item async for item in items]


@pytest.mark.asyncio
async def test_quotes_walk_pages_and_fall_back_per_quote(
    caplog: pytest.LogCaptureFixture,
):
    rows = [quote_row(i) for i in range(3)]
    http = FakeHTTP(
        {
            (api.QUOTES_PATH, 0): page("quotes", rows[:2], 0, 2, True),
            (api.QUOTES_PATH, 2): page("quotes", rows[2:], 2, 2, False),
            (f"/api/v2/quote/{rows[0]['dealhub_quote_id']}", None): DETAILS_UNAVAILABLE,
            (f"/api/v2/quote/{rows[1]['dealhub_quote_id']}", None): {
                **rows[1],
                "summary": {"currency": "USD"},
            },
            (f"/api/v2/quote/{rows[2]['dealhub_quote_id']}", None): DETAILS_UNAVAILABLE,
        }
    )

    with caplog.at_level(logging.WARNING):
        docs = await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]

    dumped = [d.model_dump(exclude={"meta_"}) for d in docs]
    assert [d["details_available"] for d in dumped] == [True, False, False]
    # Refused quotes are read again after the others, so they come last.
    assert [d["dealhub_quote_id"] for d in dumped] == [
        rows[i]["dealhub_quote_id"] for i in (1, 0, 2)
    ]
    assert dumped[0]["summary"] == {"currency": "USD"}
    assert "summary" not in dumped[1]

    # The list is read without `feature`; details are asked for per quote.
    list_calls = [p for url, p in http.calls if url.endswith(api.QUOTES_PATH)]
    assert all("feature" not in (p or {}) for p in list_calls)
    detail_calls = [p for url, p in http.calls if "/api/v2/quote/" in url]
    assert all(p == {"feature": api.QUOTE_FEATURES} for p in detail_calls)
    assert "info" not in api.QUOTE_FEATURES

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1


@pytest.mark.asyncio
async def test_line_items_one_doc_per_line_tagged_with_quote(
    caplog: pytest.LogCaptureFixture,
):
    rows = [quote_row(i) for i in range(3)]
    line = {"id": "1", "sku": "a", "net_price": 10.0}
    http = FakeHTTP(
        {
            (api.QUOTES_PATH, 0): page("quotes", rows, 0, 50, False),
            (f"/api/v2/quote/{rows[0]['dealhub_quote_id']}", None): {
                **rows[0],
                "line_items": [line, {**line, "id": "2", "sku": "b"}],
            },
            (f"/api/v2/quote/{rows[1]['dealhub_quote_id']}", None): DETAILS_UNAVAILABLE,
            (f"/api/v2/quote/{rows[2]['dealhub_quote_id']}", None): {
                **rows[2],
                "line_items": [],
            },
        }
    )

    with caplog.at_level(logging.WARNING):
        docs = await collect(api.snapshot_line_items(http, BASE, LOG))  # type: ignore[arg-type]

    dumped = [d.model_dump(exclude={"meta_"}) for d in docs]
    assert [(d["dealhub_quote_id"], d["id"], d["sku"]) for d in dumped] == [
        (rows[0]["dealhub_quote_id"], "1", "a"),
        (rows[0]["dealhub_quote_id"], "2", "b"),
    ]
    assert dumped[0]["net_price"] == 10.0
    detail_calls = [p for url, p in http.calls if "/api/v2/quote/" in url]
    assert all(p == {"feature": api.LINE_ITEMS_FEATURE} for p in detail_calls)
    assert api.LINE_ITEMS_FEATURE not in api.QUOTE_FEATURES

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1


def needs_upgrade(row: dict) -> dict:
    # The whole 200 body DealHub sent live for two drafts: none of the features
    # asked for are in it.
    return {**row, "status": "Draft", "quote_upgrade_required": True}


@pytest.mark.asyncio
async def test_draft_needing_an_upgrade_has_no_line_items(
    caplog: pytest.LogCaptureFixture,
):
    rows = [quote_row(i) for i in range(2)]
    http = FakeHTTP(
        {
            (api.QUOTES_PATH, 0): page("quotes", rows, 0, 50, False),
            (f"/api/v2/quote/{rows[0]['dealhub_quote_id']}", None): needs_upgrade(
                rows[0]
            ),
            # The flag alone doesn't matter: line items that are there are read.
            (f"/api/v2/quote/{rows[1]['dealhub_quote_id']}", None): {
                **needs_upgrade(rows[1]),
                "line_items": [{"id": "1", "sku": "a"}],
            },
        }
    )
    with caplog.at_level(logging.WARNING):
        docs = await collect(api.snapshot_line_items(http, BASE, LOG))  # type: ignore[arg-type]
    assert [d.dealhub_quote_id for d in docs] == [rows[1]["dealhub_quote_id"]]
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert [r.args for r in warnings] == [{"quotes_without_line_items": 1, "quotes": 2}]


@pytest.mark.asyncio
async def test_draft_needing_an_upgrade_keeps_only_list_fields():
    rows = [quote_row(i) for i in range(2)]
    http = FakeHTTP(
        {
            (api.QUOTES_PATH, 0): page("quotes", rows, 0, 50, False),
            (f"/api/v2/quote/{rows[0]['dealhub_quote_id']}", None): needs_upgrade(
                rows[0]
            ),
            (f"/api/v2/quote/{rows[1]['dealhub_quote_id']}", None): {
                **needs_upgrade(rows[1]),
                "summary": {"currency": "USD"},
            },
        }
    )
    docs = await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    assert [d.details_available for d in docs] == [False, True]


@pytest.mark.asyncio
async def test_missing_line_items_without_the_upgrade_flag_fails():
    # An answer we don't know must not delete the quote's stored line items.
    row = quote_row(0)
    http = FakeHTTP(
        {
            (api.QUOTES_PATH, 0): page("quotes", [row], 0, 50, False),
            (f"/api/v2/quote/{row['dealhub_quote_id']}", None): row,
        }
    )
    with pytest.raises(RuntimeError, match="no line_items field"):
        await collect(api.snapshot_line_items(http, BASE, LOG))  # type: ignore[arg-type]


def all_refused(count: int) -> FakeHTTP:
    rows = [quote_row(i) for i in range(count)]
    responses: dict[tuple[str, int | None], Any] = {
        (api.QUOTES_PATH, 0): page("quotes", rows, 0, 50, False)
    }
    for row in rows:
        responses[(f"/api/v2/quote/{row['dealhub_quote_id']}", None)] = (
            DETAILS_UNAVAILABLE
        )
    return FakeHTTP(responses)


@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.asyncio
async def test_refusal_for_every_quote_fails_instead_of_emptying_snapshot(
    snapshot: str,
):
    count = api.MIN_QUOTES_TO_FAIL_ON_REFUSAL
    with pytest.raises(RuntimeError, match=f"{count} of {count} listed quotes"):
        await collect(getattr(api, snapshot)(all_refused(count), BASE, LOG))


@pytest.mark.parametrize(
    "snapshot, docs", [("snapshot_quotes", 3), ("snapshot_line_items", 0)]
)
@pytest.mark.asyncio
async def test_refusal_for_every_quote_of_a_small_account_only_warns(
    snapshot: str, docs: int, caplog: pytest.LogCaptureFixture
):
    # A tiny account whose quotes are all refused drafts must not stop the
    # other streams.
    with caplog.at_level(logging.WARNING):
        out = await collect(getattr(api, snapshot)(all_refused(3), BASE, LOG))
    assert len(out) == docs
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert isinstance(warnings[0].args, dict)
    assert warnings[0].args["quotes"] == 3


def partly_refused(refused: int, answered: int, needs_upgrade: bool) -> FakeHTTP:
    rows = [
        {**quote_row(i), "quote_upgrade_required": needs_upgrade and i < refused}
        for i in range(refused + answered)
    ]
    responses: dict[tuple[str, int | None], Any] = {
        (api.QUOTES_PATH, 0): page("quotes", rows, 0, 50, False)
    }
    for i, row in enumerate(rows):
        responses[(f"/api/v2/quote/{row['dealhub_quote_id']}", None)] = (
            DETAILS_UNAVAILABLE
            if i < refused
            else {**row, "summary": {}, "line_items": [{"sku": "a"}]}
        )
    return FakeHTTP(responses)


@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.parametrize(
    "refused, answered, needs_upgrade, fails",
    [
        pytest.param(11, 9, False, True, id="over half"),
        pytest.param(10, 10, False, False, id="half"),
        # DealHub's list already says why it refuses these.
        pytest.param(11, 9, True, False, id="over half need an upgrade"),
        pytest.param(5, 4, False, False, id="small account"),
    ],
)
@pytest.mark.asyncio
async def test_refusals_for_most_quotes_fail_unless_explained(
    snapshot: str, refused: int, answered: int, needs_upgrade: bool, fails: bool
):
    http = partly_refused(refused, answered, needs_upgrade)
    docs = collect(getattr(api, snapshot)(http, BASE, LOG, had_rows=True))
    if fails:
        with pytest.raises(RuntimeError, match="11 of 20 listed quotes"):
            await docs
    else:
        await docs


class FlakyHTTP(FakeHTTP):
    """Fails the first `failures` detail requests, then answers normally."""

    def __init__(
        self,
        responses: dict[tuple[str, int | None], Any],
        failures: int,
        error: Exception = DETAILS_UNAVAILABLE,
    ):
        super().__init__(responses)
        self.failures = failures
        self.error = error

    async def request(
        self,
        log: logging.Logger,
        url: str,
        params: dict[str, Any] | None = None,
        should_retry: Any = None,
        timeout: Any = None,
    ):
        body = await super().request(log, url, params, timeout=timeout)
        if "/api/v2/quote/" in url and self.failures:
            self.failures -= 1
            raise self.error
        return body


@pytest.mark.parametrize("failures, available", [(1, True), (3, False)])
@pytest.mark.asyncio
async def test_refused_quotes_are_read_again_after_the_others(
    failures: int, available: bool
):
    # The first two quotes are refused, then (at three failures) one again.
    http = FlakyHTTP(partly_refused(0, 2, False).responses, failures)
    quotes = await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    assert all(q.details_available for q in quotes) == available
    read = [url[-1] for url, _ in http.calls if "/api/v2/quote/" in url]
    assert read == (["0", "1", "0"] if available else ["0", "1", "0", "1"])


@pytest.mark.asyncio
async def test_a_refused_quote_waits_before_it_is_read_again(
    monkeypatch: pytest.MonkeyPatch,
):
    # The last quote in the list has no other reads to wait behind.
    monkeypatch.setattr(api, "REFUSED_REREAD_DELAY_SECONDS", 0.05)
    http = FlakyHTTP(partly_refused(0, 1, False).responses, 1)
    started = time.monotonic()
    quotes = await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    assert [q.details_available for q in quotes] == [True]
    assert time.monotonic() - started >= 0.05


SERVER_ERROR = HTTPError("Server error", 503, b"down")


def always_failing(http: FakeHTTP, *quotes: int) -> FakeHTTP:
    for i in quotes:
        path = f"/api/v2/quote/{quote_row(i)['dealhub_quote_id']}"
        http.responses[(path, None)] = SERVER_ERROR
    return http


@pytest.mark.parametrize(
    "error", [SERVER_ERROR, TimeoutError(), aiohttp.ServerDisconnectedError()]
)
@pytest.mark.parametrize("patience, order", [(60, "012"), (0, "120")])
@pytest.mark.asyncio
async def test_a_quote_with_server_errors_is_retried_then_read_after_the_others(
    patience: int, order: str, error: Exception, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(api, "SERVER_ERROR_MAX_BACKOFF_SECONDS", 0)
    monkeypatch.setattr(api, "SERVER_ERROR_PATIENCE_SECONDS", patience)
    http = FlakyHTTP(partly_refused(0, 3, False).responses, 1, error)
    quotes = await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    assert [q.details_available for q in quotes] == [True] * 3
    assert "".join(q.dealhub_quote_id[-1] for q in quotes) == order


@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.asyncio
async def test_a_quote_that_still_gets_server_errors_at_the_end_fails(
    snapshot: str, monkeypatch: pytest.MonkeyPatch
):
    # Nothing says its details are gone, so its stored rows must not be deleted.
    monkeypatch.setattr(api, "SERVER_ERROR_PATIENCE_SECONDS", 0)
    http = always_failing(partly_refused(0, 40, False), 1)
    with pytest.raises(
        api.QuoteRequestFailed,
        match=f"{quote_row(1)['dealhub_quote_id']}.*Server error",
    ):
        await collect(getattr(api, snapshot)(http, BASE, LOG))
    read = [int(url[-16:]) for url, _ in http.calls if "/api/v2/quote/" in url]
    # The last read is the check that DealHub still answers for another quote.
    assert read == [*range(40), 1, 39]


@pytest.mark.asyncio
async def test_many_quotes_with_server_errors_fail_early(
    monkeypatch: pytest.MonkeyPatch,
):
    # Every other quote answers, so the errors never come in a row.
    monkeypatch.setattr(api, "SERVER_ERROR_PATIENCE_SECONDS", 0)
    http = always_failing(partly_refused(0, 100, False), *range(0, 100, 2))
    with pytest.raises(api.QuoteRequestFailed):
        await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    read = [url for url, _ in http.calls if "/api/v2/quote/" in url]
    assert len(read) == 2 * api.MAX_QUOTES_SET_ASIDE - 1


@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.parametrize(
    "last_good, now, flagged, fails",
    [
        pytest.param(20, 25, False, False, id="a few more"),
        pytest.param(20, 26, False, True, id="a jump"),
        # DealHub's error doesn't say it is about the upgrade.
        pytest.param(20, 26, True, True, id="a jump in flagged quotes"),
        pytest.param(40, 0, False, False, id="fewer than last time"),
        pytest.param(60, 60, False, False, id="over half as last time"),
        pytest.param(None, 50, False, False, id="half, nothing to compare"),
        pytest.param(None, 51, False, True, id="over half, nothing to compare"),
        pytest.param(100, 100, False, True, id="all of them as last time"),
        # Within the allowance, but most quotes would lose their details.
        pytest.param(48, 51, False, True, id="newly over half"),
    ],
)
@pytest.mark.asyncio
async def test_refusals_are_judged_by_the_last_good_sync(
    snapshot: str, last_good: int | None, now: int, flagged: bool, fails: bool
):
    refused = api.RefusedQuotes(last_good=last_good, last_listed=100)
    http = partly_refused(now, 100 - now, flagged)
    docs = collect(
        getattr(api, snapshot)(http, BASE, LOG, refused=refused, had_rows=True)
    )
    if fails:
        with pytest.raises(RuntimeError, match=f"{now} of 100 listed quotes"):
            await docs
    else:
        await docs
    assert refused.now == now


@pytest.mark.parametrize(
    "last_good, last_listed, now, listed, fails",
    [
        pytest.param(30, 100, 36, 110, False, id="new quotes refused"),
        pytest.param(30, 100, 46, 110, True, id="more than the new quotes"),
        pytest.param(60, 100, 61, 120, False, id="over half both times"),
        pytest.param(40, 100, 40, 79, False, id="over half after deletes"),
        pytest.param(5, 0, 90, 100, True, id="no saved length"),
        # Quotes that were read disappear, and the refusals become most of the list.
        pytest.param(6, 13, 9, 10, True, id="newly over half of a shorter list"),
    ],
)
@pytest.mark.asyncio
async def test_refusals_are_judged_by_the_size_of_the_list(
    last_good: int, last_listed: int, now: int, listed: int, fails: bool
):
    refused = api.RefusedQuotes(last_good=last_good, last_listed=last_listed)
    http = partly_refused(now, listed - now, False)
    docs = collect(
        api.snapshot_quotes(http, BASE, LOG, refused=refused, had_rows=True)  # type: ignore[arg-type]
    )
    if fails:
        with pytest.raises(RuntimeError, match="Refused in the last good sync"):
            await docs
    else:
        await docs


@pytest.mark.parametrize(
    "last_good, last_unexplained, last_listed, now, flagged, listed, fails",
    [
        # Both times with the same two upgrade drafts, which aren't counted.
        pytest.param(6, 4, 10, 9, 2, 12, True, id="newly over half without drafts"),
        pytest.param(6, 4, 10, 8, 2, 12, False, id="no more than the new quotes"),
        pytest.param(5, 0, 10, 6, 6, 11, False, id="only drafts"),
        pytest.param(6, 2, 10, 6, 0, 10, True, id="other quotes than the drafts"),
        pytest.param(60, 55, 100, 62, 5, 100, False, id="over half both times"),
        # Saved before drafts were counted apart.
        pytest.param(4, None, 10, 7, 0, 12, True, id="no saved count"),
    ],
)
@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.asyncio
async def test_upgrade_drafts_are_left_out_of_the_majority(
    snapshot: str,
    last_good: int,
    last_unexplained: int | None,
    last_listed: int,
    now: int,
    flagged: int,
    listed: int,
    fails: bool,
):
    refused = api.RefusedQuotes(
        last_good=last_good, last_unexplained=last_unexplained, last_listed=last_listed
    )
    http = partly_refused(now, listed - now, False)
    for row in http.responses[(api.QUOTES_PATH, 0)]["quotes"][:flagged]:
        row["quote_upgrade_required"] = True
    docs = collect(
        getattr(api, snapshot)(http, BASE, LOG, refused=refused, had_rows=True)
    )
    if fails:
        with pytest.raises(RuntimeError, match="Refused in the last good sync"):
            await docs
    else:
        await docs
        assert (refused.now, refused.unexplained) == (now, now - flagged)


@pytest.mark.asyncio
async def test_nothing_read_because_most_quotes_are_not_found_fails():
    http = partly_refused(1, 9, True)
    for i in range(1, 10):
        path = f"/api/v2/quote/{quote_row(i)['dealhub_quote_id']}"
        http.responses[(path, None)] = not_found(quote_row(i))
    with pytest.raises(RuntimeError, match="10 of 10 listed quotes. Check the API"):
        await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]


@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.asyncio
async def test_most_quotes_refused_is_fine_without_stored_rows(snapshot: str):
    # The state after a dataflow reset, which is how to accept lasting refusals.
    http = partly_refused(60, 40, False)
    refused = api.RefusedQuotes()
    await collect(getattr(api, snapshot)(http, BASE, LOG, refused=refused))
    assert refused.now == 60


@pytest.mark.asyncio
async def test_one_flagged_quote_does_not_hide_that_all_are_refused():
    http = all_refused(10)
    http.responses[(api.QUOTES_PATH, 0)]["quotes"][0]["quote_upgrade_required"] = True
    with pytest.raises(RuntimeError, match="10 of 10 listed quotes. Check the API"):
        await collect(
            api.snapshot_quotes(
                http,  # type: ignore[arg-type]
                BASE,
                LOG,
                refused=api.RefusedQuotes(last_good=5, last_listed=10),
            )
        )


@pytest.mark.asyncio
async def test_a_first_refusal_after_server_errors_is_read_again(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(api, "SERVER_ERROR_PATIENCE_SECONDS", 0)

    class Mixed(FakeHTTP):
        answers = [SERVER_ERROR, DETAILS_UNAVAILABLE]

        async def request(self, log: Any, url: str, *args: Any, **kwargs: Any):
            body = await super().request(log, url, *args, **kwargs)
            if url.endswith(quote_row(0)["dealhub_quote_id"]) and self.answers:
                raise self.answers.pop(0)
            return body

    http = Mixed(partly_refused(0, 3, False).responses)
    docs = await collect(api.snapshot_line_items(http, BASE, LOG))  # type: ignore[arg-type]
    assert len(docs) == 3


@pytest.mark.parametrize("answer", [{}, {"line_items": []}])
@pytest.mark.asyncio
async def test_line_items_are_kept_when_every_quote_now_needs_an_upgrade(
    answer: dict[str, Any],
):
    http = always_failing(partly_refused(0, 3, False))
    for i in range(3):
        path = f"/api/v2/quote/{quote_row(i)['dealhub_quote_id']}"
        http.responses[(path, None)] = {**needs_upgrade(quote_row(i)), **answer}
    with pytest.raises(RuntimeError, match="the last snapshot had rows"):
        await collect(
            api.snapshot_line_items(http, BASE, LOG, had_rows=True)  # type: ignore[arg-type]
        )


@pytest.mark.asyncio
async def test_a_jump_in_a_small_account_fails():
    docs = api.snapshot_quotes(
        all_refused(8),  # type: ignore[arg-type]
        BASE,
        LOG,
        refused=api.RefusedQuotes(last_good=0, last_listed=8),
        had_rows=True,
    )
    with pytest.raises(RuntimeError, match="8 of 8 listed quotes"):
        await collect(docs)


@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.parametrize("in_list", [True, False])
@pytest.mark.asyncio
async def test_an_account_of_only_upgrade_drafts_syncs(snapshot: str, in_list: bool):
    # DealHub says why it leaves out these details, so the token is fine.
    count = 2 * api.MIN_QUOTES_TO_FAIL_ON_REFUSAL
    http = partly_refused(count, 0, in_list)
    if not in_list:
        for i in range(count):
            row = quote_row(i)
            http.responses[(f"/api/v2/quote/{row['dealhub_quote_id']}", None)] = (
                needs_upgrade(row)
            )
    docs = await collect(getattr(api, snapshot)(http, BASE, LOG))
    assert len(docs) == (count if snapshot == "snapshot_quotes" else 0)


def test_rate_limited_retries_keep_the_pace(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(api, "DETAILS_INTERVAL_SECONDS", 2.0)
    limiter = api.DealHubRateLimiter()
    for _ in range(3000):
        limiter.update(LOG, limiter.delay, False)
    assert limiter.delay < 0.01
    limiter.update(LOG, limiter.delay, True)
    assert limiter.delay >= 2.0


@pytest.mark.parametrize("body", [{}, {"status": "Won"}, {"summary": None}])
@pytest.mark.asyncio
async def test_answer_without_details_is_not_called_details(body: dict[str, Any]):
    http = partly_refused(0, 2, False)
    http.responses[(f"/api/v2/quote/{quote_row(0)['dealhub_quote_id']}", None)] = body
    quotes = await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    assert [q.details_available for q in quotes] == [True, False]


@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.asyncio
async def test_upgrade_flag_in_the_detail_response_explains_a_refusal(snapshot: str):
    # The list rows don't have the flag; most detail responses do.
    http = partly_refused(0, 20, False)
    for i in range(11):
        row = quote_row(i)
        http.responses[(f"/api/v2/quote/{row['dealhub_quote_id']}", None)] = (
            needs_upgrade(row)
        )
    await collect(getattr(api, snapshot)(http, BASE, LOG))


@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.asyncio
@pytest.mark.parametrize("count", [1, api.MIN_QUOTES_TO_FAIL_ON_REFUSAL])
async def test_not_found_for_every_quote_fails_instead_of_emptying_snapshot(
    snapshot: str, count: int
):
    # Every quote answering "not found" points at the host or token, not at
    # deletions, so the snapshot must not commit empty.
    rows = [quote_row(i) for i in range(count)]
    responses: dict[tuple[str, int | None], Any] = {
        (api.QUOTES_PATH, 0): page("quotes", rows, 0, 50, False)
    }
    for row in rows:
        responses[(f"/api/v2/quote/{row['dealhub_quote_id']}", None)] = not_found(row)
    with pytest.raises(RuntimeError, match=f"{count} of {count} listed quotes"):
        await collect(getattr(api, snapshot)(FakeHTTP(responses), BASE, LOG))


@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.asyncio
async def test_quote_deleted_after_listing_is_skipped(
    snapshot: str, caplog: pytest.LogCaptureFixture
):
    rows = [quote_row(i) for i in range(2)]
    http = FakeHTTP(
        {
            (api.QUOTES_PATH, 0): page("quotes", rows, 0, 50, False),
            (f"/api/v2/quote/{rows[0]['dealhub_quote_id']}", None): not_found(rows[0]),
            (f"/api/v2/quote/{rows[1]['dealhub_quote_id']}", None): {
                **rows[1],
                "line_items": [{"id": "1", "sku": "a"}],
            },
        }
    )
    with caplog.at_level(logging.INFO):
        docs = await collect(getattr(api, snapshot)(http, BASE, LOG))
    assert [d.dealhub_quote_id for d in docs] == [rows[1]["dealhub_quote_id"]]
    gone = [r for r in caplog.records if "deleted after" in r.getMessage()]
    assert len(gone) == 1


@pytest.mark.asyncio
async def test_quote_listed_twice_is_read_once_and_cap_fails_before_details():
    rows = [quote_row(i) for i in range(3)]
    http = FakeHTTP(
        {
            # A quote created mid-walk pushes row 1 onto the second page too.
            (api.QUOTES_PATH, 0): page("quotes", rows[:2], 0, 2, True),
            (api.QUOTES_PATH, 2): page("quotes", rows[1:], 2, 2, False),
            **{(f"/api/v2/quote/{r['dealhub_quote_id']}", None): r for r in rows},
        }
    )
    docs = await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    assert [d.dealhub_quote_id for d in docs] == [r["dealhub_quote_id"] for r in rows]

    responses: dict[tuple[str, int | None], Any] = {}
    for offset in range(0, api.MAX_QUOTES_OFFSET + 1, 50):
        responses[(api.QUOTES_PATH, offset)] = page(
            "quotes", [quote_row(offset + i) for i in range(50)], offset, 50, True
        )
    capped = FakeHTTP(responses)
    with pytest.raises(RuntimeError, match="10,050 quotes"):
        await collect(api.snapshot_quotes(capped, BASE, LOG))  # type: ignore[arg-type]
    assert all(url.endswith(api.QUOTES_PATH) for url, _ in capped.calls)


@pytest.mark.asyncio
async def test_odd_rows_and_detail_bodies_do_not_fail_validation():
    row = quote_row(0)
    http = FakeHTTP(
        {
            (api.QUOTES_PATH, 0): page("quotes", [row], 0, 50, False),
            # No status in the details body, and a line item with a numeric id
            # and no SKU (a custom fee line, say).
            (f"/api/v2/quote/{row['dealhub_quote_id']}", None): {
                "summary": {},
                "line_items": [{"id": 1, "sku": None}],
            },
        }
    )
    quotes = await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    assert quotes[0].status == "Won" and quotes[0].details_available
    lines = await collect(api.snapshot_line_items(http, BASE, LOG))  # type: ignore[arg-type]
    assert lines[0].model_dump()["id"] == 1


def test_base_url_trailing_slash_is_dropped():
    from source_dealhub.models import EndpointConfig

    config = EndpointConfig.model_validate(
        {
            "credentials": {
                "credentials_title": "API Key",
                "access_token": "x",
            },
            "advanced": {"base_url": "https://api.dealhub.io/"},
        }
    )
    assert config.advanced.base_url == "https://api.dealhub.io"


@pytest.mark.parametrize(
    "base_url", ["http://api.dealhub.io", "api.dealhub.io", "https://", "https:///x"]
)
def test_base_url_must_be_https_with_a_host(base_url: str):
    from pydantic import ValidationError as PydanticValidationError

    from source_dealhub.models import EndpointConfig

    with pytest.raises(PydanticValidationError, match="https://"):
        EndpointConfig.model_validate(
            {
                "credentials": {"credentials_title": "API Key", "access_token": "x"},
                "advanced": {"base_url": base_url},
            }
        )


@pytest.mark.parametrize(
    "error",
    [
        HTTPError("Forbidden", 403, b'{"errorCode": 10}'),
        HTTPError("Bad request", 400, b'{"errorCode": 11}'),
        HTTPError("Bad request", 400, b"<html>"),
    ],
)
@pytest.mark.asyncio
async def test_other_detail_errors_propagate(error: HTTPError):
    row = quote_row(0)
    http = FakeHTTP(
        {
            (api.QUOTES_PATH, 0): page("quotes", [row], 0, 50, False),
            (f"/api/v2/quote/{row['dealhub_quote_id']}", None): error,
        }
    )
    with pytest.raises(HTTPError):
        await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_short_quote_page_with_more_to_come_skips_nothing():
    # Not seen live. DealHub echoes the limit asked for, so only the row count
    # can show that it sent fewer.
    rows = [quote_row(i) for i in range(5)]
    http = FakeHTTP(
        {
            (api.QUOTES_PATH, 0): page("quotes", rows[:3], 0, 50, True),
            (api.QUOTES_PATH, 3): page("quotes", rows[3:], 3, 50, False),
            **{(f"/api/v2/quote/{r['dealhub_quote_id']}", None): r for r in rows},
        }
    )
    docs = await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    assert {d.dealhub_quote_id for d in docs} == {r["dealhub_quote_id"] for r in rows}


@pytest.mark.asyncio
async def test_quote_paging_that_cannot_advance_fails():
    http = FakeHTTP({(api.QUOTES_PATH, 0): page("quotes", [], 0, 50, True)})
    with pytest.raises(RuntimeError, match="paging can't advance"):
        await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_product_paging_that_cannot_advance_fails():
    http = FakeHTTP(
        {
            (api.VERSIONS_PATH, None): {
                "versions": [{"version_id": 2, "status": "ACTIVE"}]
            },
            ("/api/v1/version/2/products", 0): page("products", [], 0, 1000, True),
        }
    )
    with pytest.raises(RuntimeError, match="paging can't advance"):
        await collect(api.snapshot_products(http, BASE, LOG))  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_products_only_for_active_versions():
    http = FakeHTTP(
        {
            (api.VERSIONS_PATH, None): {
                "versions": [
                    {"version_id": 1, "status": "DRAFT"},
                    {"version_id": 2, "status": "ACTIVE"},
                    {"version_id": 3, "status": "DEACTIVATED"},
                ]
            },
            ("/api/v1/version/2/products", 0): page(
                "products", [{"sku": "a"}], 0, 1000, True
            ),
            ("/api/v1/version/2/products", 1): page(
                "products", [{"sku": "b"}], 1, 1000, False
            ),
        }
    )
    docs = await collect(api.snapshot_products(http, BASE, LOG))  # type: ignore[arg-type]
    assert [(d.version_id, d.model_dump()["sku"]) for d in docs] == [
        (2, "a"),
        (2, "b"),
    ]


@pytest.mark.parametrize(
    "code, message",
    [
        (401, "Invalid DealHub API token"),
        (403, "Invalid DealHub API token"),
        (404, "Encountered error validating credentials"),
    ],
)
@pytest.mark.asyncio
async def test_failed_credential_check_is_a_validation_error(code: int, message: str):
    http = FakeHTTP({(api.QUOTES_PATH, 0): HTTPError("Denied", code)})
    with pytest.raises(ValidationError, match=message) as err:
        await api.validate_credentials(LOG, http, BASE)  # type: ignore[arg-type]
    assert "Denied" in str(err.value)


def test_snapshot_schemas_let_delete_tombstones_through():
    # The CDK's snapshot tombstones carry only _meta, so a collection schema
    # that requires any document field would reject every delete.
    from unittest.mock import Mock

    from estuary_cdk.capture import common

    from source_dealhub.models import EndpointConfig
    from source_dealhub.resources import all_resources

    config = EndpointConfig.model_validate(
        {
            "credentials": {
                "credentials_title": "API Key",
                "access_token": "x",
            }
        }
    )
    discovered = common.discovered(all_resources(LOG, Mock(), config))
    for binding in discovered.bindings:
        assert binding.key == ["/_meta/row_id"]
        assert binding.documentSchema.get("required", []) in ([], ["_meta"])


@pytest.mark.asyncio
async def test_quotes_and_line_items_share_one_paced_request_at_a_time(
    monkeypatch: pytest.MonkeyPatch,
):
    interval = 0.02
    monkeypatch.setattr(api, "DETAILS_INTERVAL_SECONDS", interval)
    starts: list[tuple[float, str]] = []
    in_flight = 0

    class TimedHTTP(FakeHTTP):
        async def request(
            self,
            log: logging.Logger,
            url: str,
            params: dict[str, Any] | None = None,
            should_retry: Any = None,
            timeout: Any = None,
        ):
            nonlocal in_flight
            if "/api/v2/quote/" not in url:
                return await super().request(log, url, params, timeout=timeout)
            assert not in_flight, "detail requests overlapped"
            in_flight += 1
            starts.append((time.monotonic(), str((params or {})["feature"])))
            await asyncio.sleep(0.001)
            in_flight -= 1
            return await super().request(log, url, params, timeout=timeout)

    http = TimedHTTP(partly_refused(1, 3, False).responses)
    config = EndpointConfig.model_validate(
        {"credentials": {"credentials_title": "API Key", "access_token": "x"}}
    )
    # all_resources is what has to hand both collections the same pacer.
    shared: list[api.DetailsPacer] = []
    original = api.DetailsPacer
    monkeypatch.setattr(
        resources, "DetailsPacer", lambda: shared.append(original()) or shared[-1]
    )
    resources.all_resources(LOG, http, config)  # type: ignore[arg-type]
    assert len(shared) == 1

    await asyncio.gather(
        *(
            collect(snapshot(http, BASE, LOG, pacer=shared[0]))  # type: ignore[arg-type]
            for snapshot in (api.snapshot_quotes, api.snapshot_line_items)
        )
    )

    # Four quotes per collection, with the refused one read again.
    assert len(starts) == 2 * (4 + 1)
    gaps = [b[0] - a[0] for a, b in zip(starts, starts[1:])]
    assert min(gaps) >= interval * 0.95
    # They take turns, so neither waits for the other to finish.
    assert all(a[1] != b[1] for a, b in zip(starts, starts[1:]))
