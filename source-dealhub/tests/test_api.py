import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from typing import Any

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
    ):
        self.calls.append((url, params))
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
            (api.QUOTES_PATH, 0): page("quotes", rows[:2], 0, 50, True),
            (api.QUOTES_PATH, 50): page("quotes", rows[2:], 50, 50, False),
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
    assert [r.args for r in warnings] == [{"quotes_without_line_items": 1}]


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
    assert "3 of 3 listed quotes" in warnings[0].getMessage()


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
    docs = collect(getattr(api, snapshot)(http, BASE, LOG))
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
        error: HTTPError = DETAILS_UNAVAILABLE,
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
    ):
        body = await super().request(log, url, params)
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


@pytest.mark.parametrize("failures", [2, api.SERVER_ERROR_ATTEMPTS])
@pytest.mark.asyncio
async def test_server_errors_are_retried_then_fail(
    failures: int, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(api, "SERVER_ERROR_MAX_BACKOFF_SECONDS", 0)
    http = FlakyHTTP(partly_refused(0, 1, False).responses, failures, SERVER_ERROR)
    docs = collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    if failures == api.SERVER_ERROR_ATTEMPTS:
        with pytest.raises(HTTPError):
            await docs
    else:
        assert [q.details_available for q in await docs] == [True]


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
            (api.QUOTES_PATH, 0): page("quotes", rows[:2], 0, 50, True),
            (api.QUOTES_PATH, 50): page("quotes", rows[1:], 50, 50, False),
            **{(f"/api/v2/quote/{r['dealhub_quote_id']}", None): r for r in rows},
        }
    )
    docs = await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]
    assert [d.dealhub_quote_id for d in docs] == [r["dealhub_quote_id"] for r in rows]

    responses: dict[tuple[str, int | None], Any] = {}
    for offset in range(0, api.MAX_QUOTES_OFFSET + 1, 50):
        responses[(api.QUOTES_PATH, offset)] = page(
            "quotes", [quote_row(offset)], offset, 50, True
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


@pytest.mark.parametrize("rows, limit", [(1, 0), (1, -50), (0, 50)])
@pytest.mark.asyncio
async def test_quote_paging_that_cannot_advance_fails(rows: int, limit: int):
    http = FakeHTTP(
        {
            (api.QUOTES_PATH, 0): page(
                "quotes", [quote_row(i) for i in range(rows)], 0, limit, True
            )
        }
    )
    with pytest.raises(RuntimeError, match="paging can't advance"):
        await collect(api.snapshot_quotes(http, BASE, LOG))  # type: ignore[arg-type]


@pytest.mark.parametrize("rows, limit", [(1, 0), (0, 1000)])
@pytest.mark.asyncio
async def test_product_paging_that_cannot_advance_fails(rows: int, limit: int):
    http = FakeHTTP(
        {
            (api.VERSIONS_PATH, None): {
                "versions": [{"version_id": 2, "status": "ACTIVE"}]
            },
            ("/api/v1/version/2/products", 0): page(
                "products", [{"sku": "a"}] * rows, 0, limit, True
            ),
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
            ("/api/v1/version/2/products", 1000): page(
                "products", [{"sku": "b"}], 1000, 1000, False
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
        ):
            nonlocal in_flight
            if "/api/v2/quote/" not in url:
                return await super().request(log, url, params)
            assert not in_flight, "detail requests overlapped"
            in_flight += 1
            starts.append((time.monotonic(), str((params or {})["feature"])))
            await asyncio.sleep(0.001)
            in_flight -= 1
            return await super().request(log, url, params)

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
