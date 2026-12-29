import asyncio
import logging
from typing import Any

import pytest
from estuary_cdk.http import HTTPError

from source_amazon_selling_partner.client import (
    Operation,
    OperationLimit,
    Priority,
    SPAPIClient,
    TokenBucket,
)

from .fake_amazon import FakeAmazon
from .helpers import NOW, FakeTime

LOG = logging.getLogger("test")


# Guards that a new bucket lets one request through at once, then paces at the rate.
@pytest.mark.asyncio
async def test_bucket_starts_with_one_token_then_paces_at_rate():
    time = FakeTime()
    bucket = TokenBucket(OperationLimit(rate=0.5, burst=10), clock=time.clock, sleep=time.sleep)

    await bucket.acquire(Priority.INCREMENTAL)
    assert time.slept == []

    await bucket.acquire(Priority.INCREMENTAL)
    await bucket.acquire(Priority.INCREMENTAL)
    assert time.t == pytest.approx(4.0)


# Guards that an idle bucket refills to its burst size and no further.
@pytest.mark.asyncio
async def test_bucket_refills_up_to_burst_only():
    time = FakeTime()
    bucket = TokenBucket(OperationLimit(rate=1.0, burst=3), clock=time.clock, sleep=time.sleep)
    time.t = 1000.0

    for _ in range(3):
        await bucket.acquire(Priority.INCREMENTAL)
    assert time.slept == []
    await bucket.acquire(Priority.INCREMENTAL)
    assert time.slept == [pytest.approx(1.0)]


# Guards that backfill requests wait rather than spend the tokens kept for incremental ones.
@pytest.mark.asyncio
async def test_backfill_leaves_reserve_for_incremental():
    time = FakeTime()
    bucket = TokenBucket(OperationLimit(rate=1.0, burst=5), clock=time.clock, sleep=time.sleep)
    time.t = 1000.0  # full bucket: 5 tokens

    for _ in range(3):
        await bucket.acquire(Priority.BACKFILL)
    assert time.slept == []
    assert bucket.tokens == pytest.approx(2.0)

    # A fourth backfill request would dip into the reserve, so it waits...
    await bucket.acquire(Priority.BACKFILL)
    assert time.slept == [pytest.approx(1.0)]
    # ...while incremental requests may spend it.
    await bucket.acquire(Priority.INCREMENTAL)
    await bucket.acquire(Priority.INCREMENTAL)
    assert len(time.slept) == 1


# Guards that the client adopts the rate Amazon reports in x-amzn-RateLimit-Limit.
@pytest.mark.asyncio
async def test_client_adopts_reported_rate():
    fake = FakeAmazon(now=NOW, orders=[], rate_header="0.0167")
    time = FakeTime()
    client = SPAPIClient(http=fake, base_url="https://fake", clock=time.clock, sleep=time.sleep)  # type: ignore[arg-type]

    await client.get(LOG, Operation.GET_MARKETPLACE_PARTICIPATIONS, "/sellers/v1/marketplaceParticipations", {}, Priority.INCREMENTAL)
    assert client.bucket(Operation.GET_MARKETPLACE_PARTICIPATIONS).rate == pytest.approx(0.0167)


# Guards that an unparseable rate header keeps the default rate.
@pytest.mark.asyncio
async def test_client_ignores_garbled_rate_header():
    fake = FakeAmazon(now=NOW, orders=[], rate_header="fast")
    time = FakeTime()
    client = SPAPIClient(http=fake, base_url="https://fake", clock=time.clock, sleep=time.sleep)  # type: ignore[arg-type]

    await client.get(LOG, Operation.GET_MARKETPLACE_PARTICIPATIONS, "/sellers/v1/marketplaceParticipations", {}, Priority.INCREMENTAL)
    assert client.bucket(Operation.GET_MARKETPLACE_PARTICIPATIONS).rate == pytest.approx(0.016)


# Guards the report download timeout: no total limit, but connect and read limits.
@pytest.mark.asyncio
async def test_download_has_no_total_timeout(monkeypatch: pytest.MonkeyPatch):
    from unittest.mock import AsyncMock
    from math import isfinite

    fake = FakeAmazon(now=NOW, orders=[])
    client = SPAPIClient(http=fake, base_url="https://fake")  # type: ignore[arg-type]
    request = AsyncMock(return_value=({}, None))
    monkeypatch.setattr(fake, "request_stream", request)
    await client.download(LOG, "https://fake/report", "report")
    kwargs = request.call_args.kwargs
    assert kwargs["with_token"] is False
    timeout = kwargs["timeout"]
    assert timeout.total is None
    assert timeout.sock_connect == 60
    assert timeout.sock_read > 0 and isfinite(timeout.sock_read)


# Guards that listTransactions requests never overlap: a slow response read before a
# release would otherwise be stamped as newer than the released copy.
@pytest.mark.asyncio
@pytest.mark.parametrize("operation, most_at_once", [(Operation.LIST_TRANSACTIONS, 1), (Operation.GET_REPORT, 2)])
async def test_transaction_requests_are_sent_one_at_a_time(operation: Operation, most_at_once: int):
    in_flight: list[int] = [0, 0]  # now, and the most seen

    class SlowHttp:
        async def request_stream(self, *args: Any, **kwargs: Any):
            in_flight[0] += 1
            in_flight[1] = max(in_flight)
            for _ in range(5):
                await asyncio.sleep(0)
            in_flight[0] -= 1
            return {}, None

    time = FakeTime()
    client = SPAPIClient(http=SlowHttp(), base_url="https://fake", clock=time.clock, sleep=time.sleep)  # type: ignore[arg-type]
    await asyncio.gather(*(client.get(LOG, operation, "/", {}, Priority.INCREMENTAL) for _ in range(2)))
    assert in_flight == [0, most_at_once]


# Guards that a transaction request that keeps failing doesn't hold up the others.
@pytest.mark.asyncio
async def test_a_failing_transaction_request_lets_others_through():
    sent: list[str] = []

    class FailingHttp:
        async def request_stream(self, log: logging.Logger, url: str, should_retry: Any = None, **kwargs: Any):
            # The CDK would retry in here, without giving up the turn.
            assert should_retry(503, {}, b"", 1) is False
            sent.append(url[-1])
            if url.endswith("a") and len(sent) < 4:
                raise HTTPError("503", 503)
            return {}, None

    slept: list[tuple[float, bool]] = []

    async def sleep(seconds: float):
        slept.append((seconds, client._turns[Operation.LIST_TRANSACTIONS].locked()))  # pyright: ignore[reportPrivateUsage]
        await asyncio.sleep(0)

    client = SPAPIClient(http=FailingHttp(), base_url="https://fake", clock=lambda: 1000.0, sleep=sleep)  # type: ignore[arg-type]
    client.bucket(Operation.LIST_TRANSACTIONS).tokens = 5
    await asyncio.gather(*(client.get(LOG, Operation.LIST_TRANSACTIONS, path, {}, Priority.INCREMENTAL) for path in "ab"))
    assert sent == ["a", "b", "a", "a"]
    # Each wait happens with the turn given up.
    assert slept == [(1, False), (2, False)]


# Guards that a rejected transaction request fails at once instead of being retried.
@pytest.mark.asyncio
async def test_a_client_error_on_transactions_is_not_retried():
    class RejectingHttp:
        async def request_stream(self, *args: Any, **kwargs: Any):
            raise HTTPError("400", 400)

    time = FakeTime()
    client = SPAPIClient(http=RejectingHttp(), base_url="https://fake", clock=time.clock, sleep=time.sleep)  # type: ignore[arg-type]
    with pytest.raises(HTTPError):
        await client.get(LOG, Operation.LIST_TRANSACTIONS, "/", {}, Priority.INCREMENTAL)
    assert time.slept == []
