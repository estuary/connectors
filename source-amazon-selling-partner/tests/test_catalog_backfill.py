"""Backfills of catalog_items, run through the CDK as manual and scheduled ones are."""

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from source_amazon_selling_partner.models import CatalogItem
from source_amazon_selling_partner.reports import ReportColumnsMissing, ReportFailed

from .fake_amazon import FakeAmazon, FakeDocument, report
from .run_capture import RunCapture, Session

US = "ATVPDKIKX0DER"
CANADA = "A2EUQ1WTGCTBG2"
HEADER = "asin1\tseller-sku\tstatus\n"
# The first refresh, and a backfill later the same day.
FIRST = datetime(2026, 3, 1, 0, 5, tzinfo=UTC)
BACKFILL = FIRST + timedelta(hours=20)
MANUAL: dict[str, Any] = {"versions": {"catalog_items": 1}}


@pytest.fixture
def run_capture(monkeypatch: pytest.MonkeyPatch) -> RunCapture:
    return RunCapture(monkeypatch)


def listed(marketplaces: list[str], status: str) -> dict[str, str]:
    return {marketplace: f"{HEADER}a\tSKU-a\t{status}\n" for marketplace in marketplaces}


def seller(*marketplaces: str) -> FakeAmazon:
    """A seller with one ASIN, Active, in each marketplace."""
    return FakeAmazon(
        now=FIRST,
        orders=[],
        listings=listed(list(marketplaces), "Active"),
        catalog_items={m: [{"asin": "a", "summaries": [{"marketplaceId": m}]}] for m in marketplaces},
    )


def rows(session: Session) -> dict[str, tuple[str, datetime]]:
    """Each marketplace's listing status and refresh time."""
    return {
        document["marketplaceId"]: (document["listingStatus"], datetime.fromisoformat(document["refreshedAt"]))
        for document in session.documents("catalog_items")
    }


# Guards that a backfill reads listings as they are now, not from the refresh before it.
@pytest.mark.asyncio
@pytest.mark.parametrize("backfill", [
    MANUAL,
    {"schedule": "0 12 * * *"},
], ids=["manual", "scheduled"])
@pytest.mark.parametrize("since_refresh", [timedelta(hours=20), timedelta(hours=40)], ids=["same day", "next day"])
async def test_a_backfill_requests_a_new_report(run_capture: RunCapture, backfill: dict[str, Any], since_refresh: timedelta):
    fake = seller(US)
    first = await run_capture(fake, ["catalog_items"], FIRST, [US])
    assert rows(first) == {US: ("Active", FIRST)}

    fake.listings = listed([US], "Inactive")
    at = FIRST + since_refresh
    second = await run_capture(fake, ["catalog_items"], at, [US], first.state, **backfill)
    assert rows(second) == {US: ("Inactive", at)}
    _, request = fake.create_requests
    # Clear of Amazon's clock, and never the empty range a refresh asks for.
    assert datetime.fromisoformat(request["dataEndTime"]) <= at - timedelta(minutes=1)
    assert request["dataStartTime"] < request["dataEndTime"]


# Guards that a restart partway reads the report its own backfill asked for.
# The rows are dated from the start of the backfill, since the report is as old as that.
@pytest.mark.asyncio
@pytest.mark.parametrize("later", [timedelta(hours=5), timedelta(hours=24, minutes=5)])
async def test_a_restarted_backfill_reuses_its_own_report(run_capture: RunCapture, later: timedelta):
    fake = seller(US)
    first = await run_capture(fake, ["catalog_items"], FIRST, [US])
    fake.listings = listed([US], "Inactive")
    # Only the state saved before the backfill read anything survives.
    crashed = await run_capture(fake, ["catalog_items"], BACKFILL, [US], first.state, crash_after=1, **MANUAL)
    assert crashed.documents("catalog_items") == []
    assert len(fake.create_requests) == 2

    # Past midnight, so the daily refresh would by now ask for another report.
    restarted = await run_capture(fake, ["catalog_items"], BACKFILL + later, [US], crashed.state, **MANUAL)
    assert rows(restarted) == {US: ("Inactive", BACKFILL)}
    assert len(fake.create_requests) == 2


# Guards that a backfill Amazon cancels keeps the older listings, dated as old, with a warning.
@pytest.mark.asyncio
async def test_a_cancelled_backfill_uses_the_older_report(run_capture: RunCapture, caplog: pytest.LogCaptureFixture):
    fake = seller(US, CANADA)
    first = await run_capture(fake, ["catalog_items"], FIRST, [US, CANADA])

    # Canada's report is made; both of the US requests are cancelled.
    fake.listings = listed([US, CANADA], "Inactive")
    fake.lifecycles = [["DONE"], ["DONE"], ["CANCELLED"], ["CANCELLED"]]
    with caplog.at_level(logging.WARNING):
        second = await run_capture(fake, ["catalog_items"], BACKFILL, [US, CANADA], first.state, **MANUAL)
    assert rows(second) == {US: ("Active", FIRST), CANADA: ("Inactive", BACKFILL)}
    assert "an older one is used" in caplog.text

    # The next daily refresh catches up.
    later = BACKFILL + timedelta(days=1)
    third = await run_capture(fake, ["catalog_items"], later, [US, CANADA], second.state, **MANUAL)
    assert rows(third) == {US: ("Inactive", later), CANADA: ("Inactive", later)}


def past_report(fake: FakeAmazon, name: str, days: int, text: str | None, status: str = "DONE") -> None:
    """Adds a US listings report from `days` before FIRST. Without text, it has no document yet."""
    created = FIRST - timedelta(days=days)
    fake.reports.append(report(name, created, status=status, report_type=CatalogItem.REPORT_TYPE, marketplaces=[US]))
    if text is not None:
        fake.documents[f"doc-{name}"] = FakeDocument(text.encode())


TRANSLATED = "ASIN 1\tStatus\na\tActive\n"


# Guards that the newest report that can be read is used.
@pytest.mark.asyncio
async def test_the_newest_readable_older_report_is_used(run_capture: RunCapture):
    fake = seller(US)
    fake.default_lifecycle = ["CANCELLED"]
    past_report(fake, "oldest", 9, HEADER + "a\tSKU-a\tActive\n")
    past_report(fake, "older", 3, HEADER + "a\tSKU-a\tInactive\n")
    past_report(fake, "newest", 2, TRANSLATED)
    session = await run_capture(fake, ["catalog_items"], FIRST, [US])
    assert rows(session) == {US: ("Inactive", FIRST - timedelta(days=3))}


# Guards that a report Amazon is still making, a likely reason for it to cancel the backfill's,
# is waited for rather than passed over for an older one, or for none.
@pytest.mark.asyncio
@pytest.mark.parametrize("has_older", [True, False])
@pytest.mark.parametrize("status", ["IN_QUEUE", "IN_PROGRESS"])
async def test_an_unfinished_report_is_waited_for(run_capture: RunCapture, status: str, has_older: bool):
    fake = seller(US)
    if has_older:
        past_report(fake, "older", 60, HEADER + "a\tSKU-a\tInactive\n")
    fake.lifecycles = [[status, status, "DONE"], ["CANCELLED"], ["CANCELLED"]]
    # The first refresh stopped after asking for its report, and is then backfilled.
    first = await run_capture(fake, ["catalog_items"], FIRST, [US], crash_after=1)
    fake.reports[-1]["processingStatus"] = status
    fake._statuses_left["requested-1"] = [status, "DONE"]  # pyright: ignore[reportPrivateUsage]
    at = FIRST + timedelta(minutes=10)
    second = await run_capture(fake, ["catalog_items"], at, [US], first.state, **MANUAL)
    assert rows(second) == {US: ("Active", FIRST)}


# Guards that when an unfinished report comes to nothing, the next older one is used.
@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["CANCELLED", "FATAL"])
async def test_an_unfinished_report_that_fails_is_passed_over(run_capture: RunCapture, ending: str):
    fake = seller(US)
    fake.default_lifecycle = ["CANCELLED"]
    past_report(fake, "older", 3, HEADER + "a\tSKU-a\tInactive\n")
    past_report(fake, "unfinished", 1, None, status="IN_PROGRESS")
    fake._statuses_left["unfinished"] = [ending]  # pyright: ignore[reportPrivateUsage]
    session = await run_capture(fake, ["catalog_items"], FIRST, [US])
    assert rows(session) == {US: ("Inactive", FIRST - timedelta(days=3))}


# Guards that reports which exist but give no listings fail the backfill, since finishing empty would be wrong.
@pytest.mark.asyncio
@pytest.mark.parametrize("unusable", ["translated", "fatal"])
async def test_only_unusable_older_reports_fail(run_capture: RunCapture, unusable: str):
    fake = seller(US)
    fake.default_lifecycle = ["CANCELLED"]
    if unusable == "translated":
        past_report(fake, "older", 2, TRANSLATED)
    else:
        past_report(fake, "older", 1, None, status="IN_PROGRESS")
        fake._statuses_left["older"] = ["FATAL"]  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(ReportColumnsMissing if unusable == "translated" else ReportFailed):
        await run_capture(fake, ["catalog_items"], FIRST, [US])


# Guards that a restart remembers Amazon aborted a report, whether the backfill's own or an earlier one.
@pytest.mark.asyncio
@pytest.mark.parametrize("own", [True, False], ids=["own report", "earlier report"])
async def test_a_restart_after_an_aborted_report_still_fails(run_capture: RunCapture, own: bool):
    fake = seller(US)
    fake.default_lifecycle = ["CANCELLED"]
    if own:
        fake.lifecycles = [["IN_PROGRESS", "FATAL"]]
    else:
        past_report(fake, "earlier", 1, None, status="IN_PROGRESS")
        fake._statuses_left["earlier"] = ["FATAL"]  # pyright: ignore[reportPrivateUsage]
    for restarts in range(3):
        with pytest.raises(ReportFailed):
            await run_capture(fake, ["catalog_items"], FIRST + restarts * timedelta(minutes=10), [US])


# Guards that a report aborted long ago doesn't keep an empty marketplace from finishing.
@pytest.mark.asyncio
async def test_a_long_aborted_report_is_ignored(run_capture: RunCapture):
    fake = seller(US)
    fake.default_lifecycle = ["CANCELLED"]
    past_report(fake, "aborted", 3, None, status="FATAL")
    assert rows(await run_capture(fake, ["catalog_items"], FIRST, [US])) == {}


# Guards that a report that never finishes, or has no document, doesn't block a good older one.
@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["IN_PROGRESS", "DONE"], ids=["stuck", "no document"])
async def test_a_good_older_report_is_used_past_a_bad_one(run_capture: RunCapture, status: str):
    fake = seller(US)
    fake.default_lifecycle = ["CANCELLED"]
    past_report(fake, "good", 2, HEADER + "a\tSKU-a\tInactive\n")
    past_report(fake, "bad", 1, None, status=status)
    fake.reports[-1].pop("reportDocumentId")
    session = await run_capture(fake, ["catalog_items"], FIRST, [US])
    assert rows(session) == {US: ("Inactive", FIRST - timedelta(days=2))}


# Guards that an unfinished report Amazon lists without its range is still waited for.
@pytest.mark.asyncio
async def test_an_unfinished_report_without_a_range_is_waited_for(run_capture: RunCapture):
    fake = seller(US)
    fake.default_lifecycle = ["CANCELLED"]
    past_report(fake, "unfinished", 1, HEADER + "a\tSKU-a\tInactive\n", status="IN_PROGRESS")
    for bound in ("dataStartTime", "dataEndTime"):
        fake.reports[-1].pop(bound)
    fake._statuses_left["unfinished"] = ["IN_PROGRESS", "DONE"]  # pyright: ignore[reportPrivateUsage]
    fake.listings = listed([US], "Inactive")
    session = await run_capture(fake, ["catalog_items"], FIRST, [US])
    assert rows(session) == {US: ("Inactive", FIRST - timedelta(days=1))}


# Guards that a daily refresh Amazon cancels still ends with nothing captured: what it captured before stays.
@pytest.mark.asyncio
async def test_a_cancelled_refresh_does_not_use_an_older_report(run_capture: RunCapture):
    fake = seller(US)
    first = await run_capture(fake, ["catalog_items"], FIRST, [US])
    fake.default_lifecycle = ["CANCELLED"]
    later = FIRST + timedelta(days=1)
    second = await run_capture(fake, ["catalog_items"], later, [US], first.state)
    assert rows(second) == {}
    assert datetime.fromisoformat(second.stream("catalog_items")["inc"]["cursor"]) == later


# Guards that a marketplace with no listings, and no report to fall back on, finishes empty.
# Another marketplace's report is not taken for its own.
@pytest.mark.asyncio
async def test_a_marketplace_with_no_listings_finishes_empty(run_capture: RunCapture, caplog: pytest.LogCaptureFixture):
    # The US report lists an ASIN in Canada's catalog too, so using it for Canada would show.
    fake = seller(US, CANADA)
    fake.listings.pop(CANADA)
    fake.lifecycles = [["DONE"], ["CANCELLED"], ["CANCELLED"]]
    with caplog.at_level(logging.WARNING):
        session = await run_capture(fake, ["catalog_items"], FIRST, [US, CANADA])
    assert rows(session) == {US: ("Active", FIRST)}
    assert datetime.fromisoformat(session.stream("catalog_items")["inc"]["cursor"]) == FIRST
    assert "taken to have no data" in caplog.text


# Guards that a marketplace added to a running capture is picked up at the next refresh.
@pytest.mark.asyncio
async def test_an_added_marketplace_is_read_at_the_next_refresh(run_capture: RunCapture):
    fake = seller(US, CANADA)
    first = await run_capture(fake, ["catalog_items"], FIRST, [US])
    assert set(rows(first)) == {US}
    later = FIRST + timedelta(days=1)
    second = await run_capture(fake, ["catalog_items"], later, [US, CANADA], first.state)
    assert rows(second) == {US: ("Active", later), CANADA: ("Active", later)}
