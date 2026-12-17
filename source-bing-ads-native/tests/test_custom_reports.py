"""Offline tests for custom reports: their config, keys, retention and rows."""

import json
import logging
from datetime import UTC, date, datetime, timedelta
from typing import Any, AsyncGenerator, cast

import pytest
from pydantic import ValidationError as PydanticValidationError
from estuary_cdk.flow import ValidationError
from source_bing_ads_native.api import AccountDirectory
from estuary_cdk.http import HTTPError
from source_bing_ads_native.custom_reports import (
    REQUIRED_COLUMNS,
    RETENTION,
    backfill_errors,
    custom_report_definitions,
    last_custom_reports,
    reports_to_check,
    retention,
)
from source_bing_ads_native.errors import ReportRequestRejected
from source_bing_ads_native.http import BingAdsHTTPMixin
from source_bing_ads_native.models import (
    CustomReport,
    EndpointConfig,
    ReportAggregation,
    ReportType,
)
from source_bing_ads_native.report_columns import ATTRIBUTE_COLUMNS, STATISTIC_COLUMNS
from source_bing_ads_native.reports import (
    GRAIN_COLUMNS,
    fetch_report_rows,
    report_request_rejection,
)
from source_bing_ads_native.builtin_reports import REPORTS
from estuary_cdk.capture import request
from estuary_cdk.capture.common import ResourceConfig, ResourceState
from estuary_cdk.flow import CaptureBinding
import source_bing_ads_native
from source_bing_ads_native.resources import (
    _warn_if_start_is_past_retention,  # pyright: ignore[reportPrivateUsage]
    report_resources,
    validate_custom_reports,
)

from .test_reports import CONTEXT, LOG, ReportStub, report_session, zipped_csv


def _report(**overrides: Any) -> CustomReport:
    return CustomReport.model_validate(
        {
            "name": "geo",
            "report_type": "GeographicPerformance",
            "columns": ["CampaignId", "Country", "Impressions", "Clicks"],
            **overrides,
        }
    )


def _stored(**overrides: Any) -> dict[str, Any]:
    """A custom report as an earlier publication stored it. Written out, not
    made with `CustomReport`, so that a change to how the model writes a
    report can't hide a stored config that no longer parses."""
    return {
        "name": "geo",
        "report_type": "GeographicPerformance",
        "columns": ["CampaignId", "Country", "Impressions", "Clicks"],
        **overrides,
    }


def _definition(**overrides: Any):
    [definition] = custom_report_definitions([_report(**overrides)])
    return definition


def _config(reports: list[dict[str, Any]]) -> EndpointConfig:
    return EndpointConfig.model_validate(
        {
            "credentials": {
                "credentials_title": "OAuth Credentials",
                "client_id": "id",
                "client_secret": "secret",
                "refresh_token": "stored",
                "developer_token": "token",
                "access_token": "stored",
                "access_token_expires_at": (datetime.now(tz=UTC) + timedelta(hours=1)).isoformat(),
            },
            "reports": reports,
        }
    )


def test_a_custom_report_becomes_a_prefixed_stream_with_its_request():
    definition = _definition(aggregation="Weekly")

    assert definition.name == "custom_report_geo"
    assert definition.request_type == "GeographicPerformanceReportRequest"
    assert definition.aggregation == "Weekly"
    # Without TimePeriod, Microsoft returns a summary and ignores the aggregation.
    assert definition.columns == ("TimePeriod", "CampaignId", "Country", "Impressions", "Clicks")
    assert definition.key() == ["/AccountId", "/TimePeriod", "/CampaignId", "/Country"]


def test_the_time_period_column_is_not_requested_twice():
    definition = _definition(columns=["TimePeriod", "AccountId", "Clicks"])

    assert definition.columns == ("TimePeriod", "AccountId", "Clicks")
    assert definition.key() == ["/AccountId", "/TimePeriod"]


def test_the_key_does_not_depend_on_the_column_order():
    forward = _definition(columns=["Country", "CampaignId", "State", "Clicks"])
    backward = _definition(columns=["Clicks", "State", "CampaignId", "Country"])

    assert forward.key() == backward.key() == [
        "/AccountId", "/TimePeriod", "/CampaignId", "/Country", "/State",
    ]


@pytest.mark.parametrize(
    "report_type, columns, grain",
    [
        # A name is left out of the key when its ID separates the rows.
        ("CampaignPerformance", ["CampaignId", "CampaignName", "CampaignStatus", "Clicks"], ["CampaignId"]),
        # A setting is left out only when the column that owns it is requested.
        ("AdGroupPerformance", ["AdGroupId", "Status", "Clicks"], ["AdGroupId"]),
        ("AdGroupPerformance", ["CampaignId", "Status", "Clicks"], ["CampaignId", "Status"]),
        ("AudiencePerformance", ["AudienceId", "AssociationId", "BidAdjustment", "AssociationStatus", "Clicks"], ["AssociationId", "AudienceId"]),
        ("AudiencePerformance", ["AudienceId", "BidAdjustment", "Clicks"], ["AudienceId", "BidAdjustment"]),
        ("BidStrategy", ["BidStrategyType", "PortfolioBidStrategyName", "TargetCPA", "Clicks"], ["BidStrategyType", "PortfolioBidStrategyName"]),
        # The campaign report has Goal but no GoalId, so the name is the key.
        ("CampaignPerformance", ["CampaignId", "Goal", "Conversions"], ["CampaignId", "Goal"]),
        ("ShareOfVoice", ["KeywordId", "QualityScore", "CurrentMaxCpc", "ImpressionSharePercent"], ["KeywordId"]),
        # Account attributes never need AccountId in the columns.
        ("CampaignPerformance", ["AccountName", "CurrencyCode", "CampaignId", "Clicks"], ["CampaignId"]),
        # QualityScore is the keyword's in a keyword report.
        ("KeywordPerformance", ["KeywordId", "Keyword", "QualityScore", "Clicks"], ["KeywordId"]),
        ("KeywordPerformance", ["AdGroupId", "QualityScore", "Clicks"], ["AdGroupId", "QualityScore"]),
        # A search query row is not about one entity, so the URL stays.
        ("SearchQueryPerformance", ["SearchQuery", "DestinationUrl", "Clicks"], ["DestinationUrl", "SearchQuery"]),
        ("GoalsAndFunnels", ["GoalId", "Goal", "GoalType", "Conversions"], ["GoalId"]),
        ("AccountPerformance", ["DeviceType", "Network", "Impressions"], ["DeviceType", "Network"]),
    ],
)
def test_the_key_is_every_attribute_that_no_requested_id_describes(
    report_type: str, columns: list[str], grain: list[str]
):
    definition = _definition(report_type=report_type, columns=columns)

    assert definition.grain_columns() == grain


def test_statistics_are_never_in_the_key():
    definition = _definition(columns=["CampaignId", "Impressions", "Ctr", "Spend", "ImpressionSharePercent"])

    assert definition.key() == ["/AccountId", "/TimePeriod", "/CampaignId"]


def test_a_custom_report_with_a_built_in_reports_columns_has_the_same_key():
    # The two ways to choose key columns must agree where they overlap.
    for built_in in REPORTS:
        if built_in.time_column != "TimePeriod":
            continue
        definition = _definition(
            report_type=built_in.request_type.removesuffix("ReportRequest"),
            columns=list(built_in.columns),
        )
        assert definition.key() == built_in.key(), built_in.name
        assert set(definition.grain_columns()) <= GRAIN_COLUMNS


def test_every_mistake_in_every_report_is_reported_at_once():
    with pytest.raises(ValidationError) as raised:
        custom_report_definitions(
            [
                _report(name="a", columns=["CampaignId", "Clicks", "Clicks", "NotAColumn"]),
                _report(name="a", columns=["CampaignId", "Country"]),
                _report(name="fine"),
            ]
        )

    errors = "\n".join(raised.value.errors)
    assert "names must be unique" in errors and ": a." in errors
    assert "more than one time: Clicks" in errors
    assert "does not know these columns: NotAColumn" in errors
    assert "no performance statistic column" in errors
    assert "fine" not in errors


@pytest.mark.parametrize(
    "overrides",
    [
        {"name": "Geo"},
        {"name": "1geo"},
        {"name": "geo report"},
        {"columns": []},
        {"columns": ["Campaign Id"]},
        {"report_type": "BudgetSummary"},
        {"aggregation": "Summary"},
    ],
)
def test_the_config_schema_rejects_malformed_reports(overrides: dict[str, Any]):
    with pytest.raises(PydanticValidationError):
        _report(**overrides)


@pytest.mark.parametrize(
    "report_type, aggregation, expected",
    [
        (ReportType.CAMPAIGN_PERFORMANCE, ReportAggregation.DAILY, (36, None)),
        (ReportType.CAMPAIGN_PERFORMANCE, ReportAggregation.HOURLY, (6, None)),
        (ReportType.SEARCH_QUERY_PERFORMANCE, ReportAggregation.HOURLY, (1, None)),
        (ReportType.SEARCH_QUERY_PERFORMANCE, ReportAggregation.MONTHLY, (36, None)),
        (ReportType.GEOGRAPHIC_PERFORMANCE, ReportAggregation.HOURLY, (6, 14)),
        (ReportType.GEOGRAPHIC_PERFORMANCE, ReportAggregation.WEEKLY, (36, None)),
        (ReportType.SHARE_OF_VOICE, ReportAggregation.DAILY, (6, None)),
        (ReportType.SHARE_OF_VOICE, ReportAggregation.HOURLY, (6, None)),
        (ReportType.ASSET_PERFORMANCE, ReportAggregation.DAILY, (36, 30)),
    ],
)
def test_retention_follows_microsofts_table(
    report_type: ReportType, aggregation: ReportAggregation, expected: tuple[int, int | None]
):
    assert retention(report_type, aggregation) == expected


def test_a_blank_key_cell_is_kept_as_an_empty_string():
    definition = _definition(columns=["CampaignId", "Country", "City", "Impressions", "Clicks"])
    row = definition.row_model().model_validate(
        {"AccountId": "1", "TimePeriod": "2026-10-01", "CampaignId": "10", "Country": "Canada",
         "City": "", "Impressions": "5", "Clicks": ""}
    )

    # A null key is not allowed in a collection. A blank statistic is null.
    assert row.City == "" and row.Clicks is None  # type: ignore[attr-defined]


def test_a_key_column_missing_from_the_download_fails():
    definition = _definition()

    with pytest.raises(PydanticValidationError):
        definition.row_model().model_validate(
            {"AccountId": "1", "TimePeriod": "2026-10-01", "CampaignId": "10", "Clicks": "1"}
        )


def test_rows_get_the_account_id_when_the_report_cannot_request_it():
    # The product dimension report has no AccountId column.
    definition = _definition(
        report_type="ProductDimensionPerformance", columns=["CampaignId", "Brand", "Clicks"]
    )
    row = {"TimePeriod": "2026-10-01", "CampaignId": "10", "Brand": "Contoso", "Clicks": "1"}

    # One model serves every account: the ID comes from the validation context.
    model = definition.row_model()
    assert model.model_validate(row, context="7").AccountId == "7"
    assert model.model_validate(row, context="8").AccountId == "8"
    # A requested AccountId must come from Microsoft.
    requested = _definition(columns=["AccountId", "CampaignId", "Country", "Clicks"])
    with pytest.raises(PydanticValidationError):
        requested.row_model().model_validate({**row, "Country": "Canada"}, context="7")


class DuplicateRowsStub(ReportStub):
    """Serves the same rows whatever range is requested."""

    def __init__(self, rows: list[dict[str, str]]):
        super().__init__()
        self.rows = rows

    async def request_stream(self, log: Any, url: str, with_token: bool = True, **kwargs: Any):
        payload = zipped_csv(self.rows)

        async def body() -> AsyncGenerator[bytes, None]:
            yield payload

        return {}, body


@pytest.mark.asyncio
async def test_rows_that_share_a_key_are_warned_about(caplog: pytest.LogCaptureFixture):
    definition = _definition(columns=["CampaignId", "Clicks"])
    row = {"AccountId": "1", "TimePeriod": "2026-10-01", "CampaignId": "10", "Clicks": "1"}
    stub = DuplicateRowsStub([row, {**row, "Clicks": "2"}, {**row, "CampaignId": "11"}])

    with caplog.at_level(logging.WARNING):
        rows = [
            r
            async for r in fetch_report_rows(
                LOG, report_session(stub), CONTEXT, definition, definition.row_model(),
                date(2026, 10, 1), date(2026, 10, 1),
            )
        ]

    # Every row is still emitted. The warning is how a key that is too
    # coarse gets noticed.
    assert len(rows) == 3
    [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert "share a key" in warning.getMessage()


@pytest.mark.asyncio
async def test_downloaded_rows_get_the_account_they_were_requested_for():
    definition = _definition(
        report_type="ProductDimensionPerformance", columns=["CampaignId", "Brand", "Clicks"]
    )
    stub = DuplicateRowsStub(
        [{"TimePeriod": "2026-10-01", "CampaignId": "10", "Brand": "Contoso", "Clicks": "1"}]
    )

    [row] = [
        r
        async for r in fetch_report_rows(
            LOG, report_session(stub), CONTEXT, definition, definition.row_model(),
            date(2026, 10, 1), date(2026, 10, 1),
        )
    ]

    assert row.AccountId == CONTEXT.id


def test_custom_reports_are_streams_after_the_built_in_ones():
    config = _config(
        [
            {"name": "geo_weekly", "report_type": "GeographicPerformance", "aggregation": "Weekly",
             "columns": ["CampaignId", "Country", "Clicks"]},
            {"name": "campaign_hourly", "report_type": "CampaignPerformance", "aggregation": "Hourly",
             "columns": ["CampaignId", "Clicks"]},
        ]
    )
    http = cast(BingAdsHTTPMixin, None)
    resources = report_resources(AccountDirectory(http, False, []), http, config)

    assert [r.name for r in resources] == [
        *(r.name for r in REPORTS), "custom_report_geo_weekly", "custom_report_campaign_hourly",
    ]
    weekly, hourly = resources[-2:]
    assert weekly.key == ["/AccountId", "/TimePeriod", "/CampaignId", "/Country"]
    # A weekly report runs one time a day by default; an hourly one every hour.
    assert weekly.initial_config.interval == timedelta(hours=24)
    assert hourly.initial_config.interval == timedelta(hours=1)


def test_a_config_saved_before_custom_reports_parses():
    # Configs published before custom reports have no `reports` key.
    config = _config([]).model_dump(mode="json")
    del config["reports"]

    assert EndpointConfig.model_validate(config).reports == []
    assert last_custom_reports(LOG, config) == {}


def test_a_config_without_custom_reports_has_only_the_built_in_reports():
    http = cast(BingAdsHTTPMixin, None)
    resources = report_resources(AccountDirectory(http, False, []), http, _config([]))

    assert [r.name for r in resources] == [r.name for r in REPORTS]


def _fault(code: int, error_code: str, details: str | None = None) -> HTTPError:
    body = {"OperationErrors": [{"Code": code, "ErrorCode": error_code, "Message": "m", "Details": details}]}
    return HTTPError("rejected", 400, json.dumps(body).encode())


class RejectingStub(ReportStub):
    """Fails every submit with the given error."""

    def __init__(self, error: Exception):
        super().__init__()
        self.error = error

    async def request(
        self,
        log: Any,
        url: str,
        method: str = "GET",
        json: Any = None,
        headers: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> bytes:
        raise self.error


YESTERDAY = date(2026, 10, 1)


@pytest.mark.asyncio
async def test_an_accepted_request_is_submitted_for_one_day_and_not_polled():
    stub = ReportStub()

    reason = await report_request_rejection(LOG, report_session(stub), CONTEXT, _definition(), YESTERDAY)

    assert reason is None
    [request] = stub.submitted
    time = request["ReportRequest"]["Time"]
    assert time["CustomDateRangeStart"] == time["CustomDateRangeEnd"] == {"Day": 1, "Month": 10, "Year": 2026}
    assert stub.downloads == []


@pytest.mark.asyncio
async def test_a_column_of_another_report_type_is_named():
    # Position 2 of the requested columns: TimePeriod, CampaignId, Country, ...
    stub = RejectingStub(_fault(100, "NullRequest", "Invalid JSON at line 0 position 9. Path: $.Columns[2]"))

    reason = await report_request_rejection(LOG, report_session(stub), CONTEXT, _definition(), YESTERDAY)

    assert reason == (
        "the GeographicPerformance report type has no column named Country. "
        "Remove it from the report's columns"
    )


@pytest.mark.asyncio
async def test_a_column_rejected_at_run_time_is_named():
    definition = _definition()
    stub = RejectingStub(_fault(100, "NullRequest", "Invalid JSON at line 0 position 9. Path: $.Columns[2]"))

    with pytest.raises(ReportRequestRejected, match="has no column named Country. Remove it"):
        async for _ in fetch_report_rows(
            LOG, report_session(stub), CONTEXT, definition, definition.row_model(),
            date(2026, 10, 1), date(2026, 10, 1),
        ):
            pass


@pytest.mark.parametrize(
    "error",
    [
        _fault(105, "InvalidCredentials"),
        _fault(100, "NullRequest", "Invalid JSON at line 0 position 9. Path: $.Scope"),
        HTTPError("bad gateway", 502, b"<html>"),
    ],
)
@pytest.mark.asyncio
async def test_a_run_time_failure_that_is_not_about_the_request_is_raised_as_is(error: HTTPError):
    definition = _definition()

    with pytest.raises(HTTPError):
        async for _ in fetch_report_rows(
            LOG, report_session(RejectingStub(error)), CONTEXT, definition, definition.row_model(),
            date(2026, 10, 1), date(2026, 10, 1),
        ):
            pass


@pytest.mark.asyncio
async def test_a_reporting_fault_is_quoted():
    stub = RejectingStub(_fault(2064, "RestrictedColumnCombinations"))

    reason = await report_request_rejection(LOG, report_session(stub), CONTEXT, _definition(), YESTERDAY)

    assert reason is not None and "2064 RestrictedColumnCombinations" in reason


@pytest.mark.parametrize(
    "error",
    [
        _fault(105, "InvalidCredentials"),
        # A parse failure that is not about a column says nothing about the report.
        _fault(100, "NullRequest", "Invalid JSON at line 0 position 9. Path: $.Scope"),
        HTTPError("bad gateway", 502, b"<html>"),
    ],
)
@pytest.mark.asyncio
async def test_a_failure_that_is_not_about_the_request_is_raised(error: HTTPError):
    with pytest.raises(HTTPError):
        await report_request_rejection(LOG, report_session(RejectingStub(error)), CONTEXT, _definition(), YESTERDAY)


def test_only_new_changed_or_newly_enabled_reports_are_checked():
    same = _report(name="same")
    reordered = _report(name="reordered", columns=["Clicks", "Impressions", "Country", "CampaignId"])
    changed = _report(name="changed", columns=["CampaignId", "Country", "Clicks"])
    reports = [same, reordered, changed, _report(name="new"), _report(name="enabled"), _report(name="disabled")]
    last = last_custom_reports(
        LOG,
        {"reports": [_stored(name=n) for n in ("same", "reordered", "changed", "enabled")]},
    )
    enabled = {f"custom_report_{n}": 0 for n in ("same", "reordered", "changed", "new", "enabled")}
    last_enabled = {f"custom_report_{n}": 0 for n in ("same", "reordered", "changed")}

    checked = reports_to_check(reports, last, enabled, last_enabled)

    assert [r.name for r in checked] == ["changed", "new", "enabled"]


def test_every_report_of_a_first_publication_is_checked():
    reports = [_report(name="a"), _report(name="b")]

    checked = reports_to_check(reports, last_custom_reports(LOG, None), {"custom_report_a": 0, "custom_report_b": 0}, {})

    assert checked == reports


def test_a_last_report_that_no_longer_parses_counts_as_new():
    assert last_custom_reports(LOG, {"reports": [{"name": "old", "columns": []}, "junk"]}) == {}


@pytest.mark.parametrize(
    "change, needs_backfill",
    [
        ({"report_type": "UserLocationPerformance"}, True),
        ({"aggregation": "Weekly"}, True),
        ({"columns": ["CampaignId", "Country", "State", "Clicks"]}, True),
        # A new statistic, or a name beside its ID, leaves the key as it was.
        ({"columns": ["CampaignId", "Country", "Impressions", "Clicks", "Spend"]}, False),
        ({"columns": ["CampaignId", "CampaignName", "Country", "Impressions", "Clicks"]}, False),
    ],
)
def test_a_change_to_what_a_row_means_needs_a_backfill(change: dict[str, Any], needs_backfill: bool):
    last = last_custom_reports(LOG, {"reports": [_stored()]})
    reports = [_report(**change)]
    stream = "custom_report_geo"

    errors = backfill_errors(reports, last, {stream: 3}, {stream: 3})

    assert bool(errors) == needs_backfill
    assert all("Reset the collection of the custom_report_geo binding" in e for e in errors)
    # Raising the backfill counter, or a disabled binding, satisfies it.
    assert backfill_errors(reports, last, {stream: 4}, {stream: 3}) == []
    assert backfill_errors(reports, last, {}, {stream: 3}) == []
    assert backfill_errors(reports, last, {stream: 0}, {}) == []


@pytest.mark.asyncio
async def test_an_unchanged_config_is_validated_without_a_request():
    report = {"name": "geo", "report_type": "GeographicPerformance", "columns": ["CampaignId", "Country", "Clicks"]}
    config = _config([report])
    last_config = {"reports": [report]}
    stream = {"custom_report_geo": 0}

    # No session is given, so any request would fail.
    await validate_custom_reports(LOG, cast(BingAdsHTTPMixin, None), config, [CONTEXT], stream, last_config, stream)


@pytest.mark.asyncio
async def test_validation_reports_the_backfill_and_microsofts_answer_together():
    report = {"name": "geo", "report_type": "GeographicPerformance", "columns": ["CampaignId", "Country", "Clicks"]}
    broken = {"name": "broken", "report_type": "CampaignPerformance", "columns": ["CampaignId"]}
    config = _config([{**report, "aggregation": "Monthly"}, broken])
    stream = {"custom_report_geo": 0, "custom_report_broken": 0}
    stub = RejectingStub(_fault(2064, "RestrictedColumnCombinations"))

    with pytest.raises(ValidationError) as raised:
        await validate_custom_reports(
            LOG, cast(BingAdsHTTPMixin, stub), config, [CONTEXT], stream, {"reports": [report]}, stream
        )

    malformed, backfill, rejected = raised.value.errors
    assert malformed.startswith("Custom report broken: it has no performance statistic column")
    assert "Reset the collection of the custom_report_geo binding" in backfill
    assert rejected.startswith("Custom report geo: Microsoft rejected its request: 2064")


@pytest.mark.asyncio
async def test_validation_passes_a_report_that_microsoft_accepts():
    config = _config(
        [{"name": "geo", "report_type": "GeographicPerformance", "columns": ["CampaignId", "Country", "Clicks"]}]
    )
    stub = ReportStub()

    await validate_custom_reports(
        LOG, cast(BingAdsHTTPMixin, stub), config, [CONTEXT], {"custom_report_geo": 0}, None, {}
    )

    assert len(stub.submitted) == 1


def test_the_id_column_of_a_name_or_status_is_added_and_keyed():
    definition = _definition(
        report_type="KeywordPerformance", columns=["Keyword", "KeywordStatus", "CampaignName", "Clicks"]
    )

    assert definition.columns == (
        "TimePeriod", "Keyword", "KeywordStatus", "CampaignName", "Clicks", "CampaignId", "KeywordId",
    )
    assert definition.key() == ["/AccountId", "/TimePeriod", "/CampaignId", "/KeywordId"]


def test_no_id_column_is_added_where_the_report_type_has_none():
    # The campaign report has Goal but no GoalId.
    definition = _definition(report_type="CampaignPerformance", columns=["CampaignId", "Goal", "Conversions"])

    assert definition.columns == ("TimePeriod", "CampaignId", "Goal", "Conversions")
    assert definition.key() == ["/AccountId", "/TimePeriod", "/CampaignId", "/Goal"]


@pytest.mark.asyncio
async def test_validate_passes_the_backfill_counters_and_the_last_config(monkeypatch: pytest.MonkeyPatch):
    report = {"name": "geo", "report_type": "GeographicPerformance", "columns": ["CampaignId", "Country", "Clicks"]}
    config = _config([report]).model_dump(mode="json")
    binding = {"resourceConfig": {"name": "custom_report_geo", "interval": "PT1H"}}
    collections = [{"name": "acmeCo/geo", "key": ["/AccountId"], "writeSchema": {}}]
    validate = request.Validate[EndpointConfig, ResourceConfig].model_validate(
        {
            "name": "acmeCo/capture",
            "connectorType": "IMAGE",
            "config": config,
            "bindings": [{**binding, "backfill": 2}],
            "linkedCollections": collections,
            "lastCapture": {
                "name": "acmeCo/capture",
                "connectorType": "IMAGE",
                "config": {"config": config},
                "bindings": [{**binding, "backfill": 1}],
                "linkedCollections": collections,
            },
        }
    )
    seen: list[Any] = []

    async def credentials(log: Any, http: Any, config: Any):
        return [CONTEXT]

    async def custom_reports(log: Any, http: Any, config: Any, *args: Any):
        seen.extend(args)

    monkeypatch.setattr(source_bing_ads_native, "validate_credentials", credentials)
    monkeypatch.setattr(source_bing_ads_native, "validate_custom_reports", custom_reports)

    await source_bing_ads_native.Connector().validate(LOG, validate)

    assert seen == [[CONTEXT], {"custom_report_geo": 2}, {**config, "reports": [report | {"aggregation": "Daily"}]}, {"custom_report_geo": 1}]


def test_a_start_date_past_retention_is_warned_about_until_the_backfill_is_done(caplog: pytest.LogCaptureFixture):
    # Microsoft keeps 14 days of hourly geographic data.
    definition = _definition(aggregation="Hourly")
    start_date = datetime.now(tz=UTC) - timedelta(days=30)
    binding = cast(CaptureBinding[ResourceConfig], type("Binding", (), {"stateKey": "custom_report_geo"})())
    task = cast(Any, type("Task", (), {"log": LOG})())
    pending = ResourceState(
        inc={}, backfill={"1": ResourceState.Backfill(cutoff=datetime.now(tz=UTC), next_page=None)}
    )
    done = ResourceState(inc={}, backfill={"1": None})

    with caplog.at_level(logging.WARNING):
        _warn_if_start_is_past_retention(definition, start_date, binding, done, task)
        assert caplog.records == []
        _warn_if_start_is_past_retention(definition, start_date, binding, pending, task)

    [warning] = caplog.records
    assert "starts later" in warning.getMessage()


def test_the_columns_microsoft_requires_are_named_when_missing():
    with pytest.raises(ValidationError) as raised:
        custom_report_definitions(
            [_report(report_type="AdExtensionByKeyword", columns=["CampaignId", "Keyword", "Clicks"])]
        )

    [error] = raised.value.errors
    assert "Microsoft requires these columns for a AdExtensionByKeyword report" in error
    assert error.endswith("it does not list them: AdExtensionType.")


def test_a_task_that_opens_does_not_check_the_required_columns():
    # A release that adds a required column must not stop a running task.
    # Discover and validate still refuse the report.
    config = _config(
        [{"name": "ext", "report_type": "AdExtensionByKeyword", "columns": ["CampaignId", "Keyword", "Clicks"]}]
    )
    http = cast(BingAdsHTTPMixin, None)
    directory = AccountDirectory(http, False, [])

    with pytest.raises(ValidationError):
        report_resources(directory, http, config)
    resources = report_resources(directory, http, config, opening=True)

    assert resources[-1].name == "custom_report_ext"


def test_an_id_column_the_connector_adds_counts_as_requested():
    definition = _definition(report_type="AudiencePerformance", columns=["AudienceName", "Clicks"])

    assert "AudienceId" in definition.columns


def test_required_columns_are_columns_the_connector_knows():
    for report_type, columns in REQUIRED_COLUMNS.items():
        unknown = [c for c in columns if c not in ATTRIBUTE_COLUMNS and c not in STATISTIC_COLUMNS]
        assert not unknown, report_type


def test_every_report_type_has_its_own_retention_entry():
    assert set(RETENTION) == set(ReportType)


@pytest.mark.parametrize(
    "error",
    [
        HTTPError("Encountered HTTP error status 502.\nResponse:\n<html>", 502, b"<html>"),
        _fault(207, "ConcurrentRequestOverLimit"),
        TimeoutError(),
    ],
)
@pytest.mark.asyncio
async def test_a_check_that_fails_for_another_reason_fails_validation(error: Exception):
    config = _config(
        [{"name": "geo", "report_type": "GeographicPerformance", "columns": ["CampaignId", "Country", "Clicks"]}]
    )
    stub = RejectingStub(error)

    # Publishing a report Microsoft has not checked is worse than asking the
    # user to publish again.
    with pytest.raises(type(error)):
        await validate_custom_reports(
            LOG, cast(BingAdsHTTPMixin, stub), config, [CONTEXT], {"custom_report_geo": 0}, None, {}
        )
