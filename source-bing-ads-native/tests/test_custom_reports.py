"""Offline tests for custom reports: their config, keys, retention and rows."""

import logging
from datetime import UTC, date, datetime, timedelta
from typing import Any, AsyncGenerator, cast

import pytest
from pydantic import ValidationError as PydanticValidationError
from estuary_cdk.flow import ValidationError
from source_bing_ads_native.api import AccountDirectory
from source_bing_ads_native.custom_reports import (
    custom_report_definitions,
    retention,
)
from source_bing_ads_native.http import BingAdsHTTPMixin
from source_bing_ads_native.models import (
    CustomReport,
    EndpointConfig,
    ReportAggregation,
    ReportType,
)
from source_bing_ads_native.reports import GRAIN_COLUMNS, fetch_report_rows
from source_bing_ads_native.builtin_reports import REPORTS
from source_bing_ads_native.resources import report_resources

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
        # Without the ID, the name is all that separates two campaigns.
        ("CampaignPerformance", ["CampaignName", "Clicks"], ["CampaignName"]),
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
    assert "more than once: Clicks" in errors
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


def test_every_report_type_and_aggregation_has_a_retention():
    for report_type in ReportType:
        for aggregation in ReportAggregation:
            months, days = retention(report_type, aggregation)
            assert 1 <= months <= 36 and (days is None or days > 0)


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
    # A weekly report runs once a day by default; an hourly one every hour.
    assert weekly.initial_config.interval == timedelta(hours=24)
    assert hourly.initial_config.interval == timedelta(hours=1)


def test_a_config_without_custom_reports_has_only_the_built_in_reports():
    http = cast(BingAdsHTTPMixin, None)
    resources = report_resources(AccountDirectory(http, False, []), http, _config([]))

    assert [r.name for r in resources] == [r.name for r in REPORTS]
