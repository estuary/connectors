from estuary_cdk.flow import ValidationError

from .models import CustomReport, ReportAggregation, ReportType
from .report_columns import (
    ATTRIBUTE_COLUMNS,
    DESCRIBED_BY,
    ENTITY_ATTRIBUTES,
    STATISTIC_COLUMNS,
)
from .reports import ReportDefinition

TIME_COLUMN = "TimePeriod"

# The entity each row of a report type is about, for the attributes in
# ENTITY_ATTRIBUTES. A report type that is missing here has rows about
# something else (a search term, a location), so those attributes stay in
# its key.
ENTITY_ID = {
    ReportType.ACCOUNT_PERFORMANCE: "AccountId",
    ReportType.CAMPAIGN_PERFORMANCE: "CampaignId",
    ReportType.AD_GROUP_PERFORMANCE: "AdGroupId",
    ReportType.AD_PERFORMANCE: "AdId",
    ReportType.KEYWORD_PERFORMANCE: "KeywordId",
    ReportType.ASSET_GROUP_PERFORMANCE: "AssetGroupId",
}

# How far back Microsoft keeps report data. Most reports keep 36 months, and
# 6 months of hourly data. A report type that the table does not list uses
# those two values.
# https://learn.microsoft.com/en-us/advertising/guides/report-data-retention-time-periods?view=bingads-13
RETENTION_MONTHS = 36
HOURLY_RETENTION_MONTHS = 6
# Exceptions for every aggregation.
RETENTION_MONTHS_BY_TYPE = {ReportType.SHARE_OF_VOICE: 6}
RETENTION_DAYS_BY_TYPE = {ReportType.ASSET_PERFORMANCE: 30}
# Exceptions for hourly data only.
HOURLY_RETENTION_MONTHS_BY_TYPE = {
    ReportType.SEARCH_QUERY_PERFORMANCE: 1,
    ReportType.DSA_SEARCH_QUERY_PERFORMANCE: 1,
    ReportType.PRODUCT_SEARCH_QUERY_PERFORMANCE: 1,
    ReportType.GOALS_AND_FUNNELS: 1,
    ReportType.PUBLISHER_USAGE_PERFORMANCE: 2,
}
HOURLY_RETENTION_DAYS_BY_TYPE = {
    ReportType.GEOGRAPHIC_PERFORMANCE: 14,
    ReportType.USER_LOCATION_PERFORMANCE: 14,
    ReportType.MMM_PERFORMANCE: 14,
}


def retention(report_type: ReportType, aggregation: ReportAggregation) -> tuple[int, int | None]:
    """How far back Microsoft keeps a report, as months and, when Microsoft
    gives the retention in days, the days that replace them."""
    months = RETENTION_MONTHS_BY_TYPE.get(report_type, RETENTION_MONTHS)
    days = RETENTION_DAYS_BY_TYPE.get(report_type)
    if aggregation is ReportAggregation.HOURLY and days is None:
        months = min(months, HOURLY_RETENTION_MONTHS_BY_TYPE.get(report_type, HOURLY_RETENTION_MONTHS))
        days = HOURLY_RETENTION_DAYS_BY_TYPE.get(report_type)
    return months, days


def request_columns(report: CustomReport) -> tuple[str, ...]:
    """The columns to request: the user's, with the time column added.

    Without `TimePeriod`, Microsoft ignores the aggregation and returns one
    summary row for the whole range, with no error."""
    if TIME_COLUMN in report.columns:
        return tuple(report.columns)
    return (TIME_COLUMN, *report.columns)


def grain_columns(report: CustomReport) -> tuple[str, ...]:
    """The attribute columns that join AccountId and the time column in the
    report's key, sorted so the order of `columns` cannot change the key.

    An attribute that describes an entity is left out when that entity's ID
    column is also requested. Every other attribute is kept: a key with a
    column too many still holds each row apart, and a key with a column too
    few merges rows."""
    # Every report is requested for one account, so the account ID is known
    # for each row even when it is not a column.
    requested = {*report.columns, "AccountId"}
    entity_id = ENTITY_ID.get(report.report_type)

    grain: list[str] = []
    for column in report.columns:
        if column in ("AccountId", TIME_COLUMN) or column not in ATTRIBUTE_COLUMNS:
            continue
        if DESCRIBED_BY.get(column) in requested:
            continue
        if column in ENTITY_ATTRIBUTES and entity_id in requested:
            continue
        grain.append(column)
    return tuple(sorted(grain))


def _column_errors(report: CustomReport) -> list[str]:
    errors: list[str] = []

    repeated = sorted({c for c in report.columns if report.columns.count(c) > 1})
    if repeated:
        errors.append(f"it lists these columns more than once: {', '.join(repeated)}")

    unknown = sorted(
        {c for c in report.columns if c not in ATTRIBUTE_COLUMNS and c not in STATISTIC_COLUMNS and c != TIME_COLUMN}
    )
    if unknown:
        errors.append(
            f"the connector does not know these columns: {', '.join(unknown)}. "
            "Check their spelling against Microsoft's list of columns for the report type. "
            "Column names are case-sensitive"
        )

    if not any(c in STATISTIC_COLUMNS for c in report.columns):
        errors.append(
            "it has no performance statistic column, such as Impressions or Clicks. "
            "Microsoft requires at least one"
        )
    return errors


def custom_report_definitions(reports: list[CustomReport]) -> list[ReportDefinition]:
    """The report definition of each custom report in the config.

    Raises a `ValidationError` that lists every mistake in every report, for
    the mistakes that can be found without a request to Microsoft. Whether a
    report type has each column, and which columns it allows together, is
    only known to Microsoft."""
    errors: list[str] = []

    names = [r.name for r in reports]
    duplicates = sorted({n for n in names if names.count(n) > 1})
    if duplicates:
        errors.append(f"Custom report names must be unique. Used more than once: {', '.join(duplicates)}.")

    definitions: list[ReportDefinition] = []
    for report in reports:
        column_errors = _column_errors(report)
        if column_errors:
            errors.extend(f"Custom report {report.name}: {e}." for e in column_errors)
            continue

        retention_months, retention_days = retention(report.report_type, report.aggregation)
        definitions.append(
            ReportDefinition(
                name=report.stream_name,
                request_type=f"{report.report_type}ReportRequest",
                columns=request_columns(report),
                retention_months=retention_months,
                retention_days=retention_days,
                time_column=TIME_COLUMN,
                aggregation=report.aggregation,
                grain=grain_columns(report),
                is_custom=True,
            )
        )

    if errors:
        raise ValidationError(errors)
    return definitions
