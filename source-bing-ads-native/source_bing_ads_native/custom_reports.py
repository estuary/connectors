from dataclasses import dataclass
from logging import Logger
from typing import Any

from pydantic import ValidationError as PydanticValidationError

from estuary_cdk.flow import ValidationError

from .models import CustomReport, ReportAggregation, ReportType
from .report_columns import (
    ATTRIBUTE_COLUMNS,
    DESCRIBED_BY,
    ENTITY_ATTRIBUTES,
    REPORT_TYPES_WITH_ID,
    SETTING_OWNER,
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
    ReportType.SHARE_OF_VOICE: "KeywordId",
}

# How far back Microsoft keeps each report type. Most keep 36 months, and 6
# months of hourly data. Every report type has an entry, so a new type cannot
# get a retention by accident. [UNVERIFIED] The entries are from Microsoft's
# table. The sandbox has no old data to check an edge against.
# https://learn.microsoft.com/en-us/advertising/guides/report-data-retention-time-periods?view=bingads-13
@dataclass(frozen=True)
class Retention:
    months: int
    hourly_months: int
    # Set where Microsoft gives the retention in days. They replace the months.
    days: int | None = None
    hourly_days: int | None = None


GENERAL_RETENTION = Retention(months=36, hourly_months=6)

RETENTION = {
    ReportType.ACCOUNT_PERFORMANCE: GENERAL_RETENTION,
    ReportType.AD_DYNAMIC_TEXT_PERFORMANCE: GENERAL_RETENTION,
    ReportType.AD_EXTENSION_BY_AD: GENERAL_RETENTION,
    ReportType.AD_EXTENSION_BY_KEYWORD: GENERAL_RETENTION,
    ReportType.AD_EXTENSION_DETAIL: GENERAL_RETENTION,
    ReportType.AD_GROUP_PERFORMANCE: GENERAL_RETENTION,
    ReportType.AD_PERFORMANCE: GENERAL_RETENTION,
    ReportType.AGE_GENDER_AUDIENCE: GENERAL_RETENTION,
    ReportType.APPS_PERFORMANCE: GENERAL_RETENTION,
    ReportType.ASSET_GROUP_PERFORMANCE: GENERAL_RETENTION,
    ReportType.ASSET_PERFORMANCE: Retention(months=36, hourly_months=36, days=30, hourly_days=30),
    ReportType.AUDIENCE_PERFORMANCE: GENERAL_RETENTION,
    ReportType.BID_STRATEGY: GENERAL_RETENTION,
    ReportType.CAMPAIGN_PERFORMANCE: GENERAL_RETENTION,
    ReportType.COMBINATION_PERFORMANCE: GENERAL_RETENTION,
    ReportType.CONVERSION_PERFORMANCE: GENERAL_RETENTION,
    ReportType.DESTINATION_URL_PERFORMANCE: GENERAL_RETENTION,
    ReportType.DSA_AUTO_TARGET_PERFORMANCE: GENERAL_RETENTION,
    ReportType.DSA_CATEGORY_PERFORMANCE: GENERAL_RETENTION,
    ReportType.DSA_SEARCH_QUERY_PERFORMANCE: Retention(months=36, hourly_months=1),
    ReportType.FEED_ITEM_PERFORMANCE: GENERAL_RETENTION,
    ReportType.GEOGRAPHIC_PERFORMANCE: Retention(months=36, hourly_months=6, hourly_days=14),
    ReportType.GOALS_AND_FUNNELS: Retention(months=36, hourly_months=1),
    ReportType.HOTEL_DIMENSION_PERFORMANCE: GENERAL_RETENTION,
    ReportType.HOTEL_GROUP_PERFORMANCE: GENERAL_RETENTION,
    ReportType.KEYWORD_PERFORMANCE: GENERAL_RETENTION,
    ReportType.PRODUCT_DIMENSION_PERFORMANCE: GENERAL_RETENTION,
    ReportType.PRODUCT_PARTITION_PERFORMANCE: GENERAL_RETENTION,
    ReportType.PRODUCT_PARTITION_UNIT_PERFORMANCE: GENERAL_RETENTION,
    ReportType.PRODUCT_SEARCH_QUERY_PERFORMANCE: Retention(months=36, hourly_months=1),
    ReportType.PROFESSIONAL_DEMOGRAPHICS_AUDIENCE: GENERAL_RETENTION,
    ReportType.PUBLISHER_USAGE_PERFORMANCE: Retention(months=36, hourly_months=2),
    ReportType.SEARCH_INSIGHT_PERFORMANCE: GENERAL_RETENTION,
    ReportType.SEARCH_QUERY_PERFORMANCE: Retention(months=36, hourly_months=1),
    ReportType.SEARCH_TERM_LANDING_PAGE: GENERAL_RETENTION,
    ReportType.SHARE_OF_VOICE: Retention(months=6, hourly_months=6),
    ReportType.USER_LOCATION_PERFORMANCE: Retention(months=36, hourly_months=6, hourly_days=14),
}

# The columns Microsoft requires for a report type, beside the time column
# and one statistic. It answers a request without them with fault 2015,
# which does not name them. Each column here was left out of a sandbox
# request, which Microsoft then rejected. Its docs list three more
# (`ProductGroup`, `AdGroupName` for the professional demographics report,
# and `KeywordId` for share of voice) that it accepts requests without.
# The hotel and product dimension reports need at least one hotel or
# product column, whichever it is, so that is left to Microsoft's check.
REQUIRED_COLUMNS: dict[ReportType, tuple[str, ...]] = {
    ReportType.AD_DYNAMIC_TEXT_PERFORMANCE: ("AdTitle", "DestinationUrl", "Param1", "Param2", "Param3"),
    ReportType.AD_EXTENSION_BY_AD: ("AdExtensionType",),
    ReportType.AD_EXTENSION_BY_KEYWORD: ("AdExtensionType", "Keyword"),
    ReportType.AD_EXTENSION_DETAIL: (
        "AdExtensionId",
        "AdExtensionPropertyValue",
        "AdExtensionType",
        "AdExtensionTypeId",
    ),
    ReportType.AGE_GENDER_AUDIENCE: ("AgeGroup", "Gender"),
    ReportType.ASSET_GROUP_PERFORMANCE: ("AssetGroupName",),
    ReportType.AUDIENCE_PERFORMANCE: ("AudienceId",),
    ReportType.BID_STRATEGY: ("BidStrategyType",),
    ReportType.DESTINATION_URL_PERFORMANCE: ("DestinationUrl",),
    ReportType.DSA_AUTO_TARGET_PERFORMANCE: ("DynamicAdTarget",),
    ReportType.DSA_CATEGORY_PERFORMANCE: ("Category0", "Category1", "Category2"),
    ReportType.DSA_SEARCH_QUERY_PERFORMANCE: ("SearchQuery",),
    ReportType.FEED_ITEM_PERFORMANCE: ("FeedItemId",),
    ReportType.GOALS_AND_FUNNELS: ("Goal",),
    ReportType.HOTEL_GROUP_PERFORMANCE: ("PartitionType",),
    ReportType.PRODUCT_PARTITION_PERFORMANCE: ("PartitionType",),
    ReportType.PRODUCT_PARTITION_UNIT_PERFORMANCE: ("AdGroupCriterionId",),
    ReportType.PRODUCT_SEARCH_QUERY_PERFORMANCE: ("AccountName", "CampaignName", "SearchQuery"),
    ReportType.PROFESSIONAL_DEMOGRAPHICS_AUDIENCE: (
        "AccountName",
        "CompanyName",
        "IndustryName",
        "JobFunctionName",
    ),
    ReportType.PUBLISHER_USAGE_PERFORMANCE: ("PublisherUrl",),
    ReportType.SEARCH_INSIGHT_PERFORMANCE: ("SearchCategory",),
    ReportType.SEARCH_QUERY_PERFORMANCE: ("SearchQuery",),
    ReportType.SEARCH_TERM_LANDING_PAGE: ("FinalUrl",),
    ReportType.SHARE_OF_VOICE: ("ImpressionSharePercent",),
}


def retention(report_type: ReportType, aggregation: ReportAggregation) -> tuple[int, int | None]:
    """How far back Microsoft keeps a report, as months and, when Microsoft
    gives the retention in days, the days that replace them."""
    kept = RETENTION[report_type]
    if aggregation is ReportAggregation.HOURLY and kept.days is None:
        return kept.hourly_months, kept.hourly_days
    return kept.months, kept.days


def _added_ids(report: CustomReport) -> list[str]:
    """The ID columns to request beside the names and statuses the user
    chose, where the user left them out and the report type has them."""
    requested = {*report.columns, "AccountId"}
    needed = {DESCRIBED_BY[c] for c in report.columns if c in DESCRIBED_BY}
    return sorted(
        id_column
        for id_column in needed - requested
        if report.report_type in REPORT_TYPES_WITH_ID[id_column]
    )


def request_columns(report: CustomReport) -> tuple[str, ...]:
    """The columns to request: the user's, with the time column and the
    missing ID columns added.

    Without `TimePeriod`, Microsoft ignores the aggregation and returns one
    summary row for the whole range, with no error. A name or status changes
    while its entity stays the same, so its ID column is requested with it
    and takes its place in the key. Some report types have a name without
    its ID, such as Goal without GoalId. There nothing is added."""
    columns = [*report.columns, *_added_ids(report)]
    if TIME_COLUMN not in columns:
        columns.insert(0, TIME_COLUMN)
    return tuple(columns)


def grain_columns(report: CustomReport) -> tuple[str, ...]:
    """The attribute columns that join AccountId and the time column in the
    report's key, sorted so the order of `columns` cannot change the key.

    A name, status or other attribute that describes an entity is left out
    of the key when the entity's ID column is requested, which
    `request_columns` sees to wherever the report type has that column. A
    setting, such as a bid adjustment, is left out when the column that
    identifies its owner is requested. Every other attribute is kept,
    because a key with a column too few merges rows."""
    columns = request_columns(report)
    # Every report is requested for one account, so the account ID is known
    # for each row even when it is not a column.
    requested = {*columns, "AccountId"}
    entity_id = ENTITY_ID.get(report.report_type)

    grain: list[str] = []
    for column in columns:
        if column in ("AccountId", TIME_COLUMN) or column not in ATTRIBUTE_COLUMNS:
            continue
        if DESCRIBED_BY.get(column) in requested or SETTING_OWNER.get(column) in requested:
            continue
        if column in ENTITY_ATTRIBUTES and entity_id in requested:
            continue
        grain.append(column)
    return tuple(sorted(grain))


def _column_errors(report: CustomReport, required_columns: bool) -> list[str]:
    errors: list[str] = []

    repeated = sorted({c for c in report.columns if report.columns.count(c) > 1})
    if repeated:
        errors.append(f"it lists these columns more than one time: {', '.join(repeated)}")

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

    requested = request_columns(report)
    missing = [c for c in REQUIRED_COLUMNS.get(report.report_type, ()) if c not in requested]
    if required_columns and missing:
        errors.append(
            f"Microsoft requires these columns for a {report.report_type} report, "
            f"and it does not list them: {', '.join(missing)}"
        )
    return errors


def build_custom_reports(
    reports: list[CustomReport], required_columns: bool = True
) -> tuple[list[tuple[CustomReport, ReportDefinition]], list[str]]:
    """Each custom report that has no mistake, with its report definition,
    and one error for every mistake in the others.

    These are the mistakes that can be found without a request to Microsoft.
    Whether a report type has each column, and which columns it allows
    together, is only known to Microsoft.

    With `required_columns` false, a report that lacks a column of
    `REQUIRED_COLUMNS` is not refused. Microsoft refuses it anyway, when the
    report is submitted."""
    errors: list[str] = []

    names = [r.name for r in reports]
    duplicates = sorted({n for n in names if names.count(n) > 1})
    if duplicates:
        errors.append(f"Custom report names must be unique. Used more than one time: {', '.join(duplicates)}.")

    built: list[tuple[CustomReport, ReportDefinition]] = []
    for report in reports:
        column_errors = _column_errors(report, required_columns)
        if column_errors:
            errors.extend(f"Custom report {report.name}: {e}." for e in column_errors)
            continue
        if report.name in duplicates:
            continue

        retention_months, retention_days = retention(report.report_type, report.aggregation)
        definition = ReportDefinition(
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
        built.append((report, definition))
    return built, errors


def custom_report_definitions(
    reports: list[CustomReport], required_columns: bool = True
) -> list[ReportDefinition]:
    """The report definition of each custom report in the config.

    Raises a `ValidationError` that lists every mistake in every report."""
    built, errors = build_custom_reports(reports, required_columns)
    if errors:
        raise ValidationError(errors)
    return [definition for _, definition in built]


def last_custom_reports(log: Logger, last_config: dict[str, Any] | None) -> dict[str, CustomReport]:
    """The custom reports of the last published config, by name.

    An entry that no longer parses is left out, which makes its report count
    as new."""
    reports: dict[str, CustomReport] = {}
    for entry in (last_config or {}).get("reports") or []:
        try:
            report = CustomReport.model_validate(entry)
        except PydanticValidationError as err:
            log.warning(
                "a custom report of the last publication no longer parses, so it is treated as new",
                {"errors": [e["msg"] for e in err.errors()]},
            )
            continue
        reports[report.name] = report
    return reports


def _same_request(a: CustomReport, b: CustomReport) -> bool:
    return (a.report_type, a.aggregation, sorted(a.columns)) == (
        b.report_type,
        b.aggregation,
        sorted(b.columns),
    )


def _same_rows(a: CustomReport, b: CustomReport) -> bool:
    """Whether a row of one report means the same as a row of the other."""
    return (a.report_type, a.aggregation, grain_columns(a)) == (
        b.report_type,
        b.aggregation,
        grain_columns(b),
    )


def reports_to_check(
    reports: list[CustomReport],
    last_reports: dict[str, CustomReport],
    backfills: dict[str, int],
    last_backfills: dict[str, int],
) -> list[CustomReport]:
    """The custom reports whose request Microsoft has not accepted yet: the
    enabled reports that are new, changed or newly enabled.

    `backfills` and `last_backfills` hold the backfill counter of each
    enabled binding, by stream name, in this publication and the last one.
    The capture is published again every time its tokens rotate, so an
    unchanged report is not checked again."""
    return [
        r
        for r in reports
        if r.stream_name in backfills
        and not (
            r.stream_name in last_backfills
            and r.name in last_reports
            and _same_request(r, last_reports[r.name])
        )
    ]


def backfill_errors(
    reports: list[CustomReport],
    last_reports: dict[str, CustomReport],
    backfills: dict[str, int],
    last_backfills: dict[str, int],
) -> list[str]:
    """One error for each report whose rows changed meaning while its
    collection keeps the documents it already has.

    A report that changes while its binding is disabled is not caught: the
    last publication then holds no backfill counter to compare with."""
    errors: list[str] = []
    for report in reports:
        last = last_reports.get(report.name)
        stream = report.stream_name
        if last is None or stream not in backfills or stream not in last_backfills:
            continue
        if _same_rows(report, last) or backfills[stream] > last_backfills[stream]:
            continue
        errors.append(
            f"Custom report {report.name}: its report type, aggregation or key columns changed, "
            "so the documents already captured no longer match the new ones. "
            f"Reset the collection of the {stream} binding and backfill it."
        )
    return errors
