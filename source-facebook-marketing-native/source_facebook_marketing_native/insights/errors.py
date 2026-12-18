"""Error types and parsing for Facebook Insights jobs."""

from typing import TypeAlias

from estuary_cdk.http import HTTPError

from ..graph_api_client import FacebookAPIError, parse_facebook_error
from ..models import FacebookError


# Facebook error codes indicating query scope is too broad.
# These are surfaced as 400 errors by the API.
DATA_LIMIT_ERROR_CODE: int = 100
DATA_LIMIT_ERROR_SUBCODE: int = 1487534

# Facebook sometimes refuses to send an insights job's results with an HTTP
# 500, code 1, and the message "Please reduce the amount of data you're asking
# for, then retry your request". Facebook's error-handling docs
# (https://developers.facebook.com/docs/graph-api/guides/error-handling/) list
# code 1 only as "API Unknown", so we match the message too.
REDUCE_DATA_ERROR_CODE: int = 1
REDUCE_DATA_MESSAGE: str = "reduce the amount of data"


class CannotSplitFurtherError(Exception):
    """
    Raised when a job at the atomic level (single ad) cannot be split.

    This indicates an unrecoverable failure for the current sync.
    The cursor will remain unchanged, allowing retry on the next run.
    """

    pass


class DataLimitExceededError(Exception):
    """
    Raised when Facebook returns error_code=100, error_subcode=1487534, or
    error_code=1 with "Please reduce the amount of data you're asking for".

    This error indicates the query scope is inherently too broad and
    retrying will not help. The job should be split immediately without
    exhausting the retry budget.
    """

    pass


# Type alias for clearer function signatures
ParsedFacebookError: TypeAlias = DataLimitExceededError | FacebookAPIError


def is_reduce_data_error(error: FacebookError) -> bool:
    return (
        error.code == REDUCE_DATA_ERROR_CODE
        and REDUCE_DATA_MESSAGE in error.message.lower()
    )


def try_parse_facebook_api_error(error: HTTPError) -> ParsedFacebookError | None:
    """
    Try to parse an HTTPError into a typed Facebook exception.

    Returns a DataLimitExceededError for data limit errors (code 100, subcode 1487534)
    and for Facebook's "Please reduce the amount of data" refusal (code 1),
    a FacebookAPIError for other recognized Facebook errors, or None if the response
    cannot be parsed as a Facebook error.
    """
    parsed = parse_facebook_error(error)
    if parsed is None:
        return None

    if (
        parsed.error.code == DATA_LIMIT_ERROR_CODE
        and parsed.error.error_subcode == DATA_LIMIT_ERROR_SUBCODE
    ) or is_reduce_data_error(parsed.error):
        return DataLimitExceededError(
            f"Facebook API Error ({parsed.error.code}): {parsed.error.message}"
        )

    return parsed
