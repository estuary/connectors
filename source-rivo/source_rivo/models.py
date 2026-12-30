import re
from datetime import timedelta
from typing import Annotated, Any, ClassVar, Literal

from estuary_cdk.capture.common import (
    CRON_REGEX,
    BaseDocument,
    ResourceConfigWithSchedule,
    ResourceState,
)
from estuary_cdk.capture.common import (
    ConnectorState as GenericConnectorState,
)
from estuary_cdk.flow import AccessToken
from pydantic import BaseModel, Field, StringConstraints, field_validator

INTERVAL = timedelta(minutes=5)


# Unknown settings are refused at every level, since a misspelled or misplaced
# `capture_discount_codes` would otherwise leave codes on without a word.
class ApiKey(AccessToken, extra="forbid"):
    credentials_title: Literal["API Key"] = Field(  # type: ignore[assignment]
        default="API Key",
        json_schema_extra={"type": "string", "order": 0},
    )
    # A line break pasted along with the key can't be sent in a header.
    access_token: Annotated[str, StringConstraints(strip_whitespace=True)] = Field(
        title="API Key",
        description="Your Rivo API key, from Settings > Developer Toolkit in the Rivo app.",
        json_schema_extra={"secret": True, "order": 1},
    )


class EndpointConfig(BaseModel, extra="forbid"):
    credentials: ApiKey = Field(
        discriminator="credentials_title",
        title="Authentication",
    )

    class Advanced(BaseModel, extra="forbid"):
        capture_discount_codes: bool = Field(
            default=True,
            title="Capture Discount Codes",
            description="Include the discount codes on points redemptions and referrals. Anyone who can read an unused code may be able to spend it, so turn this off if your destination is widely shared.",
        )

    advanced: Advanced = Field(
        default_factory=Advanced,
        title="Advanced Config",
        description="Advanced settings for the connector.",
        json_schema_extra={"advanced": True},
    )


class ResourceConfig(ResourceConfigWithSchedule):
    # The CDK's default is zero, which polls without pause.
    interval: timedelta = Field(
        default=INTERVAL,
        title="Interval",
        description="Interval between data syncs.",
        json_schema_extra={"nonsensitive": True},
    )
    schedule: str = Field(
        default="",
        title="Full Read Schedule",
        description="When to read the whole table again, as a cron expression in UTC. Changes to existing rows, such as refunds and points balances, only arrive with a full read.",
        pattern=CRON_REGEX,
        json_schema_extra={"nonsensitive": True},
    )

    @field_validator("interval")
    @classmethod
    def _interval_leaves_a_pause(cls, interval: timedelta) -> timedelta:
        if interval <= timedelta():
            raise ValueError("the interval must be more than zero")
        return interval

    @field_validator("schedule", mode="before")
    @classmethod
    def _tidy_schedule_spacing(cls, schedule: Any) -> Any:
        # The CDK's cron parser crashes the task on anything but single spaces.
        return " ".join(schedule.split()) if isinstance(schedule, str) else schedule

    @field_validator("schedule")
    @classmethod
    def _schedule_can_run(cls, schedule: str) -> str:
        # `CRON_REGEX` lets both of these through. The parser then crashes the task on a
        # zero step, and matches a reversed range never or on the wrong days.
        if re.search(r"/0+(?!\d)", schedule):
            raise ValueError("a step in the schedule can't be zero")
        for start, end in re.findall(r"(\d+)-(\d+)", schedule):
            if int(start) > int(end):
                raise ValueError(
                    f"the range {start}-{end} in the schedule is backwards"
                )
        return schedule


ConnectorState = GenericConnectorState[ResourceState]


class Links(BaseModel):
    # Rivo leaves `next` out on the last page.
    next: str | None = None


class RivoObject(BaseDocument, extra="allow"):
    """A row as Rivo returns it: `type`, `id` and an `attributes` object.

    The key is the top-level `id`. On points events `attributes.id` is a pair,
    so it can't be used as one.
    """

    # The stream's name, and its path in the API.
    NAME: ClassVar[str]
    # The `sort[order_type]` value that orders the list by `id`.
    ID_SORT: ClassVar[str] = "id"
    # The attribute that `filters[...]` can narrow to a time window, if any.
    TIME_FILTER: ClassVar[str | None] = None

    id: int
    attributes: dict[str, Any]

    def drop_discount_codes(self) -> None:
        """Remove codes that can be spent at checkout. Most rows have none."""


class ListPage[T: RivoObject](BaseModel, hide_input_in_errors=True):
    # Rows hold discount codes and customer details, which a validation error
    # would otherwise quote in the logs.
    data: list[T]
    links: Links


class Customer(RivoObject):
    # `id` is the Shopify customer id, which Rivo's paging docs call `remote_id`,
    # and is what `since_id` compares against. `remote_updated_at` is Shopify's
    # timestamp: it does not move when the points balance changes.
    NAME: ClassVar[str] = "customers"
    ID_SORT: ClassVar[str] = "customer_id"


class PointsEvent(RivoObject):
    # `points_amount` has no sign. `points_diff` is what changes the balance.
    NAME: ClassVar[str] = "points_events"
    TIME_FILTER: ClassVar[str | None] = "applied_at"


class PointsRedemption(RivoObject):
    NAME: ClassVar[str] = "points_redemptions"
    TIME_FILTER: ClassVar[str | None] = "applied_at"

    def drop_discount_codes(self) -> None:
        # Rows for free products and gift cards haven't been seen, so look everywhere in
        # `attributes`, the only place a redemption has held a code.
        self.attributes = _without_codes(self.attributes)


class Referral(RivoObject):
    # [UNVERIFIED] Whether every later change to a referral moves `updated_at`. Its
    # full read doesn't use the filter, in case one doesn't.
    NAME: ClassVar[str] = "referrals"
    TIME_FILTER: ClassVar[str | None] = "updated_at"

    def drop_discount_codes(self) -> None:
        # The code fields are `referred_discount_code` and `referrer_discount_code`.
        # Rivo doesn't document the row, and only pending referrals have been seen,
        # so anything else named a code or a coupon is dropped too.
        self.attributes = _without_codes(self.attributes)
        self.__pydantic_extra__ = _without_codes(self.model_extra or {})


class Reward(RivoObject):
    NAME: ClassVar[str] = "rewards"


class EarningRule(RivoObject):
    NAME: ClassVar[str] = "earning_rules"


class VipTier(RivoObject):
    NAME: ClassVar[str] = "vip_tiers"


# Rivo has no usable updated time for these. New rows are found by id, and changes
# to old ones by reading the whole table again on the binding's schedule.
STREAMS_READ_BY_ID: list[type[RivoObject]] = [Customer, PointsEvent, PointsRedemption]

# Small settings tables. Reading them whole each time also catches deletions.
SNAPSHOT_STREAMS: list[type[RivoObject]] = [Reward, EarningRule, VipTier]


def _names_a_code(field: str) -> bool:
    name = field.lower()
    # A customer's `referral_code` is their refer-a-friend link, made to be shared.
    # `referred_discount_code_used_at` and the like are times.
    if name == "referral_code" or name.endswith("_at"):
        return False
    return "code" in name or "coupon" in name


def _without_codes(value: Any) -> Any:
    """Return `value` without any field, at any depth, that is named like a code."""
    if isinstance(value, dict):
        return {k: _without_codes(v) for k, v in value.items() if not _names_a_code(k)}
    if isinstance(value, list):
        return [_without_codes(v) for v in value]
    return value
