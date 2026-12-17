import asyncio
import functools
from contextlib import contextmanager
from dataclasses import dataclass
from logging import Logger
from typing import Any, AsyncGenerator, Awaitable, Callable, Iterable, Iterator

from estuary_cdk.buffer_ordered import buffer_ordered
from estuary_cdk.http import HTTPError, HTTPSession

from .errors import (
    ACCESS_DENIED_CODES,
    INVALID_AD_GROUP_ID,
    INVALID_CAMPAIGN_ID,
    credentials_rejected,
    fault_of,
)
from .models import (
    SANDBOX_SCOPE,
    SCOPE,
    Account,
    AccountsSearchResponse,
    Ad,
    AdGroup,
    AdGroupsResponse,
    AdsResponse,
    AssetGroup,
    AssetGroupsResponse,
    Campaign,
    CampaignsResponse,
    CustomerRole,
    ParentIds,
    UserQueryResponse,
)

# Microsoft sunsets Bing Ads API versions; bump this when migrating.
# See https://learn.microsoft.com/en-us/advertising/guides/migration-guide?view=bingads-13
API_VERSION = "v13"

# Accounts/Search's maximum page size.
# https://learn.microsoft.com/en-us/advertising/customer-management-service/searchaccounts?view=bingads-13
ACCOUNTS_PAGE_SIZE = 1000

# Without every type, Campaigns/QueryByAccountId returns only Search campaigns.
# https://learn.microsoft.com/en-us/advertising/campaign-management-service/campaigntype?view=bingads-13
ALL_CAMPAIGN_TYPES = ",".join(
    [
        "Search",
        "Shopping",
        "DynamicSearchAds",
        "Audience",
        "Hotel",
        "PerformanceMax",
        "App",
        "ObjectiveBased",
    ]
)

# Ads/QueryByAdGroupId returns only the requested ad types.
# https://learn.microsoft.com/en-us/advertising/campaign-management-service/adtype?view=bingads-13
ALL_AD_TYPES = [
    "Text",
    "Image",
    "Product",
    "AppInstall",
    "ExpandedText",
    "DynamicSearch",
    "ResponsiveAd",
    "ResponsiveSearch",
    "Hotel",
]

# Bounds concurrent per-account and per-parent entity requests.
MAX_CONCURRENT_ENTITY_REQUESTS = 10


# The sandbox's hosts insert `.sandbox` into the production hostname.
# https://learn.microsoft.com/en-us/advertising/guides/sandbox?view=bingads-13
def _host(is_sandbox: bool, service: str) -> str:
    return f"https://{service}.api.{'sandbox.' if is_sandbox else ''}bingads.microsoft.com"


def token_exchange_scope(is_sandbox: bool) -> str:
    """The scope the connector's own refresh-token exchanges request. The
    dashboard's sign-in always uses the production scope."""
    return SANDBOX_SCOPE if is_sandbox else SCOPE


# The API is split across per-service hosts.
# https://learn.microsoft.com/en-us/advertising/guides/web-service-addresses?view=bingads-13
def customer_management_url(is_sandbox: bool) -> str:
    return f"{_host(is_sandbox, 'clientcenter')}/CustomerManagement/{API_VERSION}"


def campaign_management_url(is_sandbox: bool) -> str:
    return f"{_host(is_sandbox, 'campaign')}/CampaignManagement/{API_VERSION}"


def reporting_url(is_sandbox: bool) -> str:
    return f"{_host(is_sandbox, 'reporting')}/Reporting/{API_VERSION}"


def by_id[T: (Account, Campaign, AdGroup, Ad, AssetGroup)](items: list[T]) -> list[T]:
    """Sort entities by numeric Id, so snapshots are emitted in a stable order."""
    return sorted(items, key=lambda item: int(item.Id))


async def query_user(log: Logger, http: HTTPSession, is_sandbox: bool) -> UserQueryResponse:
    """Return the authenticated user and their customer roles. Needs no
    CustomerId or CustomerAccountId headers.

    Raises `CredentialsRejected` when Microsoft rejects the credentials. This
    is the first request of every run, so the error says what to do both in
    validation and in a running capture.

    https://learn.microsoft.com/en-us/advertising/customer-management-service/getuser?view=bingads-13
    """
    url = f"{customer_management_url(is_sandbox)}/User/Query"
    # A null UserId means the authenticated user.
    body = {"UserId": None}
    try:
        response = await http.request(log, url, method="POST", json=body)
    except HTTPError as err:
        rejected = credentials_rejected(err)
        if rejected is not None:
            raise rejected from err
        raise
    return UserQueryResponse.model_validate_json(response)


async def search_accounts(
    log: Logger, http: HTTPSession, is_sandbox: bool, user_id: str
) -> list[Account]:
    """Every account the user can reach, deduplicated, in Id order.

    https://learn.microsoft.com/en-us/advertising/customer-management-service/searchaccounts?view=bingads-13
    """
    url = f"{customer_management_url(is_sandbox)}/Accounts/Search"
    accounts: dict[str, Account] = {}
    index = 0
    while True:
        body = {
            "Predicates": [{"Field": "UserId", "Operator": "Equals", "Value": user_id}],
            "Ordering": [{"Field": "Id", "Order": "Ascending"}],
            "PageInfo": {"Index": index, "Size": ACCOUNTS_PAGE_SIZE},
        }
        response = AccountsSearchResponse.model_validate_json(
            await http.request(log, url, method="POST", json=body)
        )
        page = response.Accounts
        for account in page:
            accounts.setdefault(account.Id, account)

        # The response carries no total or has-more flag; a short page is the last.
        if len(page) < ACCOUNTS_PAGE_SIZE:
            break
        index += 1

    return by_id(list(accounts.values()))


def account_headers(customer_id: str, account_id: str) -> dict[str, str]:
    return {"CustomerId": customer_id, "CustomerAccountId": account_id}


async def _query_campaigns(
    log: Logger,
    http: HTTPSession,
    is_sandbox: bool,
    customer_id: str,
    account_id: str,
    campaign_type: str,
) -> list[Campaign]:
    """https://learn.microsoft.com/en-us/advertising/campaign-management-service/getcampaignsbyaccountid?view=bingads-13"""
    url = f"{campaign_management_url(is_sandbox)}/Campaigns/QueryByAccountId"
    body = {"AccountId": account_id, "CampaignType": campaign_type}
    response = CampaignsResponse.model_validate_json(
        await http.request(
            log,
            url,
            method="POST",
            json=body,
            headers=account_headers(customer_id, account_id),
        ),
        context=ParentIds({"AccountId": account_id}),
    )
    return by_id(response.Campaigns)


@dataclass(frozen=True)
class AccountContext:
    """An account the capture reads, with the CustomerId header that reaches it."""

    account: Account
    customer_id: str
    is_sandbox: bool

    @property
    def id(self) -> str:
        return self.account.Id

    def headers(self) -> dict[str, str]:
        return account_headers(self.customer_id, self.account.Id)


class AccountAccessError(RuntimeError):
    """One or more accounts couldn't be resolved or read. Carries every
    failure so they can be reported together."""

    def __init__(self, errors: list[str]):
        super().__init__("\n".join(errors))
        self.errors = errors


def _customer_id_candidates(
    account: Account, roles: list[CustomerRole]
) -> list[str]:
    """The CustomerId headers to try for an account, most likely first.

    Microsoft's docs disagree on which CustomerId reaches an account managed
    through a client link: the linking manager's (the role that lists it) or
    the account's owner (ParentCustomerId). For accounts the user's own
    customer owns, both are the same, and Microsoft ignores the header anyway
    (bruno/Campaigns/wrong customer id).
    """
    candidates: list[str] = []
    for role in roles:
        if account.Id in (role.AccountIds or []) or account.Id in (
            role.LinkedAccountIds or []
        ):
            candidates.append(role.CustomerId)
            break
    if account.ParentCustomerId not in candidates:
        candidates.append(account.ParentCustomerId)
    return candidates


async def _resolve_customer_id(
    log: Logger, http: HTTPSession, is_sandbox: bool, account: Account, candidates: list[str]
) -> str:
    """Return the first candidate CustomerId that can read the account.

    Each try is a cheap read with the headers the capture uses. Access-denied
    faults (105, 106) move on to the next candidate; anything else propagates.
    """
    last_error: HTTPError | None = None
    for customer_id in candidates:
        try:
            await _query_campaigns(log, http, is_sandbox, customer_id, account.Id, "Search")
            return customer_id
        except HTTPError as err:
            fault = fault_of(err)
            if fault is None or not (fault.codes() & ACCESS_DENIED_CODES):
                raise
            last_error = err

    assert last_error is not None
    raise last_error


class AccountDirectory:
    """The accounts a capture reads, discovered once per connector run.

    Discovery fails as a whole rather than returning a partial list: an
    account missing from one run would have its entity rows deleted
    downstream.
    """

    def __init__(self, http: HTTPSession, is_sandbox: bool, account_ids: list[str]):
        self._http = http
        self._is_sandbox = is_sandbox
        self._account_ids = account_ids
        self._lock = asyncio.Lock()
        self._accounts: list[AccountContext] | None = None

    async def accounts(self, log: Logger) -> list[AccountContext]:
        """The accounts to capture, in Id order. Raises `AccountAccessError`
        listing every account that couldn't be read."""
        async with self._lock:
            if self._accounts is None:
                self._accounts = await self._discover(log)
            return self._accounts

    async def _discover(self, log: Logger) -> list[AccountContext]:
        user = await query_user(log, self._http, self._is_sandbox)
        reachable = await search_accounts(log, self._http, self._is_sandbox, user.User.Id)

        if not reachable:
            raise AccountAccessError(
                ["The authenticated user can't access any Microsoft Advertising accounts."]
            )

        if self._account_ids:
            reachable_ids = {a.Id for a in reachable}
            unknown = [i for i in self._account_ids if i not in reachable_ids]
            if unknown:
                raise AccountAccessError(
                    [
                        f"The authenticated user can't access account IDs {', '.join(unknown)}. "
                        f"Accessible account IDs: {', '.join(a.Id for a in reachable)}. "
                        "Use numeric Account IDs, not 8-character account numbers."
                    ]
                )
            selected = [a for a in reachable if a.Id in set(self._account_ids)]
        else:
            selected = reachable

        roles = user.CustomerRoles
        semaphore = asyncio.Semaphore(MAX_CONCURRENT_ENTITY_REQUESTS)

        async def resolve(account: Account) -> AccountContext | str:
            async with semaphore:
                try:
                    customer_id = await _resolve_customer_id(
                        log,
                        self._http,
                        self._is_sandbox,
                        account,
                        _customer_id_candidates(account, roles),
                    )
                except HTTPError as err:
                    fault = fault_of(err)
                    if fault is None or not (fault.codes() & ACCESS_DENIED_CODES):
                        raise
                    return f"Account {account.Id} ({account.Name}) can't be read: {fault.describe()}"
                return AccountContext(
                    account=account, customer_id=customer_id, is_sandbox=self._is_sandbox
                )

        # Tasks, so that when one fails the rest are cancelled rather than
        # left running against a capture that is already failing.
        tasks = [asyncio.create_task(resolve(a)) for a in selected]
        try:
            results = await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        errors = [r for r in results if isinstance(r, str)]
        readable = [r for r in results if isinstance(r, AccountContext)]
        if errors:
            # Skipping an account would renumber every snapshot row after it,
            # so the user chooses what to leave out.
            if readable:
                errors.append(
                    "To capture only the accounts that can be read, set Account IDs to: "
                    f"{', '.join(c.id for c in readable)}."
                )
            raise AccountAccessError(errors)

        return readable


async def snapshot_accounts(
    directory: AccountDirectory, log: Logger
) -> AsyncGenerator[Account, None]:
    for context in await directory.accounts(log):
        yield context.account


@contextmanager
def _logged_failure(log: Logger, request: str, ids: dict[str, str]) -> Iterator[None]:
    """Log which account and parent a failed entity request was for. The
    request URLs carry no IDs, so the error alone doesn't say."""
    try:
        yield
    except HTTPError as err:
        fault = fault_of(err)
        log.error(
            "entity request failed",
            {"request": request, **ids, "detail": fault.describe() if fault else err.message},
        )
        raise


async def _campaigns(
    log: Logger, http: HTTPSession, context: AccountContext
) -> list[Campaign]:
    with _logged_failure(log, "campaigns", {"account_id": context.id}):
        return await _query_campaigns(
            log, http, context.is_sandbox, context.customer_id, context.id, ALL_CAMPAIGN_TYPES
        )


async def _child_request(
    log: Logger,
    http: HTTPSession,
    context: AccountContext,
    url: str,
    body: dict[str, Any],
    request: str,
    ids: dict[str, str],
    parent_gone: tuple[int, str],
) -> bytes | None:
    """The response to a query for a parent's children, or None when
    Microsoft says the parent no longer exists.

    A parent deleted after it was listed would otherwise fail the whole
    snapshot. Its children are left out, as they would be on the next run.
    """
    try:
        return await http.request(log, url, method="POST", json=body, headers=context.headers())
    except HTTPError as err:
        fault = fault_of(err)
        if fault is not None and fault.has(*parent_gone):
            log.warning(
                "parent no longer exists, skipping its children",
                {"request": request, **ids, "detail": fault.describe()},
            )
            return None
        log.error(
            "entity request failed",
            {"request": request, **ids, "detail": fault.describe() if fault else err.message},
        )
        raise


async def _ad_groups(
    log: Logger, http: HTTPSession, context: AccountContext, campaign: Campaign
) -> list[AdGroup]:
    """https://learn.microsoft.com/en-us/advertising/campaign-management-service/getadgroupsbycampaignid?view=bingads-13"""
    body = await _child_request(
        log,
        http,
        context,
        f"{campaign_management_url(context.is_sandbox)}/AdGroups/QueryByCampaignId",
        {"CampaignId": campaign.Id},
        "ad groups",
        {"account_id": context.id, "campaign_id": campaign.Id},
        INVALID_CAMPAIGN_ID,
    )
    if body is None:
        return []
    response = AdGroupsResponse.model_validate_json(
        body, context=ParentIds({"AccountId": context.id, "CampaignId": campaign.Id})
    )
    return by_id(response.AdGroups)


async def _ads(
    log: Logger, http: HTTPSession, context: AccountContext, ad_group: AdGroup
) -> list[Ad]:
    """https://learn.microsoft.com/en-us/advertising/campaign-management-service/getadsbyadgroupid?view=bingads-13"""
    body = await _child_request(
        log,
        http,
        context,
        f"{campaign_management_url(context.is_sandbox)}/Ads/QueryByAdGroupId",
        {"AdGroupId": ad_group.Id, "AdTypes": ALL_AD_TYPES},
        "ads",
        {"account_id": context.id, "campaign_id": ad_group.CampaignId, "ad_group_id": ad_group.Id},
        INVALID_AD_GROUP_ID,
    )
    if body is None:
        return []
    response = AdsResponse.model_validate_json(
        body,
        context=ParentIds(
            {
                "AccountId": context.id,
                "CampaignId": ad_group.CampaignId,
                "AdGroupId": ad_group.Id,
            }
        ),
    )
    return by_id(response.Ads)


async def _asset_groups(
    log: Logger, http: HTTPSession, context: AccountContext, campaign: Campaign
) -> list[AssetGroup]:
    """https://learn.microsoft.com/en-us/advertising/campaign-management-service/getassetgroupsbycampaignid?view=bingads-13"""
    body = await _child_request(
        log,
        http,
        context,
        f"{campaign_management_url(context.is_sandbox)}/AssetGroups/QueryByCampaignId",
        {"CampaignId": campaign.Id},
        "asset groups",
        {"account_id": context.id, "campaign_id": campaign.Id},
        INVALID_CAMPAIGN_ID,
    )
    if body is None:
        return []
    response = AssetGroupsResponse.model_validate_json(
        body, context=ParentIds({"AccountId": context.id, "CampaignId": campaign.Id})
    )
    if response.PartialErrors:
        raise RuntimeError(
            f"Asset groups for campaign {campaign.Id} couldn't be read: "
            + "; ".join(f"{e.Code} {e.ErrorCode or ''}: {e.Message or ''}" for e in response.PartialErrors)
        )
    return by_id(response.AssetGroups)


async def _in_order[P, T](
    fetch: Callable[[P], Awaitable[list[T]]], parents: Iterable[P]
) -> AsyncGenerator[T, None]:
    """Fetch each parent's children concurrently, yielding them in parent order."""

    async def gen() -> AsyncGenerator[Awaitable[list[T]], None]:
        for parent in parents:
            yield fetch(parent)

    async for items in buffer_ordered(gen(), MAX_CONCURRENT_ENTITY_REQUESTS):
        for item in items:
            yield item


# The entity snapshots share one row numbering across every account, so they
# must emit in a stable order: accounts by Id, then each parent's children by Id.


async def snapshot_campaigns(
    http: HTTPSession, directory: AccountDirectory, log: Logger
) -> AsyncGenerator[Campaign, None]:
    contexts = await directory.accounts(log)
    async for campaign in _in_order(functools.partial(_campaigns, log, http), contexts):
        yield campaign


async def snapshot_ad_groups(
    http: HTTPSession, directory: AccountDirectory, log: Logger
) -> AsyncGenerator[AdGroup, None]:
    for context in await directory.accounts(log):
        campaigns = await _campaigns(log, http, context)
        async for ad_group in _in_order(
            functools.partial(_ad_groups, log, http, context), campaigns
        ):
            yield ad_group


async def snapshot_ads(
    http: HTTPSession, directory: AccountDirectory, log: Logger
) -> AsyncGenerator[Ad, None]:
    for context in await directory.accounts(log):
        for campaign in await _campaigns(log, http, context):
            ad_groups = await _ad_groups(log, http, context, campaign)
            async for ad in _in_order(functools.partial(_ads, log, http, context), ad_groups):
                yield ad


async def snapshot_asset_groups(
    http: HTTPSession, directory: AccountDirectory, log: Logger
) -> AsyncGenerator[AssetGroup, None]:
    for context in await directory.accounts(log):
        # The endpoint only takes Performance Max campaigns, the only kind
        # with asset groups.
        campaigns = [
            c for c in await _campaigns(log, http, context) if c.CampaignType == "PerformanceMax"
        ]
        async for asset_group in _in_order(
            functools.partial(_asset_groups, log, http, context), campaigns
        ):
            yield asset_group
