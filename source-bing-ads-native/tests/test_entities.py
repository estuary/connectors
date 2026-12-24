"""Offline tests for validation, account discovery and the entity snapshots.

A stub session answers each endpoint with canned JSON shaped after
Microsoft's REST responses, so edge cases the sandbox can't produce are
covered too.
"""

import asyncio
import json
import re
from datetime import UTC, datetime, timedelta
from logging import getLogger
from typing import Any, Callable, cast

import pytest
from estuary_cdk.http import HTTPError, HTTPSession
from estuary_cdk.rate_limiter import AdaptiveDelayRateLimiter
from source_bing_ads_native.api import (
    AccountAccessError,
    AccountDirectory,
    customer_management_url,
    snapshot_accounts,
    snapshot_ad_groups,
    snapshot_ads,
    snapshot_asset_groups,
    snapshot_campaigns,
    token_exchange_scope,
)
from source_bing_ads_native.errors import CredentialsRejected, should_retry
from source_bing_ads_native.models import BingAdsOAuth2Credentials, EndpointConfig
from source_bing_ads_native.resources import validate_credentials
from source_bing_ads_native.http import BingAdsHTTPMixin, with_developer_token

LOG = getLogger(__name__)

Handler = Callable[[dict[str, Any], dict[str, str]], Any]


def _fault(code: int, error_code: str = "") -> bytes:
    """A fault body in the shape the sandbox returns. An auth fault (105) is
    an AdApiFaultDetail with `Errors` (bruno: Customer Management/user query);
    any other is an ApiFaultDetail with `OperationErrors` (bruno: Campaigns/
    unreachable account, Ad Groups/missing campaign). Faults 0, 117 and 207
    were never recorded, so their shape follows the docs."""
    error = {"Code": code, "ErrorCode": error_code, "Message": "nope"}
    if code == 105:
        return json.dumps({"TrackingId": "tracking-1", "Type": "AdApiFaultDetail", "Errors": [error]}).encode()
    return json.dumps(
        {"TrackingId": "tracking-1", "Type": "ApiFaultDetail", "BatchErrors": [], "OperationErrors": [error]}
    ).encode()


# The status each fault was recorded with; unrecorded ones use 400.
FAULT_STATUS = {105: 401, 106: 403}


def _http_error(code: int) -> HTTPError:
    status = FAULT_STATUS.get(code, 400)
    return HTTPError(f"Encountered HTTP error status {status}.", status, _fault(code))


class StubSession:
    """Routes each POST by its path suffix to a handler returning a JSON body.

    `delays` holds out responses for a path suffix and body value, so tests
    can force concurrent requests to finish out of order."""

    def __init__(self, handlers: dict[str, Handler], delays: dict[str, float] | None = None):
        self.handlers = handlers
        self.delays = delays or {}
        self.calls: list[tuple[str, dict[str, Any], dict[str, str]]] = []

    async def request(
        self,
        log: Any,
        url: str,
        method: str = "GET",
        json: Any = None,
        headers: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> bytes:
        suffix = next(s for s in self.handlers if url.endswith(s))
        self.calls.append((suffix, json, headers or {}))
        delay = self.delays.get(f"{suffix}:{next(iter((json or {}).values()), '')}")
        if delay:
            await asyncio.sleep(delay)
        result = self.handlers[suffix](json, headers or {})
        if isinstance(result, HTTPError):
            raise result
        return _encode(result)


def _session(handlers: dict[str, Handler], delays: dict[str, float] | None = None) -> Any:
    """A StubSession typed loosely enough to stand in for an HTTPSession."""
    return cast(HTTPSession, StubSession(handlers, delays))


def _encode(value: Any) -> bytes:
    return json.dumps(value).encode()


def _account(id: str, parent: str = "900") -> dict[str, Any]:
    return {"Id": id, "Name": f"acct-{id}", "ParentCustomerId": parent, "TimeZone": "Arizona"}


def _user(roles: list[dict[str, Any]] | None = None) -> Handler:
    return lambda body, headers: {
        "User": {"Id": "42"},
        "CustomerRoles": roles if roles is not None else [{"CustomerId": "900", "AccountIds": None, "LinkedAccountIds": None}],
    }


def _accounts(*accounts: dict[str, Any]) -> Handler:
    return lambda body, headers: {"Accounts": list(accounts)}


def _campaigns(
    by_account: dict[str, list[str]], types: dict[str, str] | None = None
) -> Handler:
    return lambda body, headers: {
        "Campaigns": [
            {"Id": i, "Name": f"c{i}", "CampaignType": (types or {}).get(i, "Search")}
            for i in by_account[body["AccountId"]]
        ]
    }


@pytest.mark.asyncio
async def test_accounts_are_deduplicated_and_ordered_by_id():
    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("30"), _account("4"), _account("30")),
            "/Campaigns/QueryByAccountId": _campaigns({"4": [], "30": []}),
        }
    )
    directory = AccountDirectory(http, False, [])

    ids = [a.Id async for a in snapshot_accounts(directory, LOG)]

    assert ids == ["4", "30"]


@pytest.mark.asyncio
async def test_accounts_are_discovered_once_per_run():
    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1")),
            "/Campaigns/QueryByAccountId": _campaigns({"1": []}),
        }
    )
    directory = AccountDirectory(http, False, [])

    await asyncio.gather(directory.accounts(LOG), directory.accounts(LOG))

    assert [c[0] for c in http.calls].count("/User/Query") == 1


@pytest.mark.asyncio
async def test_unknown_account_ids_are_reported_with_the_accessible_ones():
    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1"), _account("2")),
        }
    )

    with pytest.raises(AccountAccessError) as err:
        await AccountDirectory(http, False, ["2", "777"]).accounts(LOG)

    assert "777" in err.value.errors[0]
    assert "Accessible account IDs: 1, 2" in err.value.errors[0]


@pytest.mark.asyncio
async def test_no_reachable_accounts_fails():
    http = _session({"/User/Query": _user(), "/Accounts/Search": _accounts()})

    with pytest.raises(AccountAccessError, match="can't access any"):
        await AccountDirectory(http, False, []).accounts(LOG)


@pytest.mark.asyncio
async def test_linked_account_falls_back_to_its_owner_customer_id():
    # Account 2 is reached through a client link held by customer 500, but
    # (in this scenario) only its owner's CustomerId, 900, can read it.
    def campaigns(body: dict[str, Any], headers: dict[str, str]) -> Any:
        if body["AccountId"] == "2" and headers["CustomerId"] == "500":
            return _http_error(106)
        return {"Campaigns": []}

    http = _session(
        {
            "/User/Query": _user(
                [
                    {"CustomerId": "900", "AccountIds": ["1"], "LinkedAccountIds": None},
                    {"CustomerId": "500", "AccountIds": [], "LinkedAccountIds": ["2"]},
                ]
            ),
            "/Accounts/Search": _accounts(_account("1"), _account("2")),
            "/Campaigns/QueryByAccountId": campaigns,
        }
    )

    contexts = await AccountDirectory(http, False, []).accounts(LOG)

    assert [(c.id, c.customer_id) for c in contexts] == [("1", "900"), ("2", "900")]


@pytest.mark.asyncio
async def test_every_unreadable_account_is_reported_together():
    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1"), _account("2"), _account("3")),
            "/Campaigns/QueryByAccountId": lambda body, headers: (
                {"Campaigns": []} if body["AccountId"] == "2" else _http_error(106)
            ),
        }
    )

    with pytest.raises(AccountAccessError) as err:
        await AccountDirectory(http, False, []).accounts(LOG)

    assert len(err.value.errors) == 3
    assert "Account 1" in err.value.errors[0] and "TrackingId tracking-1" in err.value.errors[0]
    assert "Account 3" in err.value.errors[1]
    # The fix: list only the readable accounts.
    assert err.value.errors[2].endswith("set Account IDs to: 2.")


@pytest.mark.asyncio
async def test_other_errors_fail_discovery():
    # Only access-denied faults mark an account unreadable. Anything else,
    # such as a call-rate fault that outlasts its retries, fails as itself.
    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1")),
            "/Campaigns/QueryByAccountId": lambda body, headers: _http_error(117),
        }
    )

    with pytest.raises(HTTPError, match="400"):
        await AccountDirectory(http, False, []).accounts(LOG)


@pytest.mark.asyncio
async def test_rejected_credentials_say_to_reauthenticate_at_run_time():
    http = _session({"/User/Query": lambda body, headers: _http_error(105)})

    with pytest.raises(CredentialsRejected, match="re-authenticate"):
        await AccountDirectory(http, False, []).accounts(LOG)


@pytest.mark.asyncio
async def test_a_failed_account_check_cancels_the_others():
    finished: list[str] = []

    def campaigns(body: dict[str, Any], headers: dict[str, str]) -> Any:
        if body["AccountId"] == "1":
            return _http_error(117)
        finished.append(body["AccountId"])
        return {"Campaigns": []}

    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1"), _account("2")),
            "/Campaigns/QueryByAccountId": campaigns,
        },
        # Account 2's check is still waiting when account 1's fails.
        delays={"/Campaigns/QueryByAccountId:2": 0.05},
    )

    with pytest.raises(HTTPError):
        await AccountDirectory(http, False, []).accounts(LOG)
    await asyncio.sleep(0.1)

    assert finished == []


@pytest.mark.asyncio
async def test_failed_entity_requests_log_the_account_and_parent(caplog: pytest.LogCaptureFixture):
    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1")),
            "/Campaigns/QueryByAccountId": _campaigns({"1": ["10"]}),
            "/AdGroups/QueryByCampaignId": lambda body, headers: _http_error(117),
        }
    )

    with pytest.raises(HTTPError):
        [g async for g in snapshot_ad_groups(http, AccountDirectory(http, False, []), LOG)]

    [record] = [r for r in caplog.records if r.levelname == "ERROR"]
    fields: Any = record.args
    assert fields["request"] == "ad groups"
    assert fields["account_id"] == "1" and fields["campaign_id"] == "10"
    assert "117" in fields["detail"] and "TrackingId tracking-1" in fields["detail"]


@pytest.mark.asyncio
async def test_children_of_a_vanished_parent_are_skipped(caplog: pytest.LogCaptureFixture):
    # Campaign 9 and ad group 101 are deleted after they were listed.
    def gone(code: int, name: str) -> HTTPError:
        return HTTPError("Encountered HTTP error status 400.", 400, _fault(code, name))

    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1")),
            "/Campaigns/QueryByAccountId": _campaigns({"1": ["10", "9"]}),
            "/AdGroups/QueryByCampaignId": lambda body, headers: (
                gone(1100, "CampaignServiceInvalidCampaignId")
                if body["CampaignId"] == "9"
                else {"AdGroups": [{"Id": "101"}, {"Id": "102"}]}
            ),
            "/Ads/QueryByAdGroupId": lambda body, headers: (
                gone(1201, "CampaignServiceInvalidAdGroupId")
                if body["AdGroupId"] == "101"
                else {"Ads": [{"Id": "5", "Type": "ResponsiveSearch"}]}
            ),
        }
    )
    directory = AccountDirectory(http, False, [])

    ads = [(a.CampaignId, a.AdGroupId, a.Id) async for a in snapshot_ads(http, directory, LOG)]

    assert ads == [("10", "102", "5")]
    warnings = [r.args for r in caplog.records if r.levelname == "WARNING"]
    fields: Any = warnings
    assert [(w["request"], w.get("campaign_id"), w.get("ad_group_id")) for w in fields] == [
        ("ad groups", "9", None),
        ("ads", "10", "101"),
    ]


@pytest.mark.asyncio
async def test_unchanged_data_snapshots_the_same_whatever_order_responses_arrive():
    # The CDK hashes each snapshot pass and emits nothing when the hash is
    # unchanged, so two passes over the same data must yield the same rows.
    def handlers() -> dict[str, Handler]:
        return {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("2"), _account("1")),
            "/Campaigns/QueryByAccountId": _campaigns({"1": ["10", "9"], "2": ["7"]}),
            "/AdGroups/QueryByCampaignId": lambda body, headers: {
                "AdGroups": [{"Id": f"{body['CampaignId']}{n}"} for n in ("2", "1")]
            },
            "/Ads/QueryByAdGroupId": lambda body, headers: {
                "Ads": [{"Id": f"{body['AdGroupId']}{n}", "Type": "ResponsiveSearch"} for n in ("1", "0")]
            },
        }

    async def snapshot(delays: dict[str, float]) -> list[dict[str, Any]]:
        http = _session(handlers(), delays)
        directory = AccountDirectory(http, False, [])
        return [a.model_dump() async for a in snapshot_ads(http, directory, LOG)]

    first = await snapshot({"/AdGroups/QueryByCampaignId:9": 0.05})
    second = await snapshot({"/Ads/QueryByAdGroupId:101": 0.05, "/Campaigns/QueryByAccountId:2": 0.05})

    assert first == second and len(first) == 12


@pytest.mark.asyncio
async def test_campaigns_emit_in_account_then_campaign_order_despite_concurrency():
    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1"), _account("2")),
            "/Campaigns/QueryByAccountId": _campaigns({"1": ["30", "4"], "2": ["7"]}),
        },
        # Account 1's full campaign query finishes last.
        delays={"/Campaigns/QueryByAccountId:1": 0.05},
    )
    directory = AccountDirectory(http, False, [])

    campaigns = [(c.AccountId, c.Id) async for c in snapshot_campaigns(http, directory, LOG)]

    assert campaigns == [("1", "4"), ("1", "30"), ("2", "7")]
    full_queries = [b for s, b, _ in http.calls if s.endswith("QueryByAccountId") and b["CampaignType"] != "Search"]
    assert all("PerformanceMax" in b["CampaignType"] for b in full_queries)


@pytest.mark.asyncio
async def test_ad_groups_and_ads_carry_parent_ids_in_order():
    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1")),
            "/Campaigns/QueryByAccountId": _campaigns({"1": ["10", "9"]}),
            "/AdGroups/QueryByCampaignId": lambda body, headers: {
                "AdGroups": [{"Id": f"{body['CampaignId']}{n}"} for n in ("2", "1")]
            },
            "/Ads/QueryByAdGroupId": lambda body, headers: {
                "Ads": [
                    {
                        "Id": f"{body['AdGroupId']}0",
                        "Type": "ResponsiveSearch",
                        "Headlines": [
                            {"Asset": {"Id": "5", "Text": "hi"}, "AssetPerformanceLabel": "Good"}
                        ],
                    }
                ]
            },
        },
        delays={"/AdGroups/QueryByCampaignId:9": 0.05},
    )
    directory = AccountDirectory(http, False, [])

    ad_groups = [
        (g.CampaignId, g.Id) async for g in snapshot_ad_groups(http, directory, LOG)
    ]
    ads = [a async for a in snapshot_ads(http, directory, LOG)]

    assert ad_groups == [("9", "91"), ("9", "92"), ("10", "101"), ("10", "102")]
    assert [(a.CampaignId, a.AdGroupId, a.Id) for a in ads] == [
        ("9", "91", "910"),
        ("9", "92", "920"),
        ("10", "101", "1010"),
        ("10", "102", "1020"),
    ]
    assert all(a.AccountId == "1" for a in ads)
    headline = ads[0].model_dump()["Headlines"][0]
    assert headline == {"Asset": {"Id": "5", "Text": "hi"}, "AssetPerformanceLabel": "Good"}


@pytest.mark.asyncio
async def test_asset_group_partial_errors_fail_the_snapshot():
    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1")),
            "/Campaigns/QueryByAccountId": _campaigns({"1": ["10"]}, types={"10": "PerformanceMax"}),
            "/AssetGroups/QueryByCampaignId": lambda body, headers: {
                "AssetGroups": [],
                "PartialErrors": [{"Code": 1100, "ErrorCode": "CampaignServiceInvalidCampaignId", "Message": "nope"}],
            },
        },
    )
    directory = AccountDirectory(http, False, [])

    with pytest.raises(RuntimeError, match="campaign 10 couldn't be read"):
        [g async for g in snapshot_asset_groups(http, directory, LOG)]
    ads_calls = [(b, h) for s, b, h in http.calls if s == "/Ads/QueryByAdGroupId"]
    assert all(h == {"CustomerId": "900", "CustomerAccountId": "1"} for _, h in ads_calls)
    assert all("ResponsiveSearch" in b["AdTypes"] for b, _ in ads_calls)


@pytest.mark.asyncio
async def test_asset_groups_come_only_from_performance_max_campaigns():
    http = _session(
        {
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1")),
            "/Campaigns/QueryByAccountId": _campaigns(
                {"1": ["10", "9", "8"]}, types={"10": "PerformanceMax", "8": "PerformanceMax"}
            ),
            "/AssetGroups/QueryByCampaignId": lambda body, headers: {
                "AssetGroups": [
                    {
                        "Id": f"{body['CampaignId']}{n}",
                        "Headlines": [
                            {"Asset": {"Id": "5", "Text": "hi"}, "AssetPerformanceLabel": "Good"}
                        ],
                    }
                    for n in ("2", "1")
                ],
                "PartialErrors": [],
            },
        },
        delays={"/AssetGroups/QueryByCampaignId:8": 0.05},
    )
    directory = AccountDirectory(http, False, [])

    groups = [g async for g in snapshot_asset_groups(http, directory, LOG)]

    assert [(g.AccountId, g.CampaignId, g.Id) for g in groups] == [
        ("1", "8", "81"),
        ("1", "8", "82"),
        ("1", "10", "101"),
        ("1", "10", "102"),
    ]
    # Campaign 9 is a Search campaign, which the endpoint doesn't accept.
    asked = [b["CampaignId"] for s, b, _ in http.calls if s == "/AssetGroups/QueryByCampaignId"]
    assert sorted(asked) == ["10", "8"]
    headline = groups[0].model_dump()["Headlines"][0]
    assert headline == {"Asset": {"Id": "5", "Text": "hi"}, "AssetPerformanceLabel": "Good"}


@pytest.mark.parametrize(
    "body, attempt, expected",
    [
        (_fault(0, "InternalError"), 1, True),
        (_fault(0, "InternalError"), 8, False),
        (_fault(117, "CallRateExceeded"), 7, True),
        (_fault(117, "CallRateExceeded"), 8, False),
        (_fault(207, "ConcurrentRequestOverLimit"), 1, True),
        # 207 is reused for an unrelated address error.
        (_fault(207, "InvalidAddress"), 1, False),
        (_fault(105, "InvalidCredentials"), 1, False),
        (b"<html>Bad Gateway</html>", 1, True),
        (b"<html>Bad Gateway</html>", 8, False),
        # JSON that isn't a fault, such as a gateway's own error body.
        (b'{"message": "Service Unavailable"}', 1, True),
    ],
)
def test_should_retry_throttling_and_internal_errors(body: bytes, attempt: int, expected: bool):
    assert should_retry(LOG, 500, None, body, attempt) is expected  # type: ignore[arg-type]


def test_authenticated_request_needs_developer_token():
    with pytest.raises(RuntimeError):
        with_developer_token(None, None, with_token=True)
    assert with_developer_token(None, None, with_token=False) is None

    assert with_developer_token("token", {"CustomerId": "1"}, with_token=True) == {
        "CustomerId": "1",
        "DeveloperToken": "token",
    }


class _FakeResponse:
    """Just enough of an aiohttp response for HTTPMixin._request_stream."""

    def __init__(self, status: int, body: bytes):
        self.status = status
        self.body = body
        self.headers: dict[str, str] = {}
        self.content_type = "application/json"
        self.request_info = type("RequestInfo", (), {"url": "https://example/"})()
        self.content = self

    async def read(self) -> bytes:
        return self.body

    async def release(self) -> None:
        pass

    def raise_for_status(self) -> None:
        pass

    async def iter_any(self):
        yield self.body


@pytest.mark.asyncio
async def test_requests_go_through_the_cdk_with_developer_token_and_fault_retries(
    monkeypatch: pytest.MonkeyPatch,
):
    # Runs the real HTTPMixin request path; only the connection is faked.
    import estuary_cdk.http as cdk_http

    monkeypatch.setattr(cdk_http, "SERVER_ERROR_INITIAL_BACKOFF", 0)
    responses = [_FakeResponse(500, _fault(117, "CallRateExceeded")), _FakeResponse(200, b"{}")]
    sent: list[tuple[str, bool, dict[str, Any]]] = []

    async def connect(
        log: Any,
        url: str,
        method: str,
        params: Any,
        json: Any,
        form: Any,
        with_token: bool,
        headers: dict[str, Any],
        timeout: Any,
    ) -> _FakeResponse:
        sent.append((url, with_token, headers))
        return responses.pop(0) if responses else _FakeResponse(200, b"{}")

    http = BingAdsHTTPMixin()
    http.rate_limiter = AdaptiveDelayRateLimiter()
    http.developer_token = "token"
    monkeypatch.setattr(http, "_establish_connection_and_get_response", connect)

    body = await http.request(LOG, "https://api/x", method="POST", json={}, headers={"CustomerId": "1"})

    # The call-rate fault was retried, and both tries carried the developer token.
    assert body == b"{}"
    assert [h for _, _, h in sent] == [{"CustomerId": "1", "DeveloperToken": "token"}] * 2

    # A signed download URL goes without the developer token.
    sent.clear()
    await http.request_stream(LOG, "https://blob/x", with_token=False)
    assert sent == [("https://blob/x", False, {})]


@pytest.mark.parametrize(
    "is_sandbox, host, scope",
    [
        (False, "clientcenter.api.bingads.microsoft.com", "https://ads.microsoft.com/"),
        (True, "clientcenter.api.sandbox.bingads.microsoft.com", "https://si.ads.microsoft.com/"),
    ],
)
def test_sandbox_picks_hosts_and_token_scope(is_sandbox: bool, host: str, scope: str):
    # The sandbox rejects production-scoped tokens, so the refresh scope has to
    # follow the hosts.
    assert customer_management_url(is_sandbox).startswith(f"https://{host}/")
    assert token_exchange_scope(is_sandbox).startswith(scope)


@pytest.mark.asyncio
@pytest.mark.parametrize("expires_in, exchanges", [(timedelta(hours=-1), 1), (timedelta(hours=1), 0)])
async def test_validate_exchanges_only_an_expired_access_token(expires_in: timedelta, exchanges: int):
    http = _session(
        {
            "/oauth2/v2.0/token": lambda body, headers: {
                "access_token": "fresh",
                "expires_in": 3599,
                "refresh_token": "rotated",
            },
            "/User/Query": _user(),
            "/Accounts/Search": _accounts(_account("1")),
            "/Campaigns/QueryByAccountId": _campaigns({"1": []}),
        }
    )
    config = EndpointConfig.model_validate(
        {
            "credentials": {
                "credentials_title": "OAuth Credentials",
                "client_id": "id",
                "client_secret": "secret",
                "refresh_token": "stored",
                "developer_token": "token",
                "access_token": "stored",
                "access_token_expires_at": (datetime.now(tz=UTC) + expires_in).isoformat(),
            }
        }
    )

    await validate_credentials(LOG, http, config)

    assert sum(1 for s, _, _ in http.calls if s == "/oauth2/v2.0/token") == exchanges
    assert config.credentials.access_token == ("fresh" if exchanges else "stored")
    # Saving a rotated refresh token is left to capture startup.
    assert config.credentials.refresh_token == "stored"


@pytest.mark.asyncio
async def test_validate_reports_rejected_credentials():
    from estuary_cdk.flow import ValidationError

    http = _session({"/User/Query": lambda body, headers: _http_error(105)})
    config = EndpointConfig.model_validate(
        {
            "credentials": {
                "credentials_title": "OAuth Credentials",
                "client_id": "id",
                "client_secret": "secret",
                "refresh_token": "stored",
                "developer_token": "token",
                "access_token": "stored",
                "access_token_expires_at": (datetime.now(tz=UTC) + timedelta(hours=1)).isoformat(),
            }
        }
    )

    with pytest.raises(ValidationError, match="re-authenticate"):
        await validate_credentials(LOG, http, config)


def test_the_web_app_can_finish_a_sign_in_without_the_developer_token():
    # The web app counts a sign-in as finished only when every required
    # credentials field has a value. Flow adds the developer token later, when
    # the config is encrypted, so it must not be required. A default would be
    # filled into the form as an empty token.
    schema = BingAdsOAuth2Credentials.model_json_schema()

    assert "developer_token" not in schema["required"]
    assert "default" not in schema["properties"]["developer_token"]
    assert schema["properties"]["developer_token"]["secret"] is True


@pytest.mark.parametrize(
    "start_date, accepted",
    [
        ("2026-01-15T00:00:00Z", True),
        ("2026-01-15T00:00:00.123Z", True),
        ("2026-01-15T00:00:00+02:00", True),
        ("2026-01-15", False),
        ("2026-01-15T00:00:00", False),
        ("2026-01-15 00:00:00Z", False),
    ],
)
def test_the_web_app_form_checks_the_start_date_format(start_date: str, accepted: bool):
    # The web app's form checks `pattern` but not `format`, so only a pattern
    # stops a date with no time before the config is saved.

    pattern = EndpointConfig.model_json_schema()["properties"]["start_date"]["pattern"]

    assert bool(re.search(pattern, start_date)) is accepted


@pytest.mark.asyncio
async def test_validate_refuses_a_missing_developer_token():
    from estuary_cdk.flow import ValidationError

    http = _session({})
    config = EndpointConfig.model_validate(
        {
            "credentials": {
                "credentials_title": "OAuth Credentials",
                "client_id": "id",
                "client_secret": "secret",
                "refresh_token": "stored",
                "access_token": "stored",
                "access_token_expires_at": (datetime.now(tz=UTC) + timedelta(hours=1)).isoformat(),
            }
        }
    )

    with pytest.raises(ValidationError, match="developer token is missing"):
        await validate_credentials(LOG, http, config)
    # Nothing is sent to Microsoft without the token.
    assert http.calls == []
