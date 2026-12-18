"""Fakes shared by the unit tests: an in-memory Fleetio API and a connector
whose HTTP transport returns canned responses."""

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

from estuary_cdk.http import HTTPError, RateLimiter

from source_fleetio import Connector
from source_fleetio.models import EndpointConfig

API_BASE_URL = "http://fleetio.test/api"
INCREMENTAL_NAMES = [
    "accidents",
    "fuel_entries",
    "issues",
    "service_entries",
    "expense_entries",
    "purchase_orders",
    "vehicle_assignments",
    "submitted_inspection_forms",
]
NAMES = [*INCREMENTAL_NAMES, "vehicles", "contacts", "parts"]
# Fleetio reports times in the account's zone, e.g. `-07:00` for Pacific.
PACIFIC = timezone(timedelta(hours=-7))


def parse(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def fleetio_time(dt: datetime) -> str:
    return dt.astimezone(PACIFIC).isoformat(timespec="microseconds")


def config() -> EndpointConfig:
    return EndpointConfig.model_validate(
        {
            "account_token": "acct",
            "credentials": {"access_token": "key"},
            "api_base_url": API_BASE_URL,
        }
    )


class FakeFleetio:
    """In-memory API with opaque cursors and the documented page envelope.

    The tie order, cursor positions and permission errors are fixture
    choices, not promises about the live API.
    """

    def __init__(self, rows, forbidden=()):
        self.rows = rows
        self.forbidden = set(forbidden)
        self.requests = []
        self.urls = []
        self.cursors = {}
        self.cursor_ids = {}
        self.before_page = None

    def _check_access(self, url):
        path = url.rsplit("/", 1)[-1]
        if path in self.forbidden:
            raise HTTPError("Forbidden", 403)

    async def request(self, log, url, params=None, headers=None, **kwargs):
        self.urls.append(url)
        self._check_access(url)
        self.requests.append(dict(params))
        assert 1 <= params["per_page"] <= 100
        assert headers == {
            "Account-Token": "acct",
            "X-Api-Version": "2025-05-05",
            "Accept": "application/json",
        }
        if "start_cursor" in params and self.before_page:
            self.before_page(params["start_cursor"])

        def key(r):
            if "sort[updated_at]" in params:
                assert params["sort[updated_at]"] == "asc"
                return (parse(r["updated_at"]), -r["id"])
            return (r["id"],)

        rows = sorted(self.rows, key=key)
        ops = {
            "gt": lambda v, b: v > b,
            "gte": lambda v, b: v >= b,
            "lt": lambda v, b: v < b,
            "lte": lambda v, b: v <= b,
        }
        for op, test in ops.items():
            bound = params.get(f"filter[updated_at][{op}]")
            if bound is not None:
                rows = [r for r in rows if test(parse(r["updated_at"]), parse(bound))]

        if "start_cursor" in params:
            after = self.cursors[params["start_cursor"]]
            rows = [r for r in rows if key(r) >= after]

        page, rest = rows[: params["per_page"]], rows[params["per_page"] :]
        next_cursor = None
        if rest:
            n = rest[0]
            next_cursor = f"opaque:/page {len(self.cursors) + 1}+=?"
            self.cursors[next_cursor] = key(n)
            self.cursor_ids[next_cursor] = n["id"]

        return json.dumps(
            {
                "records": page,
                "current_cursor": params.get("start_cursor"),
                "next_cursor": next_cursor,
                "per_page": params["per_page"],
                "estimated_remaining_count": len(rest),
                "filtered_by": {
                    k: v for k, v in params.items() if k.startswith("filter[")
                },
                "sorted_by": {"updated_at": "asc"}
                if "sort[updated_at]" in params
                else {},
            }
        ).encode()


class FakeResponse:
    def __init__(self, status=200, headers=None):
        self.status = status
        self.headers = headers or {}
        self.request_info = SimpleNamespace(url=API_BASE_URL)
        self.content_type = "application/json"
        self.read = AsyncMock(return_value=b"denied")
        self.release = AsyncMock()
        self.content = SimpleNamespace(iter_any=self.body)

    async def body(self):
        yield b'{"records": [], "next_cursor": null}'

    def raise_for_status(self):
        assert self.status < 400


def connector(*responses):
    instance = Connector()
    instance.inner = SimpleNamespace(request=AsyncMock(side_effect=responses))
    instance.rate_limiter = RateLimiter()
    instance.rate_limiter.delay = 0.0
    return instance
