"""An in-memory stand-in for Rivo's list endpoints.

Paging, limits, sorting and the missing `next` link on the last page follow what
the real API returned, as do the `applied_at` and `updated_at` filters.
"""

import json
import operator
from datetime import datetime
from typing import Any
from urllib.parse import urlparse

MAX_LIMIT = 250


class FakeRivo:
    def __init__(self, tables: dict[str, dict[int, dict[str, Any]]]):
        self.tables = tables
        self.requests: list[tuple[str, dict[str, str]]] = []

    def respond(self, path: str, raw_params: dict[str, Any]) -> bytes:
        params = {k: str(v) for k, v in raw_params.items()}
        self.requests.append((path, params))
        rows = sorted(self.tables[path].items())

        for field in ("applied_at", "updated_at"):
            for name, keep in (("gte", operator.ge), ("lt", operator.lt)):
                if bound := params.get(f"filters[{field}][{name}]"):
                    at = datetime.fromisoformat(bound)
                    rows = [
                        r for r in rows if keep(datetime.fromisoformat(r[1][field]), at)
                    ]

        if "pagination[since_id]" in params:
            since = int(params["pagination[since_id]"])
            limit = min(int(params["pagination[limit]"]), MAX_LIMIT)
            rows = [r for r in rows if r[0] > since]
        else:
            limit = int(params["pagination[per_page]"])
            if params.get("sort[order_direction]") == "desc":
                rows.reverse()

        page = rows[:limit]
        links = {"self": path}
        if len(rows) > limit:
            links["next"] = f"{path}?pagination[since_id]={page[-1][0]}"
        return json.dumps(
            {
                "data": [{"type": path, "id": i, "attributes": a} for i, a in page],
                "links": links,
            }
        ).encode()

    async def request(
        self, log, url: str, params: dict[str, Any] | None = None
    ) -> bytes:
        return self.respond(urlparse(url).path.rsplit("/", 1)[-1], params or {})
