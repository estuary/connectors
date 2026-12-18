"""Deterministic Fleetio fixture. All records and credentials are made up."""

import json
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit


HEADERS = {
    "Authorization": "Token fixture-api-key",
    "Account-Token": "fixture-account-token",
    "X-Api-Version": "2025-05-05",
    "Accept": "application/json",
}
START = datetime(2024, 1, 1, tzinfo=UTC)
FORBIDDEN = {
    "issues", "service_entries", "expense_entries", "purchase_orders",
    "vehicle_assignments", "submitted_inspection_forms",
}
RECORDS = {
    "accidents": [
        {"id": 0, "canary": "before-start-date", "updated_at": "2019-01-01T00:00:00Z"},
        *[
            {
                "id": i,
                "canary": f"accident-{i}",
                # IDs 100 and 101 share a timestamp across the last two pages.
                "updated_at": (START + timedelta(seconds=min(i, 100))).isoformat(),
                "vehicle_id": 201,
            }
            for i in range(1, 102)
        ],
    ],
    "fuel_entries": [
        {"id": 501, "updated_at": START.isoformat(), "cost": "23.50"},
        {"id": 502, "updated_at": START.isoformat(), "cost": None},
    ],
    **{
        name: [
            {"id": first_id, "canary": f"{name}-original", "updated_at": "2019-01-01T00:00:00Z"},
            {"id": first_id + 1, "canary": f"{name}-unchanged", "updated_at": "2019-01-01T00:00:00Z"},
        ]
        for name, first_id in (("vehicles", 201), ("contacts", 301), ("parts", 401))
    },
}
RECORDS["accidents"][1].update(
    details={"cost": 12.5, "count": 3, "injuries": None},
    labels=["fixture", False, 7],
)


def timestamp(value):
    result = datetime.fromisoformat(value)
    if result.tzinfo is None:
        raise ValueError("timestamps must have a timezone")
    return result


def page(name, query):
    params = {key: values[0] for key, values in query.items()}
    if any(len(values) != 1 for values in query.values()):
        raise ValueError("duplicate query parameter")
    allowed = {"per_page", "start_cursor"}
    backfill = {"filter[updated_at][gte]", "filter[updated_at][lt]", "sort[updated_at]"}
    incremental = {"filter[updated_at][gt]", "filter[updated_at][lte]", "sort[updated_at]"}
    if name in ("accidents", "fuel_entries"):
        filters = set(params) - allowed
        if filters and filters not in (backfill, incremental):
            raise ValueError("expected a complete update window")
        allowed |= backfill | incremental
    if set(params) - allowed:
        raise ValueError("unsupported query parameter")

    per_page = int(params.get("per_page", "50"))
    if not 1 <= per_page <= 100:
        raise ValueError("per_page must be between 1 and 100")
    rows = RECORDS[name]
    comparisons = {
        "gt": lambda value, bound: value > bound,
        "gte": lambda value, bound: value >= bound,
        "lt": lambda value, bound: value < bound,
        "lte": lambda value, bound: value <= bound,
    }
    for op, compare in comparisons.items():
        if bound := params.get(f"filter[updated_at][{op}]"):
            rows = [row for row in rows if compare(timestamp(row["updated_at"]), timestamp(bound))]
    if "sort[updated_at]" in params:
        if params["sort[updated_at]"] != "asc":
            raise ValueError("expected ascending updated_at sort")
        rows = sorted(rows, key=lambda row: (timestamp(row["updated_at"]), row["id"]))

    # Tokens deliberately contain characters that must survive URL encoding.
    cursors = {f"opaque:{name}/page={offset} +?": offset for offset in range(1, len(rows))}
    current_cursor = params.get("start_cursor")
    if current_cursor is not None and current_cursor not in cursors:
        raise ValueError("unknown cursor")
    offset = cursors[current_cursor] if current_cursor is not None else 0
    end = offset + per_page
    next_cursor = f"opaque:{name}/page={end} +?" if end < len(rows) else None
    return {
        "records": rows[offset:end],
        "current_cursor": current_cursor,
        "next_cursor": next_cursor,
        "per_page": per_page,
        "estimated_remaining_count": max(0, len(rows) - end),
        "filtered_by": {key: value for key, value in params.items() if key.startswith("filter[")},
        "sorted_by": {"updated_at": "asc"} if "sort[updated_at]" in params else {},
    }


class Handler(BaseHTTPRequestHandler):
    def respond(self, status, body):
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/_health":
            self.respond(200, {"status": "ok"})
            return
        name = url.path.removeprefix("/api/")
        if not url.path.startswith("/api/") or (name not in RECORDS and name not in FORBIDDEN):
            self.respond(404, {"error": "unknown endpoint"})
            return
        for key, value in HEADERS.items():
            if self.headers.get(key) != value:
                status = 401 if key in ("Authorization", "Account-Token") else 400
                self.respond(status, {"error": f"invalid {key}"})
                return
        if name in FORBIDDEN:
            self.respond(403, {"error": "forbidden"})
            return
        try:
            response = page(name, parse_qs(url.query, keep_blank_values=True))
        except ValueError as err:
            self.respond(400, {"error": str(err)})
            return
        self.respond(200, response)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
