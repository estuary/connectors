"""Local Salesforce REST subset for materialization previews."""

import json
import re
from collections import Counter
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit

API = "/services/data/v62.0"
COLLECTIONS = API + "/composite/sobjects"
KEY = "External_Key__c"
NUMBER = "Number_Key__c"
EMAIL = "Email_Key__c"
KEYS = (KEY, NUMBER, EMAIL)
PREFIXES = {"Account": "001", "Item__c": "a01", "Child__c": "a02"}
DELETED = "Deleted__c"
# Java's Character.isWhitespace excludes four characters Python would strip.
TEXT_SPACE = r"[^\S\u0085\u00a0\u2007\u202f]"


def text_key(value):
    return re.sub(f"^{TEXT_SPACE}+|{TEXT_SPACE}+$", "", value).replace("\n", " ")


def match_key(name, field, value):
    if value is None:
        return None
    if field == NUMBER:
        return float(value)
    if field == EMAIL:
        return value.strip().lower()
    value = text_key(value)
    return value if name == "Account" else value.casefold()


def failure(code, *fields, **details):
    return dict(success=False, errors=[dict(statusCode=code, fields=fields, **details)])


def valid_id(ident):
    if not re.fullmatch(r"[a-zA-Z0-9]{15}([a-zA-Z0-9]{3})?", ident):
        return False
    for i, suffix in enumerate(ident[15:]):
        group = ident[5 * i : 5 * i + 5]
        mask = sum(1 << j for j, ch in enumerate(group) if ch.isupper())
        if suffix != "ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"[mask]:
            return False
    return True


def field(name, kind="string", **options):
    return dict(name=name, type=kind, createable=True, updateable=True, nillable=True) | options


def describe(name):
    fields = [
        field("Id", "id", createable=False, updateable=False, nillable=False),
        field(KEY, externalId=True, unique=True, caseSensitive=name == "Account"),
        field(NUMBER, "double", externalId=True, unique=True, caseSensitive=True, precision=18, scale=0),
        field(EMAIL, "email", externalId=True, unique=True, caseSensitive=True),
        field("Memo__c", "textarea"),
        field(DELETED, "boolean", nillable=False, defaultedOnCreate=True),
    ]
    if name == "Account":
        fields += [
            field("Name", nillable=False),
            field("Phone", "phone"),
            field("ParentId", "reference", relationshipName="Parent", referenceTo=["Account"]),
            field("OwnerId", "reference", relationshipName="Owner", referenceTo=["User"]),
            field("Serial__c", "double", precision=18),
            field("Signal__c", "picklist", restrictedPicklist=True,
                  picklistValues=[dict(active=True, value=v) for v in ("NEW", "LIVE")]),
        ]
    elif name == "Item__c":
        fields += [
            field("Name", nillable=False, defaultedOnCreate=True),
            field("Signal__c", "boolean", nillable=False, defaultedOnCreate=True),
            field("Units__c", "double", precision=9),
            field("AccountId", "reference", relationshipName="Account", referenceTo=["Account"]),
        ]
    else:
        fields.append(field("Parent__c", "reference", relationshipName="Parent__r",
                            referenceTo=["Account"], updateable=False, nillable=False))
    return dict(name=name, fields=fields, createable=True, updateable=True)


class Salesforce(HTTPServer):
    def __init__(self, address):
        super().__init__(address, Handler)
        self.records = {
            "Account": {"001000000000001AAA": {KEY: "manual", "Name": "Before sync", "Phone": "555-0107"}},
            "Item__c": {},
        }
        self.writes = dict(created=0, updated=0)
        self.token = "initial"
        self.calls = 0
        self.setup_calls = 0
        self.open_calls = 0
        self.locked = False

    def find_id(self, ident):
        return next(((name, key) for name, table in self.records.items() for key in table
                     if key[:15] == ident[:15]), None)

    def snapshot(self, name, include_ids=False):
        # The preview fixtures read back records by their Text External ID.
        table = self.records[name]
        by_text = all(row.get(KEY) is not None for row in table.values())
        records = {}
        for ident, row in table.items():
            key = match_key(name, KEY, row[KEY]) if by_text else ident
            records[key] = dict(row, Id=ident) if include_ids else row
        return records

    def update(self, row):
        ident = row.pop("id")
        if not valid_id(ident):
            return failure("MALFORMED_ID", "Id")
        pair = self.find_id(ident)
        if not pair:
            return failure("INVALID_CROSS_REFERENCE_KEY")
        name, key = pair
        if row.pop("attributes") != {"type": name}:
            return failure("INVALID_ID_FIELD", "Id")
        result = self.save(name, key, row)
        # An unresolved External ID fails before Salesforce returns the target Id.
        if not result["success"] and not result["errors"][0].get("message", "").startswith("Foreign key external ID:"):
            result["id"] = key
        return result

    def find_key(self, name, field, value):
        if value is None:
            return None
        return next((ident for ident, row in self.records.get(name, {}).items()
                     if match_key(name, field, row.get(field)) == value), None)

    def upsert_batch(self, name, field, rows, update_only):
        values = [match_key(name, field, row.get(field)) for row in rows]
        counts = Counter(values)
        return [self.upsert(name, field, row, value, counts[value] > 1, update_only)
                for row, value in zip(rows, values)]

    def upsert(self, name, field, row, value, duplicate, update_only):
        if row.pop("attributes", None) != {"type": name} or "Id" in row or "id" in row:
            return failure("INVALID_FIELD_FOR_INSERT_UPDATE")
        if value is None:
            return failure("MISSING_ARGUMENT")
        if duplicate:
            return failure("DUPLICATE_VALUE", field)
        key = self.find_key(name, field, value)
        if field == EMAIL and key is not None and row[field] != row[field].strip():
            return failure("DUPLICATE_VALUE", field)
        if update_only and key is None:
            return failure("NOT_FOUND")
        return dict(self.save(name, key, row), created=key is None)

    def save(self, name, key, row):
        if row.get(KEY) is not None:
            row[KEY] = text_key(row[KEY])
        for field in KEYS:
            if row.get(field) is not None:
                existing = self.find_key(name, field, match_key(name, field, row[field]))
                if existing is not None and existing != key:
                    return failure("DUPLICATE_VALUE", field)
        if not self.locked:
            self.locked = True
            return failure("UNABLE_TO_LOCK_ROW")
        table = self.records.setdefault(name, {})
        created = key is None
        if row.get(NUMBER) is not None:
            # Even a scale-zero field stores fractional values and rounds large IDs.
            row[NUMBER] = float(row[NUMBER])
        if row.get(EMAIL) is not None:
            row[EMAIL] = match_key(name, EMAIL, row[EMAIL])
            if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", row[EMAIL]):
                return failure("INVALID_EMAIL_ADDRESS", EMAIL)
        for rel, ref in (("Account", "AccountId"), ("Parent__r", "Parent__c"), ("Parent", "ParentId")):
            if rel in row:
                parent = row.pop(rel)
                if ref in row or len(parent) != 1 or not set(parent).issubset(KEYS):
                    return failure("INVALID_FIELD", ref)
                field, value = next(iter(parent.items()))
                ident = self.find_key("Account", field, match_key("Account", field, value))
                if not ident:
                    return failure("INVALID_FIELD", message=(
                        f"Foreign key external ID: {value} not found for field {field} in entity Account"
                    ))
                row[ref] = ident
        for ref in ("AccountId", "Parent__c", "ParentId", "OwnerId"):
            ident = row.get(ref)
            if ident is None:
                continue
            if not valid_id(ident):
                return failure("MALFORMED_ID", ref)
            if ref == "OwnerId":
                return failure("INVALID_CROSS_REFERENCE_KEY")
            if not ident.startswith(PREFIXES["Account"]):
                return failure("FIELD_INTEGRITY_EXCEPTION", ref)
            pair = self.find_id(ident)
            if not pair:
                return failure("INSUFFICIENT_ACCESS_ON_CROSS_REFERENCE_ENTITY")
            row[ref] = pair[1]
        if name == "Child__c":
            if created and not row.get("Parent__c"):
                return failure("REQUIRED_FIELD_MISSING", "Parent__c")
            if not created and "Parent__c" in row and row["Parent__c"] != table[key]["Parent__c"]:
                return failure("INVALID_FIELD_FOR_INSERT_UPDATE", "Parent__c")
        if created:
            key = f"{PREFIXES[name]}{self.writes['created'] + 2:012d}AAA"
        self.writes["created" if created else "updated"] += 1
        table.setdefault(key, {}).update(row)
        return dict(id=key, success=True, errors=[])


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, obj):
        body = json.dumps(obj, sort_keys=True, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        client = form.pop("client_id", [])
        if self.path != "/services/oauth2/token" or client not in (["test-client"], ["old-version"], ["no-setup"]) or form != {
            "grant_type": ["client_credentials"], "client_secret": ["test+only&local"]
        }:
            return self.reply(400, {"error": "invalid_client"})
        token = self.server.token if client == ["test-client"] else client[0]
        self.server.setup_calls = 1
        self.reply(200, dict(access_token=token, instance_url="https://unused.invalid"))

    def handle_api(self):
        db = self.server
        url = urlsplit(self.path)
        params = parse_qs(url.query)
        if self.command == "GET" and self.path == "/_open_calls":
            return self.reply(200, db.open_calls)
        if self.command == "GET" and self.path == "/_snapshot":
            return self.reply(200, dict(records={name: db.snapshot(name) for name in db.records}, writes=db.writes))
        if self.command == "GET" and self.path == "/_accounts":
            return self.reply(200, db.snapshot("Account", include_ids=True))
        # Prerequisite failures must not advance the preview's session expiry.
        auth = self.headers.get("Authorization")
        if auth == "Bearer old-version" and self.path == "/services/data/":
            return self.reply(200, [{"version": "61.0"}])
        if auth == "Bearer no-setup":
            if self.path == "/services/data/":
                return self.reply(200, [{"version": "62.0"}])
            return self.reply(403, [{"errorCode": "INSUFFICIENT_ACCESS"}])
        db.calls += 1
        if db.calls == 3:
            db.token = "renewed"
        if auth != "Bearer " + db.token:
            return self.reply(401, [{"errorCode": "INVALID_SESSION_ID"}])
        # Only Open is followed by writes. Count its grant and metadata reads.
        if self.command == "GET":
            db.setup_calls += 1
        elif self.command == "PATCH":
            db.open_calls = db.setup_calls
        if self.command == "GET":
            if self.path == "/services/data/":
                return self.reply(200, [{"version": "62.0"}])
            if self.path == API + "/limits":
                return self.reply(200, {"DailyApiRequests": {"Max": 15000, "Remaining": 14000}})
            for name in PREFIXES:
                if self.path == f"{API}/sobjects/{name}/describe":
                    return self.reply(200, describe(name))
        if self.command == "PATCH":
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if body["allOrNone"] is not False or not 1 <= len(body["records"]) <= 200:
                return self.reply(400, [{"errorCode": "INVALID_INPUT"}])
            if self.path == COLLECTIONS:
                return self.reply(200, [db.update(row) for row in body["records"]])
            for name in PREFIXES:
                for field in KEYS:
                    if url.path == f"{COLLECTIONS}/{name}/{field}" and params in ({}, {"updateOnly": ["true"]}):
                        return self.reply(200, db.upsert_batch(name, field, body["records"], bool(params)))
        self.reply(404, [{"errorCode": "NOT_FOUND"}])

    do_GET = do_PATCH = handle_api


if __name__ == "__main__":
    Salesforce(("0.0.0.0", 8000)).serve_forever()
