"""Exercise the External ID behavior of the local Salesforce stand-in."""

import json
import unittest
from http.client import HTTPConnection
from threading import Thread
from unittest.mock import patch

from salesforce import COLLECTIONS, EMAIL, KEY, NUMBER, Salesforce


class TextKeys(unittest.TestCase):
    def test_text_keys(self):
        with patch("http.server.HTTPServer.__init__", return_value=None):
            db = Salesforce(None)
        db.locked = True
        db.token = "renewed"
        keys = ("B1", "B1\u00a0", "\u001cA\nB\u001f")
        rows = [{"attributes": {"type": "Account"}, KEY: key} for key in keys]
        results = db.upsert_batch("Account", KEY, rows, False)
        self.assertTrue(all(r["success"] for r in results))
        stored = {row[KEY] for row in db.snapshot("Account").values()}
        self.assertTrue(stored == {"manual", "B1", "B1\u00a0", "A B"})


class ExternalIDs(unittest.TestCase):
    def setUp(self):
        server = Salesforce(("127.0.0.1", 0))
        server.locked = True  # The preview tests exercise the one-time lock and renewal.
        server.token = "renewed"
        self.db = server
        Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.client = HTTPConnection(*server.server_address, timeout=5)
        self.addCleanup(self.client.close)

    def request(self, method, path, body=None, status=200):
        self.client.request(method, path, body, {"Authorization": "Bearer renewed"})
        response = self.client.getresponse()
        self.assertEqual(response.status, status)
        return json.load(response)

    def patch(self, field, *values, update_only=False, **fields):
        path = f"{COLLECTIONS}/Account/{field}" + ("?updateOnly=true" if update_only else "")
        rows = [{"attributes": {"type": "Account"}, field: value, **fields} for value in values]
        return self.request("PATCH", path, json.dumps(dict(allOrNone=False, records=rows)))

    def lookup(self, field, *values):
        return [{"Id": ident, field: row[field]} for ident, row in self.db.records["Account"].items()
                if row.get(field) in values]

    def test_number(self):
        first, = self.patch(NUMBER, -123)
        for value in (-123.0, "-123"):
            self.assertEqual(self.patch(NUMBER, value)[0]["id"], first["id"])
        duplicate = self.patch(NUMBER, 123, "123.0")
        self.assertEqual([r["errors"][0]["statusCode"] for r in duplicate], ["DUPLICATE_VALUE"] * 2)
        self.assertEqual(self.patch(NUMBER, 123, update_only=True)[0]["errors"], [{"statusCode": "NOT_FOUND", "fields": []}])
        self.assertEqual(self.patch(NUMBER, None)[0]["errors"][0]["statusCode"], "MISSING_ARGUMENT")
        self.assertEqual(self.lookup(NUMBER, 123, -123), [{"Id": first["id"], NUMBER: -123.0}])
        self.assertIsInstance(self.lookup(NUMBER, -123)[0][NUMBER], float)
        rounded, fraction = self.patch(NUMBER, 9007199254740993, 123.5)
        self.assertEqual(self.lookup(NUMBER, 9007199254740992), [{"Id": rounded["id"], NUMBER: 9007199254740992}])
        self.assertEqual(self.patch(NUMBER, "123.5")[0]["id"], fraction["id"])

    def test_email(self):
        first, invalid = self.patch(EMAIL, "User@Example.org", "invalid")
        self.assertEqual(invalid["errors"], [{"statusCode": "INVALID_EMAIL_ADDRESS", "fields": [EMAIL]}])
        self.assertEqual(self.lookup(EMAIL, "user@example.org"), [{"Id": first["id"], EMAIL: "user@example.org"}])
        self.assertEqual(self.patch(EMAIL, "user@example.org")[0]["id"], first["id"])
        padded, = self.patch(EMAIL, " user@example.org ")
        self.assertEqual(padded["errors"][0]["statusCode"], "DUPLICATE_VALUE")

    def test_other_unique_field(self):
        first, = self.patch(KEY, "original", Number_Key__c=1, Email_Key__c="user@example.org")
        for field, value, other, duplicate in (
            (NUMBER, 2, KEY, "original"),
            (EMAIL, "new@example.org", NUMBER, "1.0"),
            (KEY, "new", EMAIL, "User@Example.org"),
        ):
            result, = self.patch(field, value, **{other: duplicate})
            self.assertEqual(result["errors"], [{"statusCode": "DUPLICATE_VALUE", "fields": [other]}])
        self.assertEqual(self.lookup(NUMBER, 1, 2), [{"Id": first["id"], NUMBER: 1}])
        self.assertEqual(self.lookup(EMAIL, "user@example.org", "new@example.org"),
                         [{"Id": first["id"], EMAIL: "user@example.org"}])

    def test_independent_record_ids(self):
        number, = self.patch(NUMBER, 1)
        text, = self.patch(KEY, "Number_Key__c:1.0")
        self.assertNotEqual(number["id"], text["id"])
        renamed, = self.patch(NUMBER, 1, External_Key__c="renamed")
        self.assertEqual(renamed["id"], number["id"])
        self.assertEqual(self.patch(KEY, "renamed")[0]["id"], number["id"])
        self.assertEqual(self.patch(KEY, "Number_Key__c:1.0")[0]["id"], text["id"])

    def test_trimmed_text_key(self):
        first, = self.patch(NUMBER, 1, External_Key__c=" First ")
        self.assertEqual(self.lookup(KEY, "First"), [{"Id": first["id"], KEY: "First"}])
        self.assertEqual(self.patch(KEY, "First")[0]["id"], first["id"])
        self.patch(NUMBER, 2, External_Key__c="Second")
        for number in (2, 3):
            result, = self.patch(NUMBER, number, External_Key__c="\tFirst ")
            self.assertEqual(result["errors"], [{"statusCode": "DUPLICATE_VALUE", "fields": [KEY]}])

    def test_unique_fields_on_update(self):
        self.patch(KEY, "first", Number_Key__c=1, Email_Key__c="one@example.org")
        second, = self.patch(KEY, "second", Number_Key__c=2, Email_Key__c="two@example.org")
        same, = self.patch(KEY, "second", Number_Key__c="2.0", Email_Key__c="TWO@example.org")
        self.assertEqual(same["id"], second["id"])
        for field, value in ((NUMBER, "1.0"), (EMAIL, "ONE@example.org"), (KEY, "first")):
            with self.subTest(field=field):
                match, key = (NUMBER, 2) if field == KEY else (KEY, "second")
                result, = self.patch(match, key, update_only=True, **{field: value})
                self.assertEqual(result["errors"], [{"statusCode": "DUPLICATE_VALUE", "fields": [field]}])
        row = {"attributes": {"type": "Account"}, "id": second["id"], NUMBER: 1}
        result, = self.request("PATCH", COLLECTIONS, json.dumps(dict(allOrNone=False, records=[row])))
        self.assertEqual(result["errors"], [{"statusCode": "DUPLICATE_VALUE", "fields": [NUMBER]}])
        self.assertEqual(result["id"], second["id"])
        self.assertEqual(self.lookup(NUMBER, 2), [{"Id": second["id"], NUMBER: 2}])
        self.assertEqual(self.lookup(EMAIL, "two@example.org"), [{"Id": second["id"], EMAIL: "two@example.org"}])


if __name__ == "__main__":
    unittest.main()
