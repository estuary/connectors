import json
import subprocess

import pytest
from pytest_insta import SnapshotFixture

# Report rows reach the snapshot from whichever of a binding's backfill and
# incremental tasks emits first, so their day differs between runs; the
# account's review timestamp moves whenever OpenAI re-reviews it.
FIELDS_TO_REDACT = ["date", "readable_time", "start_time", "end_time"]
NESTED_FIELDS_TO_REDACT = [("account_integrity_review", "details", "status_updated_at")]

# The ad account's identity, kept out of the snapshot like the Bruno examples.
# Only the ad account carries it; other entities' `name` is seeded test data.
AD_ACCOUNT_IDENTITY_FIELDS = ["account_name", "brand_name", "legal_name", "name", "url"]


def redact(doc: dict, stream: str) -> dict:
    for field in FIELDS_TO_REDACT:
        if field in doc:
            doc[field] = "redacted"
    if stream.endswith("/ad_account"):
        for field in AD_ACCOUNT_IDENTITY_FIELDS:
            if doc.get(field) is not None:
                doc[field] = "redacted"
    for path in NESTED_FIELDS_TO_REDACT:
        parent = doc
        for key in path[:-1]:
            parent = parent.get(key) or {}
        if path[-1] in parent:
            parent[path[-1]] = "redacted"
    return doc


def test_capture(request: pytest.FixtureRequest, snapshot: SnapshotFixture):
    result = subprocess.run(
        [
            "flowctl",
            "raw",
            "preview-next",
            "--source",
            str(request.path.parent.parent / "test.flow.yaml"),
            "--sessions",
            "1",
            "--delay",
            "10s",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert result.returncode == 0
    lines = [json.loads(l) for l in result.stdout.splitlines()]

    unique_stream_lines = []
    seen = set()

    for line in lines:
        stream = line[0]
        if stream not in seen:
            unique_stream_lines.append([stream, redact(line[1], stream)])
            seen.add(stream)

    assert snapshot("capture.stdout.json") == unique_stream_lines


def test_discover(request: pytest.FixtureRequest, snapshot: SnapshotFixture):
    result = subprocess.run(
        [
            "flowctl",
            "raw",
            "discover",
            "--source",
            str(request.path.parent.parent / "test.flow.yaml"),
            "-o",
            "json",
            "--emit-raw",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert result.returncode == 0
    lines = [json.loads(l) for l in result.stdout.splitlines()]

    assert snapshot("capture.stdout.json") == lines


def test_spec(request: pytest.FixtureRequest, snapshot: SnapshotFixture):
    result = subprocess.run(
        [
            "flowctl",
            "raw",
            "spec",
            "--source",
            str(request.path.parent.parent / "test.flow.yaml"),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert result.returncode == 0
    lines = [json.loads(l) for l in result.stdout.splitlines()]

    assert snapshot("capture.stdout.json") == lines
