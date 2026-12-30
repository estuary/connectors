import json
import subprocess

import pytest
from pydantic import JsonValue
from pytest_insta import SnapshotFixture

REDACTED = "REDACTED"

# Fields the capture snapshot holds as REDACTED, by collection.
FIELDS_TO_REDACT: dict[str, list[str]] = {
    # A daily metric stream's first document is the oldest day of the newest
    # range its backfill reads, which is a different day on each run.
    "acmeCo/active_users": ["date", "value"],
    "acmeCo/average_session_length": ["date", "value"],
    # `appId` is the test project's id, and `owners` and `viewers` hold email
    # addresses. bruno/opencollection.yml redacts the same three from its
    # saved examples. The test project's cohort counts users who were active
    # in the last 30 days, so `size` and `lastComputed` change when Amplitude
    # computes the cohort again.
    "acmeCo/cohorts": ["appId", "owners", "viewers", "size", "lastComputed"],
    # `app` is the test project's id.
    "acmeCo/events": ["app"],
}

# The state the capture starts from. It only names `events`, so every other
# binding starts from its own initial state.
#
# The `events` backfill first reads the window that ends at its cutoff. With
# this cutoff, that window always holds the 23:00 UTC hour of 2026-12-29,
# which has seven of the test project's events. The incremental cursor is in
# the future so that the incremental read sends no request. The two reads
# share a rate limit, and the backfill's request has to be the first one for
# its events to arrive before the capture stops.
INITIAL_STATE = {
    "bindingStateV1": {
        "events": {
            "inc": {"cursor": "2099-01-01T00:00:00Z"},
            "backfill": {"cutoff": "2026-12-30T00:00:00Z", "next_page": None},
        }
    }
}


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
            "--initial-state",
            json.dumps(INITIAL_STATE),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert result.returncode == 0
    lines: list[tuple[str, dict[str, JsonValue]]] = [
        json.loads(l) for l in result.stdout.splitlines()
    ]

    first_line_per_collection: list[list[str | dict[str, JsonValue]]] = []
    seen: set[str] = set()
    for collection, doc in lines:
        if collection in seen:
            continue
        seen.add(collection)
        for field in FIELDS_TO_REDACT.get(collection, []):
            if field in doc:
                doc[field] = REDACTED
        first_line_per_collection.append([collection, doc])

    assert snapshot("capture.stdout.json") == first_line_per_collection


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
