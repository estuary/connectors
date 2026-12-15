import json
import subprocess
from pathlib import Path

import pytest
from estuary_cdk.utils import compare_capture_records


def test_capture(request, snapshot):
    OMITTED_STREAMS = [
        # Sentry deletes Releases that don't have a deployment within the past 90 days.
        # We aren't frequently deploying a Release just so it appears in the capture
        # snapshot, so don't include any documents for it in the snapshot.
        "acmeCo/Releases",
    ]

    result = subprocess.run(
        [
            "flowctl",
            "raw",
            "preview-next",
            "--source",
            request.fspath.dirname + "/../test.flow.yaml",
            "--sessions",
            "1",
            "--delay",
            "30s",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert result.returncode == 0
    lines = [json.loads(l) for l in result.stdout.splitlines()]

    # These fields drift independently of connector behavior: `stats` and
    # `features` are server-side aggregates/flags Sentry toggles over time, and
    # the event-aggregate timestamps move as seeded events age out of the
    # retention window. `access` lists the permissions the test account has on
    # each project and team, and Sentry adds new ones over time. Redact every
    # occurrence at any nesting depth (e.g. `stats` also appears under
    # `lifetime`).
    FIELDS_TO_REDACT = {
        "stats",
        "features",
        "firstEvent",
        "lastEvent",
        "firstSeen",
        "lastSeen",
        "access",
    }

    def redact(value):
        if isinstance(value, dict):
            return {
                key: "redacted" if key in FIELDS_TO_REDACT else redact(val)
                for key, val in value.items()
            }
        if isinstance(value, list):
            return [redact(item) for item in value]
        return value

    # Keep only the first captured document per stream so the snapshot stays
    # small and stable regardless of how many rows a stream returns.
    unique_stream_lines = []
    seen = set()
    for line in lines:
        stream = line[0]
        if stream in seen or stream in OMITTED_STREAMS:
            continue
        seen.add(stream)
        line[1] = redact(line[1])
        unique_stream_lines.append(line)

    unique_stream_lines.sort(key=lambda l: l[0])

    snapshot_path = (
        Path(request.fspath.dirname) / "snapshots" / "snapshots__capture__stdout.json"
    )
    insta_mode = request.config.getoption("--insta", default=None)

    if insta_mode == "update" or not snapshot_path.exists():
        # Update snapshot or create initial baseline.
        assert snapshot("stdout.json") == unique_stream_lines
    else:
        # Compare capture snapshots. New fields are allowed, but missing or changed fields cause a failure.
        expected = json.loads(snapshot_path.read_text())
        errors = compare_capture_records(actual=unique_stream_lines, expected=expected)
        if errors:
            pytest.fail("Capture snapshots are different:\n" + "\n".join(errors))


def test_discover(request, snapshot):
    result = subprocess.run(
        [
            "flowctl",
            "raw",
            "discover",
            "--source",
            request.fspath.dirname + "/../test.flow.yaml",
            "-o",
            "json",
            "--emit-raw",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert result.returncode == 0

    lines = sorted(
        [json.loads(l) for l in result.stdout.splitlines()],
        key=lambda l: l["recommendedName"],
    )

    assert snapshot("stdout.json") == lines


def test_spec(request, snapshot):
    result = subprocess.run(
        [
            "flowctl",
            "raw",
            "spec",
            "--source",
            request.fspath.dirname + "/../test.flow.yaml",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert result.returncode == 0
    lines = [json.loads(l) for l in result.stdout.splitlines()]

    assert snapshot("stdout.json") == lines
