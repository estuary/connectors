import json
import subprocess
from pathlib import Path

import pytest

from estuary_cdk.utils import compare_capture_records

# Fields redacted from capture snapshots. Anything listed here must also be
# redacted in the bruno collection's saved examples (see the redaction note in
# bruno/opencollection.yml) so the two stay in sync. The bruno list
# additionally carries `_links`: captured documents no longer have it
# (`fetch_collection_page` excludes it server-side), but bruno's raw probe
# responses still do.
REDACTED = "REDACTED"
FIELDS_TO_REDACT = {"stats"}


def _redact(value):
    if isinstance(value, dict):
        return {
            k: (REDACTED if k in FIELDS_TO_REDACT else _redact(v))
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [_redact(v) for v in value]
    return value


def test_capture(request, snapshot):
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
            unique_stream_lines.append(line)
            seen.add(stream)

    redacted_lines = _redact(unique_stream_lines)

    snapshot_path = (
        Path(request.fspath.dirname)
        / "snapshots"
        / "snapshots__capture__capture.stdout.json"
    )
    insta_mode = request.config.getoption("--insta", default=None)

    if insta_mode == "update" or not snapshot_path.exists():
        assert snapshot("capture.stdout.json") == redacted_lines
    else:
        # New fields are allowed, but missing or changed fields cause a failure.
        expected = json.loads(snapshot_path.read_text())
        errors = compare_capture_records(actual=redacted_lines, expected=expected)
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
    lines = [json.loads(l) for l in result.stdout.splitlines()]

    assert snapshot("capture.stdout.json") == lines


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

    assert snapshot("capture.stdout.json") == lines
