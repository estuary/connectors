import json
import subprocess

# Intercom changes whether the test workspace's admin has an inbox seat on its
# own, so has_inbox_seat would break the snapshot whenever it flips.
FIELDS_TO_REDACT = ["has_inbox_seat"]


def _capture(request, flow_file):
    result = subprocess.run(
        [
            "flowctl",
            "raw",
            "preview-next",
            "--source",
            request.fspath.dirname + "/../" + flow_file,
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

    unique_stream_lines = []
    seen = set()

    for line in lines:
        stream = line[0]
        if stream not in seen:
            unique_stream_lines.append(line)
            seen.add(stream)

    for _stream, doc in unique_stream_lines:
        for field in FIELDS_TO_REDACT:
            if field in doc:
                doc[field] = "redacted"

    return unique_stream_lines


def test_capture(request, snapshot):
    assert snapshot("capture.stdout.json") == _capture(request, "test.flow.yaml")


# Intercom makes breaking changes between API versions, so the capture also runs
# against a config with advanced.api_version set to 2.16.
def test_capture_v2_16(request, snapshot):
    assert snapshot("capture.stdout.json") == _capture(request, "test.v2_16.flow.yaml")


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
