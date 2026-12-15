import json
import subprocess
from typing import Any

import pytest


# Catalog-driven snapshots follow source-front/tests/test_snapshots.py:36.
def test_discover(request: pytest.FixtureRequest, snapshot: Any):
    config = request.path.parent.parent / "config.yaml"
    if not any(line.startswith("sops:") for line in config.read_text().splitlines()):
        pytest.skip("Fleetio discovery requires encrypted test credentials.")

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


def test_spec(request: pytest.FixtureRequest, snapshot: Any):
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
