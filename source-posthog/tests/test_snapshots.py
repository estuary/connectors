import json
import re
import subprocess
from pathlib import Path

import pytest
from estuary_cdk.utils import compare_capture_records

FIELDS_TO_REDACT = [
    "available_product_features",
    # PostHog's own catalog of setup tasks, and what the project has been used
    # for; both change without any change to the connector.
    "available_setup_task_ids",
    "product_intents",
    "created_at",
    "last_calculation",
    "last_seen_at",
    # Ingestion time, carried on every Sessions document as the stream's cursor.
    # It changes whenever the fixture is re-seeded, so leaving it unredacted
    # would break the capture snapshot on every replay.
    "max_inserted_at",
    "pending_version",
    "updated_at",
    # A default query setting that PostHog controls. It changes without any
    # change to the connector.
    "useNewEventsSchema",
    "version",
]

# An insight's cached results, the fields PostHog derives from them, and their
# cache times. They change whenever someone opens the insight in PostHog or its
# cache expires, with no change to the insight itself. Other collections keep
# fields with these names unredacted.
INSIGHT_FIELDS_TO_REDACT = [
    "cache_target_age",
    "columns",
    # The key of the cached results. PostHog changes it without an edit.
    "filters_hash",
    "hasMore",
    "hogql",
    "is_cached",
    "last_refresh",
    "last_viewed_at",
    "next_allowed_client_refresh",
    "query_status",
    "resolved_date_range",
    "result",
    "timezone",
    "types",
]

# Fields whose values are ClickHouse array aggregates. The aggregate has no
# defined element order, so these come back shuffled between captures. Sorting
# them keeps the snapshot comparable without giving up coverage of the contents,
# which redacting the field outright would lose.
UNORDERED_LIST_FIELDS = [
    "urls",
]


# Project settings come from the same PostHog endpoint as two credentials,
# which models.Project drops by name. A credential PostHog adds later would be
# captured unseen, so the capture test fails on any top-level setting named
# like one.
CREDENTIAL_NAME = re.compile(r"secret|token|password|credential|key|webhook", re.I)
# The project's public key: PostHog puts it in client-side code.
PUBLIC_CREDENTIAL_LIKE_FIELDS = ["api_token"]


def credential_like_fields(record: dict) -> list[str]:
    return [
        key
        for key in record
        if CREDENTIAL_NAME.search(key) and key not in PUBLIC_CREDENTIAL_LIKE_FIELDS
    ]


def redact_nested_fields(
    value: list | dict, fields_to_redact: list[str] = FIELDS_TO_REDACT
) -> None:
    """
    Recursively normalize volatile fields wherever they appear so snapshots stay
    stable across captures: redact the ones whose value churns, sort the ones
    whose order churns. PostHog embeds organization and team objects inside
    other records, so touching only the top level leaves the nested copies to
    churn.
    """
    if isinstance(value, list):
        for element in value:
            redact_nested_fields(element)
    elif isinstance(value, dict):
        for key, nested in value.items():
            if key in fields_to_redact:
                value[key] = "redacted"
            elif key in UNORDERED_LIST_FIELDS and isinstance(nested, list):
                value[key] = sorted(nested, key=str)
            else:
                redact_nested_fields(nested, fields_to_redact)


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
            # The Events backfill reads one day per query, starting from the
            # pinned start date. 30s is not enough time to reach the first
            # test event, which is approximately three days later.
            "--delay",
            "90s",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert result.returncode == 0
    lines = [json.loads(l) for l in result.stdout.splitlines()]

    for collection, record in lines:
        if collection.endswith("/Projects"):
            assert not credential_like_fields(record), (
                f"project {record.get('id')} has credential-like fields "
                f"{credential_like_fields(record)}; drop them in "
                "Project.credential_fields or list them in "
                "PUBLIC_CREDENTIAL_LIKE_FIELDS if PostHog makes them public"
            )

    unique_stream_lines = []
    seen = set()

    for l in lines:
        stream = l[0]
        if stream not in seen:
            unique_stream_lines.append(l)
            seen.add(stream)

    for l in unique_stream_lines:
        collection, record = l[0], l[1]

        redact_nested_fields(record)
        if collection.endswith("/Insights"):
            redact_nested_fields(record, INSIGHT_FIELDS_TO_REDACT)

    # Sort lines to keep a consistent ordering of captured bindings, which the
    # positional comparison below depends on.
    lines = sorted(unique_stream_lines, key=lambda l: l[0])

    snapshot_path = (
        Path(request.fspath.dirname) / "snapshots" / "snapshots__capture__stdout.json"
    )
    insta_mode = request.config.getoption("--insta", default=None)

    if insta_mode == "update" or not snapshot_path.exists():
        # Update snapshot or create initial baseline.
        assert snapshot("stdout.json") == lines
    else:
        # Compare capture snapshots. New fields are allowed, but missing or changed fields cause a failure.
        expected = json.loads(snapshot_path.read_text())
        errors = compare_capture_records(actual=lines, expected=expected)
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
