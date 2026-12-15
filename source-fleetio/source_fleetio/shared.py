from datetime import UTC, datetime

API = "https://secure.fleetio.com/api"
# Fleetio pins response shapes to the version sent with each request.
API_VERSION = "2025-05-05"


def now() -> datetime:
    return datetime.now(tz=UTC)


def dt_to_str(dt: datetime) -> str:
    # Keep subsecond precision at window boundaries and normalize to UTC.
    assert dt.tzinfo is not None
    return dt.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
