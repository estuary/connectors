import pytest

import source_fleetio.api as api


@pytest.fixture(autouse=True)
def unpaced(monkeypatch):
    # Unit tests talk to a fake API, so they shouldn't wait out the real
    # request pacing.
    monkeypatch.setattr(api, "PACER", api.RequestPacer(per_minute=10**9))
