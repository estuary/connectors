import pytest

from source_dealhub import api


@pytest.fixture(autouse=True)
def no_pacing(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(api, "DETAILS_INTERVAL_SECONDS", 0)
    monkeypatch.setattr(api, "REFUSED_REREAD_DELAY_SECONDS", 0)
