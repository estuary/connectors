import pytest

from source_dealhub import api


@pytest.fixture(autouse=True)
def no_retry_delay(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(api, "DETAILS_RETRY_DELAY_SECONDS", 0)
