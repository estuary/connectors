"""NOT FOR MERGE: goes with `source_maxio_saasoptics/debug_run.py`."""

import pytest

from source_maxio_saasoptics import debug_run


@pytest.fixture(autouse=True)
def no_debug_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(debug_run, "EXTRA_REQUESTS", False)
