"""Failed syncs, end to end: the whole connector is opened from its saved state,
stopped, and opened again, the way the runtime restarts a capture."""

import asyncio
import io
import json
import logging
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from estuary_cdk import Stopped
from estuary_cdk.capture import (
    _emit,  # pyright: ignore[reportPrivateUsage]
    base_capture_connector,
)
from estuary_cdk.http import HTTPError

from source_dealhub import Connector, api, resources

from .test_api import DETAILS_UNAVAILABLE, FakeHTTP, needs_upgrade, quote_row
from .test_deletes import account

NOT_ALLOWED = HTTPError("Forbidden", 403, b"no")


def merge_patch(target: Any, patch: Any) -> Any:
    """RFC 7396, how the runtime applies a checkpoint to the saved state."""
    if not isinstance(patch, dict):
        return patch
    merged = dict(target) if isinstance(target, dict) else {}
    for key, value in patch.items():
        if value is None:
            merged.pop(key, None)
        else:
            merged[key] = merge_patch(merged.get(key), value)
    return merged


class Output(io.BytesIO):
    """The connector's stdout, which says when something was written."""

    def __init__(self) -> None:
        super().__init__()
        self.written = asyncio.Event()
        self._loop = asyncio.get_running_loop()

    def flush(self) -> None:
        # The CDK writes from a thread.
        self._loop.call_soon_threadsafe(self.written.set)


class Capture:
    """One capture's saved state and stored rows, kept across restarts."""

    def __init__(self, *bindings: str, interval: str = "P1D", schedule: str = ""):
        self.bindings = bindings
        self.interval = interval
        self.schedule = schedule
        # For a binding with one of its own.
        self.schedules: dict[str, str] = {}
        self.state: dict[str, Any] = {}
        self.rows: dict[str, dict[int, dict[str, Any]]] = {b: {} for b in bindings}

    async def run(
        self, http: FakeHTTP, seconds: float = 0.3, stores: bool = True
    ) -> str | None:
        """Open the connector and let it run, returning the error it stops with.
        If it is still running after `seconds`, it is killed. Like the runtime, this
        stores each checkpoint and then acknowledges it, and drops what the connector
        sent but didn't wait for."""
        output = Output()
        connector = Connector()
        connector.output = output
        connector.request = http.request  # type: ignore[method-assign]
        log = logging.getLogger("test")
        log.event = logging.getLogger("event")  # type: ignore[attr-defined]
        log.event.status = lambda *_: None  # type: ignore[attr-defined]

        async def runtime() -> None:
            read = 0
            pending: list[dict[str, Any]] = []
            while stores:
                await output.written.wait()
                output.written.clear()
                new = output.getvalue()[read:]
                new = new[: new.rfind(b"\n") + 1]
                read += len(new)
                for line in new.splitlines():
                    message = json.loads(line)
                    if captured := message.get("captured"):
                        pending.append(captured)
                    elif checkpoint := message.get("checkpoint"):
                        self.store(pending, checkpoint["state"]["updated"])
                        pending = []
                        connector._transactor.deliver_ack(1)  # pyright: ignore[reportPrivateUsage]

        running = asyncio.create_task(runtime())
        try:
            await asyncio.wait_for(connector.handle(log, self.request()), seconds)  # type: ignore[arg-type]
        except TimeoutError:
            return None
        except Stopped as stopped:
            return stopped.error
        finally:
            running.cancel()
        return None

    def request(self) -> Any:
        return (
            Connector()
            .request_class()
            .model_validate(
                {
                    "open": {
                        "capture": {
                            "name": "acmeCo/dealhub",
                            "connectorType": "IMAGE",
                            "config": {
                                "credentials": {
                                    "credentials_title": "API Key",
                                    "access_token": "x",
                                }
                            },
                            "intervalSeconds": 300,
                            "bindings": [
                                {
                                    "collection": {
                                        "name": f"acmeCo/{name}",
                                        "key": ["/_meta/row_id"],
                                        "writeSchema": {},
                                    },
                                    "resourceConfig": {
                                        "name": name,
                                        "interval": self.interval,
                                        **self._schedule(name),
                                    },
                                    "resourcePath": [name],
                                    "stateKey": name,
                                }
                                for name in self.bindings
                            ],
                        },
                        "version": "1",
                        "range": {
                            "keyBegin": 0,
                            "keyEnd": 1,
                            "rClockBegin": 0,
                            "rClockEnd": 1,
                        },
                        "state": self.state,
                    }
                }
            )
        )

    def store(self, documents: list[dict[str, Any]], state: Any) -> None:
        self.state = merge_patch(self.state, state)
        for captured in documents:
            rows = self.rows[self.bindings[captured.get("binding", 0)]]
            row_id = captured["doc"]["_meta"]["row_id"]
            if captured["doc"]["_meta"]["op"] == "d":
                del rows[row_id]
            else:
                rows[row_id] = captured["doc"]

    def reset(self, binding: str) -> None:
        """A backfill with a dataflow reset."""
        self.state["backfillRequests"] = {binding: True}
        self.rows[binding] = {}

    def _schedule(self, name: str) -> dict[str, str]:
        # Left out when there is none, as in captures from before the setting.
        schedule = self.schedules.get(name, self.schedule)
        return {"schedule": schedule} if schedule else {}

    def saved(self, binding: str) -> dict[str, Any]:
        return self.state["bindingStateV1"][binding]

    def pass_time(self, passed: timedelta) -> None:
        """Move every saved time back, as if `passed` had gone by."""

        def earlier(time: str) -> str:
            return (datetime.fromisoformat(time) - passed).isoformat()

        for saved in self.state["bindingStateV1"].values():
            if "snapshot" in saved:
                saved["snapshot"]["updated_at"] = earlier(
                    saved["snapshot"]["updated_at"]
                )
            if "failed_at" in saved.get("sync_history", {}):
                saved["sync_history"]["failed_at"] = earlier(
                    saved["sync_history"]["failed_at"]
                )


@pytest.fixture(autouse=True)
def new_emit_lock(monkeypatch: pytest.MonkeyPatch):
    # The CDK's lock is global, and each test has its own event loop.
    monkeypatch.setattr(_emit, "_emit_lock", asyncio.Lock())


def quotes(refused: int, answered: int) -> FakeHTTP:
    """An account whose first quotes are refused. The others have one line item."""
    details: dict[int, Any] = {i: DETAILS_UNAVAILABLE for i in range(refused)}
    for i in range(refused, refused + answered):
        details[i] = {
            **quote_row(i),
            "summary": {},
            "line_items": [{"sku": f"sku-{i}"}],
        }
    return account(details)


class SlowQuotes(FakeHTTP):
    async def request(self, log: Any, url: str, *args: Any, **kwargs: Any):
        if "/api/v2/quote/" in url:
            await asyncio.sleep(0.02)
        return await super().request(log, url, *args, **kwargs)


BOTH = pytest.mark.parametrize("binding", ["quotes", "line_items"])


@BOTH
@pytest.mark.asyncio
async def test_a_failed_sync_waits_before_reading_again(binding: str):
    capture = Capture(binding)
    assert await capture.run(quotes(0, 20)) is None
    good = capture.saved(binding)["snapshot"]
    rows = dict(capture.rows[binding])
    assert len(rows) == 20

    capture.pass_time(timedelta(days=1))
    good = capture.saved(binding)["snapshot"]
    error = await capture.run(quotes(20, 0))
    assert error and "20 of 20 listed quotes" in error
    # Not recorded as a sync, and nothing stored was touched.
    assert capture.saved(binding)["snapshot"] == good
    assert capture.saved(binding)["sync_history"]["failures"] == 1
    assert capture.rows[binding] == rows

    # The runtime restarts the capture at once. It sends no requests for an hour.
    http = quotes(0, 20)
    assert await capture.run(http) is None
    assert http.calls == []
    capture.pass_time(timedelta(minutes=59))
    assert await capture.run(http) is None
    assert http.calls == []

    capture.pass_time(timedelta(minutes=2))
    assert await capture.run(http) is None
    assert http.calls
    assert capture.saved(binding)["sync_history"] == {
        "refused": 0,
        "unexplained": 0,
        "listed": 20,
        "failures": 0,
    }
    assert capture.saved(binding)["snapshot"]["last_count"] == 20
    updated_at = datetime.fromisoformat(
        capture.saved(binding)["snapshot"]["updated_at"]
    )
    assert datetime.now(tz=UTC) - updated_at < timedelta(minutes=1)


@pytest.mark.asyncio
async def test_a_failed_sync_is_stored_before_the_capture_stops():
    # An error that arrives first could make the runtime drop the record.
    assert await Capture("quotes").run(quotes(20, 0), stores=False) is None


@pytest.mark.asyncio
async def test_a_record_that_is_never_stored_does_not_hide_the_error(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(resources, "SAVE_TIMEOUT_SECONDS", 0.01)
    error = await Capture("quotes").run(quotes(20, 0), stores=False)
    assert error and "20 of 20 listed quotes" in error


@pytest.mark.asyncio
async def test_a_good_sync_that_cannot_be_recorded_is_not_stored(
    monkeypatch: pytest.MonkeyPatch,
):
    # The next sync would be judged by a count that is out of date.
    monkeypatch.setattr(resources, "SAVE_TIMEOUT_SECONDS", 0)
    capture = Capture("quotes")
    error = await capture.run(quotes(0, 20))
    assert error and "didn't confirm" in error
    assert capture.rows["quotes"] == {}


@pytest.mark.asyncio
async def test_the_first_sync_waits_too():
    capture = Capture("quotes")
    assert await capture.run(quotes(20, 0))
    http = quotes(0, 20)
    assert await capture.run(http) is None
    assert http.calls == []


@pytest.mark.parametrize(
    "interval, hours", [("P1D", [1, 2, 4, 8, 16, 16]), ("PT3H", [1, 2, 3, 3])]
)
@pytest.mark.asyncio
async def test_the_wait_doubles_up_to_the_interval(interval: str, hours: list[int]):
    capture = Capture("quotes", interval=interval)
    assert await capture.run(quotes(20, 0))
    for wait in hours:
        capture.pass_time(timedelta(hours=wait, minutes=-1))
        http = quotes(20, 0)
        assert await capture.run(http, 0.05) is None
        assert http.calls == []
        capture.pass_time(timedelta(minutes=2))
        assert await capture.run(quotes(20, 0))
    assert capture.saved("quotes")["sync_history"]["failures"] == len(hours) + 1


@BOTH
@pytest.mark.asyncio
async def test_a_jump_in_refusals_keeps_the_stored_rows(binding: str):
    capture = Capture(binding)
    await capture.run(quotes(5, 95))
    rows = dict(capture.rows[binding])

    # 40% refused: too few for the old fixed limit of half.
    capture.pass_time(timedelta(days=1))
    error = await capture.run(quotes(40, 60))
    assert error and "40 of 100 listed quotes" in error
    assert capture.rows[binding] == rows

    # Lasting through the retry doesn't make it right.
    capture.pass_time(timedelta(hours=1))
    assert await capture.run(quotes(40, 60))
    assert capture.rows[binding] == rows

    # The outage passes, and the next attempt is judged by the last good sync.
    capture.pass_time(timedelta(hours=2))
    assert await capture.run(quotes(5, 95)) is None
    assert capture.saved(binding)["sync_history"] == {
        "refused": 5,
        "unexplained": 5,
        "listed": 100,
        "failures": 0,
    }
    assert capture.saved(binding)["snapshot"]["last_count"] == len(rows)


@BOTH
@pytest.mark.asyncio
async def test_upgrade_drafts_do_not_hide_a_new_majority(binding: str):
    def with_two_drafts(http: FakeHTTP) -> FakeHTTP:
        for row in http.responses[(api.QUOTES_PATH, 0)]["quotes"][:2]:
            row["quote_upgrade_required"] = True
        return http

    capture = Capture(binding)
    assert await capture.run(with_two_drafts(quotes(6, 4))) is None
    assert capture.saved(binding)["sync_history"]["unexplained"] == 4
    rows = dict(capture.rows[binding])

    capture.pass_time(timedelta(days=1))
    error = await capture.run(with_two_drafts(quotes(9, 3)))
    assert error and "9 of 12 listed quotes" in error
    assert capture.rows[binding] == rows


@pytest.mark.parametrize("refused", [40, 60])
@pytest.mark.asyncio
async def test_a_reset_accepts_a_jump_and_clears_the_wait(refused: int):
    capture = Capture("line_items")
    await capture.run(quotes(5, 95))
    capture.pass_time(timedelta(days=1))
    assert await capture.run(quotes(refused, 100 - refused))
    capture.reset("line_items")
    for _ in range(2):
        assert await capture.run(quotes(refused, 100 - refused)) is None
        assert len(capture.rows["line_items"]) == 100 - refused
        assert capture.saved("line_items")["sync_history"] == {
            "refused": refused,
            "unexplained": refused,
            "listed": 100,
            "failures": 0,
        }
        capture.pass_time(timedelta(days=1))


@BOTH
@pytest.mark.asyncio
async def test_empty_quote_list_after_rows_deletes_nothing(binding: str):
    # After a restart, the only record of the rows is the saved state.
    capture = Capture(binding)
    await capture.run(quotes(0, 2))
    capture.pass_time(timedelta(days=1))
    error = await capture.run(account({}))
    assert error and "empty quote list" in error
    assert len(capture.rows[binding]) == 2


@BOTH
@pytest.mark.asyncio
async def test_empty_quote_list_without_rows_is_fine(binding: str):
    capture = Capture(binding)
    assert await capture.run(account({})) is None
    capture.pass_time(timedelta(days=1))
    assert await capture.run(account({})) is None
    assert capture.saved(binding)["snapshot"]["last_count"] == 0


@pytest.mark.asyncio
async def test_refusing_the_only_quotes_with_line_items_deletes_nothing():
    # One refusal passes the count check, but every stored row would go.
    others: dict[int, Any] = {i: [] for i in range(2, 11)}
    capture = Capture("line_items")
    await capture.run(account({1: ["a", "b"], **others}))
    capture.pass_time(timedelta(days=1))
    error = await capture.run(account({1: DETAILS_UNAVAILABLE, **others}))
    assert error and "the last snapshot had rows" in error
    assert len(capture.rows["line_items"]) == 2


@pytest.mark.asyncio
async def test_state_saved_by_an_earlier_image_loads():
    capture = Capture("quotes")
    await capture.run(quotes(5, 15))
    del capture.saved("quotes")["sync_history"]
    capture.pass_time(timedelta(days=1))
    assert await capture.run(quotes(5, 15)) is None
    assert capture.saved("quotes")["sync_history"]["refused"] == 5


@pytest.mark.asyncio
async def test_another_bindings_error_waits_for_the_quotes_being_read(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(resources, "HOLD_ERROR_POLL_SECONDS", 0.01)
    # An error stops the capture, and this long after it the CDK cancels every read.
    monkeypatch.setattr(base_capture_connector, "GRACEFUL_SHUTDOWN_TIMEOUT", 0.02)

    http = SlowQuotes({**quotes(0, 10).responses, (api.USERS_PATH, None): NOT_ALLOWED})
    capture = Capture("quotes", "users")
    error = await capture.run(http, 5)
    assert error and "Forbidden" in error
    assert len(capture.rows["quotes"]) == 10
    assert capture.saved("users")["sync_history"]["failures"] == 1

    # The quotes are done, and users waits, so the restarted capture is idle.
    http.calls.clear()
    assert await capture.run(http) is None
    assert http.calls == []


@pytest.mark.asyncio
async def test_an_error_does_not_wait_for_syncs_that_start_later(
    monkeypatch: pytest.MonkeyPatch,
):
    # The interval is shorter than a sync, so quotes are being read all the time.
    monkeypatch.setattr(resources, "HOLD_ERROR_POLL_SECONDS", 0.03)
    http = SlowQuotes({**quotes(0, 10).responses, (api.USERS_PATH, None): NOT_ALLOWED})
    error = await Capture("quotes", "line_items", "users", interval="PT0.001S").run(
        http, 2
    )
    assert error and "Forbidden" in error


@pytest.mark.asyncio
async def test_only_upgrade_drafts_leave_the_other_bindings_running():
    http = account({i: needs_upgrade(quote_row(i)) for i in range(20)})
    http.responses[(api.USERS_PATH, None)] = {"users": [{"id": 1}]}
    capture = Capture("quotes", "line_items", "users")
    assert await capture.run(http) is None
    assert {name: len(rows) for name, rows in capture.rows.items()} == {
        "quotes": 20,
        "line_items": 0,
        "users": 1,
    }
