"""`on_status`: the observer of what the engine answered for a step call.
Uses a scripted engine client, so no engine is needed."""

# `tool(...)` with arguments is not typed yet; the unit tests cast it instead.
# mypy: disable-error-code="untyped-decorator"

import dataclasses
import gc
import inspect
import logging
import warnings
from typing import Any, Iterator, List

import grpc
import pytest

from cellaflow import LeaseLostError, StepArbitrationEvent, step, tool
from cellaflow.context import WorkflowContext
from cellaflow.serialization import serialize
from cellaflow.v1 import common_pb2, idempotency_pb2
from tests.test_lease_check import ScriptedClient, _Refused, _ShiftedTime

IN_PROGRESS = idempotency_pb2.CheckCacheResponse(
    status=idempotency_pb2.CACHE_STATUS_IN_PROGRESS, retry_after_ms=1
)
HIT = idempotency_pb2.CheckCacheResponse(
    status=idempotency_pb2.CACHE_STATUS_HIT,
    current_sequence=0,
    cached_result=common_pb2.StepResult(output_payload=serialize({"result": "cached"})),
)
UNKNOWN = idempotency_pb2.CheckCacheResponse(
    status=idempotency_pb2.CACHE_STATUS_UNSPECIFIED
)


def session(client: ScriptedClient, **kw: Any) -> WorkflowContext:
    return WorkflowContext(
        client=client,  # type: ignore[arg-type]
        session_id="s-status",
        workflow_version="1.0.0",
        coordination_id="order-1",
        history_known=True,
        **kw,
    )


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch: Any) -> Iterator[None]:
    monkeypatch.setattr("cellaflow.decorators.time.sleep", lambda s: None)
    yield


def test_event_is_a_frozen_dataclass() -> None:
    event = StepArbitrationEvent("acquired", "f", "s", 0)
    assert dataclasses.is_dataclass(event)
    with pytest.raises(dataclasses.FrozenInstanceError):
        event.status = "cache_hit"  # type: ignore[misc]


def test_in_progress_then_acquired_report_actual_answers_in_order() -> None:
    client = ScriptedClient(answers=[IN_PROGRESS, IN_PROGRESS])
    events: List[StepArbitrationEvent] = []
    ran: List[int] = []

    @step(on_status=events.append)
    def charge() -> str:
        ran.append(len(events))
        return "ok"

    with session(client).bind():
        assert charge() == "ok"
    assert [e.status for e in events] == ["in_progress", "in_progress", "acquired"]
    assert all(e.step_name == "charge" and e.session_id == "s-status" for e in events)
    assert all(e.sequence == 1 for e in events)
    # The function ran only after the acquired event.
    assert ran == [3]
    # No extra RPCs: one per answer, with unchanged arguments.
    assert len(client.acquires) == 3
    assert {a["sequence"] for a in client.acquires} == {1}
    assert len(client.commits) == 1


def test_tool_forwards_on_status_through_partial() -> None:
    client = ScriptedClient()
    events: List[str] = []

    @tool(on_status=lambda e: events.append(e.status))
    def charge() -> str:
        return "ok"

    with session(client).bind():
        charge()
    assert events == ["acquired"]


def test_hit_is_reported_and_runs_no_body() -> None:
    client = ScriptedClient(answers=[HIT])
    events: List[StepArbitrationEvent] = []

    @step(on_status=events.append)
    def charge() -> str:
        raise AssertionError("must not run")

    with session(client).bind():
        assert charge() == "cached"
    assert [e.status for e in events] == ["cache_hit"]


def test_hit_is_reported_before_the_cached_response_is_decoded() -> None:
    bad = idempotency_pb2.CheckCacheResponse(
        status=idempotency_pb2.CACHE_STATUS_HIT,
        current_sequence=0,
        cached_result=common_pb2.StepResult(output_payload=b"\xff not json"),
    )
    client = ScriptedClient(answers=[bad])
    events: List[str] = []

    @step(on_status=lambda e: events.append(e.status))
    def charge() -> str:
        return "x"

    with session(client).bind():
        with pytest.raises(Exception):
            charge()
    assert events == ["cache_hit"]


def test_local_replay_emits_nothing() -> None:
    client = ScriptedClient()
    events: List[StepArbitrationEvent] = []

    @step(on_status=events.append)
    def charge() -> str:
        raise AssertionError("must not run")

    ctx = session(
        client,
        replayed_steps={
            1: {
                "name": "charge",
                "payload": {"result": "old"},
                "status": common_pb2.STEP_STATUS_SUCCESS,
            }
        },
    )
    with ctx.bind():
        assert charge() == "old"
    assert events == [] and client.acquires == []


def test_unknown_answer_and_rpc_errors_emit_nothing() -> None:
    events: List[StepArbitrationEvent] = []

    @step(on_status=events.append)
    def charge() -> str:
        return "ok"

    client = ScriptedClient(answers=[UNKNOWN])
    with session(client).bind():
        charge()
    assert events == []

    failing = ScriptedClient()

    def refuse(**kw: Any) -> Any:
        raise _Refused(grpc.StatusCode.INVALID_ARGUMENT, "no")

    failing.check_idempotency_cache = refuse  # type: ignore[method-assign]
    with session(failing).bind():
        with pytest.raises(grpc.RpcError):
            charge()
    assert events == []


def test_observer_exceptions_are_isolated_and_logged_safely(
    caplog: pytest.LogCaptureFixture,
) -> None:
    client = ScriptedClient(answers=[IN_PROGRESS])

    def boom(event: StepArbitrationEvent) -> None:
        raise ValueError("secret-token")

    @step(on_status=boom)
    def charge() -> str:
        return "ok"

    with caplog.at_level(logging.WARNING):
        with session(client).bind():
            assert charge() == "ok"
    text = caplog.text
    assert "raised an exception" in text and "secret-token" not in text
    assert len(client.commits) == 1


def test_base_exception_from_observer_propagates_and_releases_lease() -> None:
    client = ScriptedClient()
    ran: List[int] = []

    def stop(event: StepArbitrationEvent) -> None:
        raise KeyboardInterrupt

    @step(on_status=stop)
    def charge() -> str:
        ran.append(1)
        return "ok"

    with session(client).bind():
        with pytest.raises(KeyboardInterrupt):
            charge()
    assert ran == [] and len(client.releases) == 1 and client.commits == []


def test_slow_acquired_callback_that_outlives_the_lease_prevents_the_body(
    monkeypatch: Any,
) -> None:
    clocks = _ShiftedTime()
    monkeypatch.setattr("cellaflow.lease.time", clocks)
    client = ScriptedClient()
    ran: List[int] = []

    def slow(event: StepArbitrationEvent) -> None:
        clocks.offset = 60.0

    @tool(lease_ttl_ms=2000, on_status=slow)
    def charge() -> str:
        ran.append(1)
        return "ok"

    with session(client).bind():
        with pytest.raises(LeaseLostError):
            charge()
    assert ran == [] and client.commits == []


def test_decoration_rejects_bad_observers() -> None:
    with pytest.raises(TypeError):
        step(on_status="nope")  # type: ignore[arg-type]

    async def coro(event: StepArbitrationEvent) -> None:
        pass

    class AsyncCallable:
        async def __call__(self, event: StepArbitrationEvent) -> None:
            pass

    with pytest.raises(TypeError):
        tool(on_status=coro)
    with pytest.raises(TypeError):
        tool(on_status=AsyncCallable())


def test_a_coroutine_returned_by_a_sync_observer_is_closed_unawaited(
    caplog: pytest.LogCaptureFixture,
) -> None:
    created: List[Any] = []

    async def inner() -> None:
        pass

    def sneaky(event: StepArbitrationEvent) -> Any:
        coroutine = inner()
        created.append(coroutine)
        return coroutine

    client = ScriptedClient()

    @step(on_status=sneaky)
    def charge() -> str:
        return "ok"

    with warnings.catch_warnings():
        warnings.simplefilter("error")  # "never awaited" would fail the test
        with caplog.at_level(logging.WARNING):
            with session(client).bind():
                assert charge() == "ok"
        gc.collect()
    assert len(created) == 1
    assert inspect.getcoroutinestate(created[0]) == inspect.CORO_CLOSED
    assert "returned a coroutine" in caplog.text


def test_a_broken_logger_does_not_fail_the_step_and_exit_still_propagates(
    monkeypatch: Any,
) -> None:
    def broken_warning(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("handler is broken")

    monkeypatch.setattr("cellaflow.decorators.logger.warning", broken_warning)

    def boom(event: StepArbitrationEvent) -> None:
        raise ValueError("secret-token")

    @step(on_status=boom)
    def charge() -> str:
        return "ok"

    with session(ScriptedClient()).bind():
        assert charge() == "ok"

    def leave(event: StepArbitrationEvent) -> None:
        raise SystemExit(3)

    @step(on_status=leave)
    def other() -> str:
        return "ok"

    with session(ScriptedClient()).bind():
        with pytest.raises(SystemExit):
            other()


def test_observer_adds_no_requests_and_changes_no_arguments() -> None:
    def run(observer: Any) -> ScriptedClient:
        client = ScriptedClient(answers=[IN_PROGRESS, IN_PROGRESS])

        @step(on_status=observer)
        def charge(order: str) -> str:
            return "ok"

        with session(client).bind():
            assert charge("o-1") == "ok"
        return client

    seen: List[StepArbitrationEvent] = []
    plain, observed = run(None), run(seen.append)
    assert len(seen) == 3
    assert len(plain.acquires) == len(observed.acquires) == 3
    assert plain.acquires == observed.acquires
    assert len(plain.commits) == len(observed.commits) == 1
    assert plain.commits == observed.commits
    assert plain.releases == observed.releases == []
    assert len(plain.renewals) == len(observed.renewals)


@pytest.mark.asyncio
async def test_async_step_reports_statuses_and_runs_body_after_acquired() -> None:
    client = ScriptedClient(answers=[IN_PROGRESS])
    events: List[str] = []
    seen: List[List[str]] = []

    @step(on_status=lambda e: events.append(e.status))
    async def charge() -> str:
        seen.append(list(events))
        return "ok"

    with session(client).bind():
        assert await charge() == "ok"
    assert events == ["in_progress", "acquired"]
    assert seen == [["in_progress", "acquired"]]
    assert len(client.acquires) == 2


@pytest.mark.asyncio
async def test_async_hit_is_reported() -> None:
    client = ScriptedClient(answers=[HIT])
    events: List[str] = []

    @tool(on_status=lambda e: events.append(e.status))
    async def charge() -> str:
        raise AssertionError("must not run")

    with session(client).bind():
        assert await charge() == "cached"
    assert events == ["cache_hit"]
