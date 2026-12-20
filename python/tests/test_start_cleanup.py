"""A client a wrapper built itself is closed once if starting the session fails."""

import asyncio
import logging
import traceback
from typing import Any, Callable, Dict, List
from unittest.mock import MagicMock

import pytest

from cellaflow import durable_tools
from cellaflow.decorators import workflow
from cellaflow.v1 import service_pb2


@pytest.fixture
def made(monkeypatch: Any) -> Dict[str, Any]:
    """Stands in for the client constructor, where the SDK looks it up.

    `clients` collects each client built; set `configure` to shape the next.
    """
    state: Dict[str, Any] = {"clients": [], "configure": lambda c: None}

    def build(**_: Any) -> MagicMock:
        c = MagicMock()
        c.start_session.return_value = service_pb2.StartSessionResponse(
            session_id="s", version="1.0.0"
        )
        state["configure"](c)
        state["clients"].append(c)
        return c

    monkeypatch.setattr("cellaflow.decorators.CellaflowClient", build)
    monkeypatch.setattr("cellaflow.durable.CellaflowClient", build)
    return state


def _sync() -> Any:
    @workflow(version="1.0.0")
    def wf() -> str:
        return "ok"

    return wf


def _async() -> Any:
    @workflow(version="1.0.0")
    async def wf() -> str:
        return "ok"

    return lambda: asyncio.run(wf())


def _tools() -> Any:
    def run() -> None:
        with durable_tools("thread-1"):
            pass

    return run


ENTRY_PATHS = [_sync, _async, _tools]


@pytest.mark.parametrize("entry", ENTRY_PATHS)
def test_failed_start_closes_the_client_once(
    entry: Callable[[], Any], made: Dict[str, Any]
) -> None:
    start_error = RuntimeError("engine down")
    made["configure"] = lambda c: setattr(c.start_session, "side_effect", start_error)

    with pytest.raises(RuntimeError) as info:
        entry()()

    assert info.value is start_error
    clients: List[MagicMock] = made["clients"]
    assert len(clients) == 1
    clients[0].close.assert_called_once_with()


@pytest.mark.parametrize("entry", ENTRY_PATHS)
def test_close_failure_does_not_replace_the_start_error(
    entry: Callable[[], Any], made: Dict[str, Any]
) -> None:
    start_error = RuntimeError("engine down")

    def configure(c: MagicMock) -> None:
        c.start_session.side_effect = start_error
        c.close.side_effect = OSError("close failed")

    made["configure"] = configure

    with pytest.raises(RuntimeError) as info:
        entry()()

    assert info.value is start_error
    assert info.value.__context__ is None
    made["clients"][0].close.assert_called_once_with()
    # The traceback still reaches the helper's call to start_session.
    frames = [f.name for f in traceback.extract_tb(info.value.__traceback__)]
    assert "_start_session_or_close" in frames


def test_failing_log_handler_does_not_replace_the_start_error(
    made: Dict[str, Any],
) -> None:
    class Exploding(logging.Handler):
        def handle(self, record: logging.LogRecord) -> bool:
            raise RuntimeError("handler failed")

    start_error = RuntimeError("engine down")

    def configure(c: MagicMock) -> None:
        c.start_session.side_effect = start_error
        c.close.side_effect = OSError("close failed")

    made["configure"] = configure
    handler = Exploding(level=logging.DEBUG)
    root = logging.getLogger()
    old_level = root.level
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)
    try:
        with pytest.raises(RuntimeError) as info:
            _sync()()
    finally:
        root.removeHandler(handler)
        root.setLevel(old_level)

    assert info.value is start_error


def test_base_exception_from_start_still_closes(made: Dict[str, Any]) -> None:
    made["configure"] = lambda c: setattr(
        c.start_session, "side_effect", KeyboardInterrupt()
    )

    with pytest.raises(KeyboardInterrupt):
        _sync()()

    made["clients"][0].close.assert_called_once_with()


@pytest.mark.parametrize("entry", [_sync, _async])
def test_successful_start_does_not_close_the_client(
    entry: Callable[[], Any], made: Dict[str, Any]
) -> None:
    assert entry()() == "ok"
    made["clients"][0].close.assert_not_called()


def test_durable_tools_successful_start_does_not_close_the_client(
    made: Dict[str, Any],
) -> None:
    _tools()()
    made["clients"][0].close.assert_not_called()


@pytest.mark.parametrize("entry", ENTRY_PATHS)
def test_constructor_failure_propagates(
    entry: Callable[[], Any], monkeypatch: Any
) -> None:
    def refuse(**_: Any) -> None:
        raise ValueError("bad api_key")

    monkeypatch.setattr("cellaflow.decorators.CellaflowClient", refuse)
    monkeypatch.setattr("cellaflow.durable.CellaflowClient", refuse)

    with pytest.raises(ValueError, match="bad api_key"):
        entry()()
