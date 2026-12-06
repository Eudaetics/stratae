"""
Unit tests for the dispatchers.

This test suite verifies the following behaviors:

- fan_out and fan_out_async run every call in order and return each failure with its key.
- A BaseException that isn't an Exception propagates at once and stops the calls after it.
- fan_out_async awaits each call before starting the next.
- respond and respond_async return the one call's result.
- respond and respond_async refuse no calls and several calls before calling anything, with
  errors that are MessagingErrors and LookupErrors.
- dispatcher_for finds a dispatcher by the pattern's exact type, and refuses a type it lacks.
- The default dispatcher mappings hold pub/sub and request, and are read-only.
"""

import asyncio
from collections.abc import Awaitable, Callable

import pytest

from stratae.messaging.dispatch import (
    ASYNC_DISPATCHERS,
    SYNC_DISPATCHERS,
    dispatcher_for,
    fan_out,
    fan_out_async,
    respond,
    respond_async,
)
from stratae.messaging.errors import (
    MessagingError,
    MultipleRespondersError,
    NoResponderError,
)
from stratae.messaging.event import Immediate, PubSub, Request, Signal, pubsub, request

_SAVED = pubsub(name="saved")
_PRICE = request(name="price", reply=int)


class _LoudPubSub(PubSub[Immediate]):
    """A pub/sub subclass, which inherits no dispatcher."""

    __slots__ = ()


def _recording(ran: list[str], key: str) -> Callable[[], None]:
    """Make a call that records its key when it runs."""

    def call() -> None:
        ran.append(key)

    return call


def _raising(ran: list[str], key: str, error: BaseException) -> Callable[[], None]:
    """Make a call that records its key, then raises the error."""

    def call() -> None:
        ran.append(key)
        raise error

    return call


def _awaitable(call: Callable[[], None]) -> Callable[[], Awaitable[None]]:
    """Make an async call that yields to the loop, then runs the sync one."""

    async def run() -> None:
        await asyncio.sleep(0)
        call()

    return run


async def test_fan_out_runs_every_call_and_returns_failures() -> None:
    """
    Both fan-outs should run every call and return each failure with its key, in order.

    Given: Four calls, the second and fourth raising
    When: fan_out and fan_out_async run them
    Then: All four run in order, and the two failures come back with their keys
    """
    # Arrange
    late, missing = ValueError("late"), KeyError("missing")
    ran: list[str] = []
    calls = {
        "a": _recording(ran, "a"),
        "b": _raising(ran, "b", late),
        "c": _recording(ran, "c"),
        "d": _raising(ran, "d", missing),
    }

    # Act
    failures = fan_out(_SAVED, calls)
    async_failures = await fan_out_async(
        _SAVED, {key: _awaitable(call) for key, call in calls.items()}
    )

    # Assert
    assert ran == ["a", "b", "c", "d"] * 2
    assert failures == [("b", late), ("d", missing)]
    assert async_failures == [("b", late), ("d", missing)]
    assert fan_out(_SAVED, {}) == []


async def test_base_exceptions_propagate_at_once() -> None:
    """
    A BaseException that isn't an Exception should propagate at once, from both fan-outs.

    Given: Three calls, the second raising KeyboardInterrupt
    When: fan_out and fan_out_async run them
    Then: KeyboardInterrupt propagates from each, and the third call never runs
    """
    # Arrange
    ran: list[str] = []
    calls = {
        "a": _recording(ran, "a"),
        "b": _raising(ran, "b", KeyboardInterrupt()),
        "c": _recording(ran, "c"),
    }

    # Act / Assert
    with pytest.raises(KeyboardInterrupt):
        fan_out(_SAVED, calls)
    with pytest.raises(KeyboardInterrupt):
        await fan_out_async(_SAVED, {key: _awaitable(call) for key, call in calls.items()})
    assert ran == ["a", "b"] * 2


async def test_fan_out_async_runs_one_call_at_a_time() -> None:
    """
    fan_out_async should await each call before starting the next.

    Given: Two async calls, each yielding to the loop between its start and its end
    When: fan_out_async runs them
    Then: The first ends before the second starts
    """
    # Arrange
    steps: list[str] = []

    def stepping(key: str) -> Callable[[], Awaitable[None]]:
        async def call() -> None:
            steps.append(f"start {key}")
            await asyncio.sleep(0)
            steps.append(f"end {key}")

        return call

    # Act
    await fan_out_async(_SAVED, {"a": stepping("a"), "b": stepping("b")})

    # Assert
    assert steps == ["start a", "end a", "start b", "end b"]


async def test_respond_returns_the_one_reply() -> None:
    """
    Both responds should return the one call's result.

    Given: One call returning 42, sync and async
    When: respond and respond_async run it
    Then: Each returns 42
    """

    # Arrange
    async def answer() -> int:
        await asyncio.sleep(0)
        return 42

    # Act / Assert
    assert respond(_PRICE, {"price": lambda: 42}) == 42
    assert await respond_async(_PRICE, {"price": answer}) == 42


async def test_respond_refuses_none_and_several() -> None:
    """
    Both responds should refuse no calls and several calls before calling anything.

    Given: No calls, and two calls that record when they run
    When: respond and respond_async are given each
    Then: Each raises its error with its message, the errors are MessagingErrors and
        LookupErrors, and no call runs
    """
    # Arrange
    ran: list[str] = []
    two = {"a": _recording(ran, "a"), "b": _recording(ran, "b")}
    async_two = {key: _awaitable(call) for key, call in two.items()}
    none = r"^no responder attached to request 'price'$"
    several = r"^request 'price' has 2 responders; exactly one is required$"

    # Act / Assert
    with pytest.raises(NoResponderError, match=none):
        respond(_PRICE, {})
    with pytest.raises(NoResponderError, match=none):
        await respond_async(_PRICE, {})
    with pytest.raises(MultipleRespondersError, match=several):
        respond(_PRICE, two)
    with pytest.raises(MultipleRespondersError, match=several):
        await respond_async(_PRICE, async_two)
    assert ran == []
    for error in (NoResponderError, MultipleRespondersError):
        assert issubclass(error, MessagingError)
        assert issubclass(error, LookupError)


def test_dispatcher_lookup_is_exact() -> None:
    """
    dispatcher_for should find a dispatcher by the pattern's exact type only.

    Given: The default sync dispatchers, and a PubSub subclass
    When: Each pattern's dispatcher is looked up
    Then: PubSub and Request find theirs, and the subclass is refused with its message
    """
    # Arrange
    loud = Signal("lint", _LoudPubSub())
    refusal = r"^Events has no dispatcher for '_LoudPubSub' events like 'lint'; give it one$"

    # Act / Assert
    assert dispatcher_for("Events", SYNC_DISPATCHERS, _SAVED, PubSub()) is fan_out
    assert dispatcher_for("Events", SYNC_DISPATCHERS, _PRICE, Request(int)) is respond
    with pytest.raises(TypeError, match=refusal):
        dispatcher_for("Events", SYNC_DISPATCHERS, loud, loud.pattern)


def test_default_dispatchers_cover_pubsub_and_request_and_are_read_only() -> None:
    """
    The default mappings should hold pub/sub and request, and refuse writes.

    Given: The sync and async default mappings
    When: They're read and written to
    Then: Each maps PubSub and Request to its dispatchers, and a write raises TypeError
    """
    # Act / Assert
    assert dict(SYNC_DISPATCHERS) == {PubSub: fan_out, Request: respond}
    assert dict(ASYNC_DISPATCHERS) == {PubSub: fan_out_async, Request: respond_async}
    with pytest.raises(TypeError, match="does not support item assignment"):
        SYNC_DISPATCHERS[_LoudPubSub] = fan_out  # pyright: ignore[reportIndexIssue]
    with pytest.raises(TypeError, match="does not support item assignment"):
        ASYNC_DISPATCHERS[_LoudPubSub] = fan_out_async  # pyright: ignore[reportIndexIssue]
