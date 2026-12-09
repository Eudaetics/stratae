"""
Unit tests for the dispatchers.

This test suite verifies the following behaviors:

- FanOut and AsyncFanOut give each call the payload.
- FanOut and AsyncFanOut run every call in order, pass each failure to on_failure with its
  event and delivery as it happens, and return None.
- on_failure is log_failures by default, which logs each failure at ERROR on stratae.messaging,
  with its traceback.
- An on_failure that raises is logged against it, and the fan-out returns.
- A BaseException that isn't an Exception propagates at once and stops the calls after it.
- AsyncFanOut awaits each call before starting the next.
- respond and respond_async give the one call the payload, and return its result.
- respond and respond_async refuse no calls and several calls before calling anything, with
  errors that are MessagingErrors and LookupErrors.
- dispatcher_for finds a dispatcher by the pattern's exact type, and refuses a type it lacks.
- The default dispatcher mappings hold pub/sub and request, and are read-only.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable

import pytest

from stratae.messaging.delivery import AnyDelivery, Local
from stratae.messaging.dispatch import (
    ASYNC_DISPATCHERS,
    SYNC_DISPATCHERS,
    AsyncFanOut,
    FanOut,
    dispatcher_for,
    log_failures,
    respond,
    respond_async,
)
from stratae.messaging.errors import (
    MessagingError,
    MultipleRespondersError,
    NoResponderError,
)
from stratae.messaging.event import Event, Immediate, Named, PubSub, Request, pubsub, request


class _Saved:
    """An empty payload."""


class _Price:
    """Another empty payload."""


class _Lint:
    """A third empty payload."""


_SAVED = pubsub(_Saved, name="saved")
_PRICE = request(_Price, name="price", reply=int)


class _LoudPubSub(PubSub[Immediate]):
    """A pub/sub subclass, which inherits no dispatcher."""

    __slots__ = ()


def _recording(ran: list[str], key: str) -> Callable[[_Saved], None]:
    """Make a call that records its key when it runs."""

    def call(_saved: _Saved) -> None:
        ran.append(key)

    return call


def _raising(ran: list[str], key: str, error: BaseException) -> Callable[[_Saved], None]:
    """Make a call that records its key, then raises the error."""

    def call(_saved: _Saved) -> None:
        ran.append(key)
        raise error

    return call


def _awaitable(call: Callable[[_Saved], None]) -> Callable[[_Saved], Awaitable[None]]:
    """Make an async call that yields to the loop, then runs the sync one."""

    async def run(saved: _Saved) -> None:
        await asyncio.sleep(0)
        call(saved)

    return run


def _keyed[C: Callable[..., object]](*calls: C) -> dict[AnyDelivery, C]:
    """Key each call by a local delivery of itself."""
    return {Local(call): call for call in calls}


def _awaited(
    calls: dict[AnyDelivery, Callable[[_Saved], None]],
) -> dict[AnyDelivery, Callable[[_Saved], Awaitable[None]]]:
    """Make each call async, keyed by the same delivery."""
    return {delivery: _awaitable(call) for delivery, call in calls.items()}


async def test_fan_out_gives_each_call_the_payload() -> None:
    """
    Both fan-outs should give each call the payload.

    Given: Two calls that record what they're given
    When: FanOut and AsyncFanOut run them with one payload
    Then: Each call was given that payload, by both
    """
    # Arrange
    given: list[_Saved] = []
    saved = _Saved()

    def first(payload: _Saved) -> None:
        given.append(payload)

    def second(payload: _Saved) -> None:
        given.append(payload)

    calls = _keyed(first, second)

    # Act
    FanOut()(_SAVED, calls, saved)
    await AsyncFanOut()(_SAVED, _awaited(calls), saved)

    # Assert
    assert given == [saved] * 4
    assert all(payload is saved for payload in given)


async def test_fan_out_reports_each_failure_and_returns_none() -> None:
    """
    Both fan-outs should run every call, tell on_failure of each failure, and return None.

    Given: Four calls, the second and fourth raising
    When: FanOut and AsyncFanOut run them, each with an on_failure that records
    Then: All four run in order, on_failure gets the event, delivery and error of each
        failure in order, and each returns None
    """
    # Arrange
    late, missing = ValueError("late"), KeyError("missing")
    ran: list[str] = []
    failures: list[tuple[Named, AnyDelivery, Exception]] = []
    b, d = _raising(ran, "b", late), _raising(ran, "d", missing)
    calls = _keyed(_recording(ran, "a"), b, _recording(ran, "c"), d)

    def record(event: Named, delivery: AnyDelivery, error: Exception) -> None:
        failures.append((event, delivery, error))

    # Act
    result = FanOut(record)(_SAVED, calls, _Saved())
    async_result = await AsyncFanOut(record)(_SAVED, _awaited(calls), _Saved())

    # Assert
    assert ran == ["a", "b", "c", "d"] * 2
    assert failures == [(_SAVED, Local(b), late), (_SAVED, Local(d), missing)] * 2
    assert result is None
    assert async_result is None


async def test_log_failures_logs_with_traceback(caplog: pytest.LogCaptureFixture) -> None:
    """
    By default, each failure should be logged at ERROR on stratae.messaging, with its traceback.

    Given: A call that raises
    When: FanOut and AsyncFanOut run it with their default on_failure
    Then: Each logs one ERROR record naming the delivery and the event, carrying the error
    """
    # Arrange
    error = RuntimeError("the audit store is down")

    def audit(_saved: _Saved) -> None:
        raise error

    # Act
    with caplog.at_level(logging.ERROR, logger="stratae.messaging"):
        FanOut()(_SAVED, {Local(audit): audit}, _Saved())
        await AsyncFanOut()(_SAVED, {Local(audit): _awaitable(audit)}, _Saved())

    # Assert
    assert FanOut().on_failure is log_failures
    assert AsyncFanOut().on_failure is log_failures
    assert len(caplog.records) == 2
    for record in caplog.records:
        assert record.name == "stratae.messaging"
        assert record.levelno == logging.ERROR
        assert record.getMessage() == f"{Local(audit)!r} failed handling 'saved'"
        assert record.exc_info is not None
        assert record.exc_info[1] is error


async def test_failing_on_failure_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    """
    An on_failure that raises should be logged against it, and the fan-out should return.

    Given: An on_failure that raises, and a call that raises
    When: FanOut and AsyncFanOut run the call
    Then: Each returns, and logs the on_failure's own error against it
    """
    # Arrange
    broken = RuntimeError("the report channel is down")

    def report(event: Named, delivery: AnyDelivery, error: Exception) -> None:
        raise broken

    down = RuntimeError("the audit store is down")

    def audit(_saved: _Saved) -> None:
        raise down

    # Act
    with caplog.at_level(logging.ERROR, logger="stratae.messaging"):
        FanOut(report)(_SAVED, {Local(audit): audit}, _Saved())
        await AsyncFanOut(report)(_SAVED, {Local(audit): _awaitable(audit)}, _Saved())

    # Assert
    assert len(caplog.records) == 2
    for record in caplog.records:
        assert record.getMessage() == f"{report!r} failed handling 'saved'"
        assert record.exc_info is not None
        assert record.exc_info[1] is broken


async def test_base_exceptions_propagate_at_once() -> None:
    """
    A BaseException that isn't an Exception should propagate at once, from both fan-outs.

    Given: Three calls, the second raising KeyboardInterrupt
    When: FanOut and AsyncFanOut run them
    Then: KeyboardInterrupt propagates from each, and the third call never runs
    """
    # Arrange
    ran: list[str] = []
    calls = _keyed(
        _recording(ran, "a"), _raising(ran, "b", KeyboardInterrupt()), _recording(ran, "c")
    )

    # Act / Assert
    with pytest.raises(KeyboardInterrupt):
        FanOut()(_SAVED, calls, _Saved())
    with pytest.raises(KeyboardInterrupt):
        await AsyncFanOut()(_SAVED, _awaited(calls), _Saved())
    assert ran == ["a", "b"] * 2


async def test_fan_out_async_runs_one_call_at_a_time() -> None:
    """
    AsyncFanOut should await each call before starting the next.

    Given: Two async calls, each yielding to the loop between its start and its end
    When: AsyncFanOut runs them
    Then: The first ends before the second starts
    """
    # Arrange
    steps: list[str] = []

    def stepping(key: str) -> Callable[[_Saved], Awaitable[None]]:
        async def call(_saved: _Saved) -> None:
            steps.append(f"start {key}")
            await asyncio.sleep(0)
            steps.append(f"end {key}")

        return call

    # Act
    await AsyncFanOut()(_SAVED, _keyed(stepping("a"), stepping("b")), _Saved())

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
    def price(_price: _Price) -> int:
        return 42

    async def answer(_price: _Price) -> int:
        await asyncio.sleep(0)
        return 42

    # Act / Assert
    assert respond(_PRICE, {Local(price): price}, _Price()) == 42
    assert await respond_async(_PRICE, {Local(answer): answer}, _Price()) == 42


async def test_respond_gives_its_call_the_payload() -> None:
    """
    Both responds should give the one call the payload.

    Given: One call returning what it's given, sync and async
    When: respond and respond_async run it with one payload
    Then: Each returns that payload
    """
    # Arrange
    asked = _Price()

    def echo(payload: _Price) -> _Price:
        return payload

    async def echo_async(payload: _Price) -> _Price:
        await asyncio.sleep(0)
        return payload

    # Act / Assert
    assert respond(_PRICE, {Local(echo): echo}, asked) is asked
    assert await respond_async(_PRICE, {Local(echo_async): echo_async}, asked) is asked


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
    two = _keyed(_recording(ran, "a"), _recording(ran, "b"))
    async_two = _awaited(two)
    none = r"^no responder attached to request 'price'$"
    several = r"^request 'price' has 2 responders; exactly one is required$"

    # Act / Assert
    with pytest.raises(NoResponderError, match=none):
        respond(_PRICE, {}, _Price())
    with pytest.raises(NoResponderError, match=none):
        await respond_async(_PRICE, {}, _Price())
    with pytest.raises(MultipleRespondersError, match=several):
        respond(_PRICE, two, _Saved())
    with pytest.raises(MultipleRespondersError, match=several):
        await respond_async(_PRICE, async_two, _Saved())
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
    loud = Event("lint", _Lint, _LoudPubSub())
    refusal = r"^no dispatcher for '_LoudPubSub' events like 'lint'; give one in dispatchers=$"

    # Act / Assert
    assert dispatcher_for(SYNC_DISPATCHERS, _SAVED, PubSub()) == FanOut()
    assert dispatcher_for(SYNC_DISPATCHERS, _PRICE, Request(int)) is respond
    with pytest.raises(TypeError, match=refusal):
        dispatcher_for(SYNC_DISPATCHERS, loud, loud.pattern)


def test_default_dispatchers_cover_pubsub_and_request_and_are_read_only() -> None:
    """
    The default mappings should hold pub/sub and request, and refuse writes.

    Given: The sync and async default mappings
    When: They're read and written to
    Then: Each maps PubSub and Request to its dispatchers, and a write raises TypeError
    """
    # Act / Assert
    assert dict(SYNC_DISPATCHERS) == {PubSub: FanOut(), Request: respond}
    assert dict(ASYNC_DISPATCHERS) == {PubSub: AsyncFanOut(), Request: respond_async}
    with pytest.raises(TypeError, match="does not support item assignment"):
        SYNC_DISPATCHERS[_LoudPubSub] = FanOut()  # pyright: ignore[reportIndexIssue]
    with pytest.raises(TypeError, match="does not support item assignment"):
        ASYNC_DISPATCHERS[_LoudPubSub] = AsyncFanOut()  # pyright: ignore[reportIndexIssue]
