"""
Unit tests for the dispatchers.

This test suite verifies the following behaviors:

- FanOut and AsyncFanOut give each call the payload.
- FanOut and AsyncFanOut run every call in order, pass each failure to on_failure with its
  event and receiver as it happens, and return None.
- on_failure is log_failures by default, which logs each failure at ERROR on stratae.messaging,
  with its traceback.
- An on_failure that raises is logged against it, and the fan-out returns.
- A BaseException that isn't an Exception propagates at once and stops the calls after it.
- AsyncFanOut awaits each call before starting the next.
- Respond and AsyncRespond give the one call the payload, and return its result.
- Respond and AsyncRespond refuse no calls and several calls before calling anything, with
  errors that are MessagingErrors and LookupErrors.
- dispatcher_for finds a dispatcher by the pattern's exact type, and refuses a type it lacks.
- The default dispatcher mappings hold pub/sub wrapped in AfterCommit or AsyncAfterCommit, and
  request, and are read-only.
- AfterCommit and AsyncAfterCommit dispatch now with no transaction open, returning the
  wrapped dispatcher's result.
- With a transaction open, they run nothing until it commits, return None, then run the
  dispatch with the event, calls and payload of the emit; a transaction that raises runs
  nothing.
- AfterCommit holds in an async transaction too; AsyncAfterCommit refuses a sync one.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

import pytest

from stratae.messaging.dispatch import (
    ASYNC_DISPATCHERS,
    SYNC_DISPATCHERS,
    AfterCommit,
    AsyncAfterCommit,
    AsyncDispatcher,
    AsyncFanOut,
    AsyncRespond,
    Dispatcher,
    FanOut,
    Respond,
    dispatcher_for,
    log_failures,
)
from stratae.messaging.errors import (
    MessagingError,
    MultipleRespondersError,
    NoResponderError,
)
from stratae.messaging.event import Event, Named, PubSub, Request, pubsub, request
from stratae.messaging.transactions import async_transaction, transaction


class _Saved:
    """An empty payload."""


class _Price:
    """Another empty payload."""


class _Lint:
    """A third empty payload."""


_SAVED = pubsub(_Saved, name="saved")
_PRICE = request(_Price, name="price", reply=int)


class _LoudPubSub(PubSub):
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


def _keyed[C: Callable[..., object]](*calls: C) -> dict[Callable[..., object], C]:
    """Key each call by itself."""
    return {call: call for call in calls}


def _awaited(
    calls: dict[Callable[..., object], Callable[[_Saved], None]],
) -> dict[Callable[..., object], Callable[[_Saved], Awaitable[None]]]:
    """Make each call async, keyed by the same receiver."""
    return {receiver: _awaitable(call) for receiver, call in calls.items()}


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
    Then: All four run in order, on_failure gets the event, receiver and error of each
        failure in order, and each returns None
    """
    # Arrange
    late, missing = ValueError("late"), KeyError("missing")
    ran: list[str] = []
    failures: list[tuple[Named, Callable[..., object], Exception]] = []
    b, d = _raising(ran, "b", late), _raising(ran, "d", missing)
    calls = _keyed(_recording(ran, "a"), b, _recording(ran, "c"), d)

    def record(event: Named, receiver: Callable[..., object], error: Exception) -> None:
        failures.append((event, receiver, error))

    # Act
    result = FanOut(record)(_SAVED, calls, _Saved())
    async_result = await AsyncFanOut(record)(_SAVED, _awaited(calls), _Saved())

    # Assert
    assert ran == ["a", "b", "c", "d"] * 2
    assert failures == [(_SAVED, b, late), (_SAVED, d, missing)] * 2
    assert result is None
    assert async_result is None


async def test_log_failures_logs_with_traceback(caplog: pytest.LogCaptureFixture) -> None:
    """
    By default, each failure should be logged at ERROR on stratae.messaging, with its traceback.

    Given: A call that raises
    When: FanOut and AsyncFanOut run it with their default on_failure
    Then: Each logs one ERROR record naming the receiver and the event, carrying the error
    """
    # Arrange
    error = RuntimeError("the audit store is down")

    def audit(_saved: _Saved) -> None:
        raise error

    # Act
    with caplog.at_level(logging.ERROR, logger="stratae.messaging"):
        FanOut()(_SAVED, {audit: audit}, _Saved())
        await AsyncFanOut()(_SAVED, {audit: _awaitable(audit)}, _Saved())

    # Assert
    assert FanOut().on_failure is log_failures
    assert AsyncFanOut().on_failure is log_failures
    assert len(caplog.records) == 2
    for record in caplog.records:
        assert record.name == "stratae.messaging"
        assert record.levelno == logging.ERROR
        assert record.getMessage() == f"{audit!r} failed handling 'saved'"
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

    def report(event: Named, receiver: Callable[..., object], error: Exception) -> None:
        raise broken

    down = RuntimeError("the audit store is down")

    def audit(_saved: _Saved) -> None:
        raise down

    # Act
    with caplog.at_level(logging.ERROR, logger="stratae.messaging"):
        FanOut(report)(_SAVED, {audit: audit}, _Saved())
        await AsyncFanOut(report)(_SAVED, {audit: _awaitable(audit)}, _Saved())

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
    When: Respond and AsyncRespond run it
    Then: Each returns 42
    """

    # Arrange
    def price(_price: _Price) -> int:
        return 42

    async def answer(_price: _Price) -> int:
        await asyncio.sleep(0)
        return 42

    # Act / Assert
    assert Respond()(_PRICE, {price: price}, _Price()) == 42
    assert await AsyncRespond()(_PRICE, {answer: answer}, _Price()) == 42


async def test_respond_gives_its_call_the_payload() -> None:
    """
    Both responds should give the one call the payload.

    Given: One call returning what it's given, sync and async
    When: Respond and AsyncRespond run it with one payload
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
    assert Respond()(_PRICE, {echo: echo}, asked) is asked
    assert await AsyncRespond()(_PRICE, {echo_async: echo_async}, asked) is asked


async def test_respond_refuses_none_and_several() -> None:
    """
    Both responds should refuse no calls and several calls before calling anything.

    Given: No calls, and two calls that record when they run
    When: Respond and AsyncRespond are given each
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
        Respond()(_PRICE, {}, _Price())
    with pytest.raises(NoResponderError, match=none):
        await AsyncRespond()(_PRICE, {}, _Price())
    with pytest.raises(MultipleRespondersError, match=several):
        Respond()(_PRICE, two, _Saved())
    with pytest.raises(MultipleRespondersError, match=several):
        await AsyncRespond()(_PRICE, async_two, _Saved())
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
    assert dispatcher_for(SYNC_DISPATCHERS, _SAVED, PubSub()) == AfterCommit(FanOut())
    assert dispatcher_for(SYNC_DISPATCHERS, _PRICE, Request(int)) == Respond()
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
    assert dict(SYNC_DISPATCHERS) == {PubSub: AfterCommit(FanOut()), Request: Respond()}
    assert dict(ASYNC_DISPATCHERS) == {
        PubSub: AsyncAfterCommit(AsyncFanOut()),
        Request: AsyncRespond(),
    }
    with pytest.raises(TypeError, match="does not support item assignment"):
        SYNC_DISPATCHERS[_LoudPubSub] = FanOut()  # pyright: ignore[reportIndexIssue]
    with pytest.raises(TypeError, match="does not support item assignment"):
        ASYNC_DISPATCHERS[_LoudPubSub] = AsyncFanOut()  # pyright: ignore[reportIndexIssue]


class _Failed(Exception):
    """Raised inside a transaction's block to end it in an error."""


def _dispatching(ran: list[tuple[object, ...]], /) -> Dispatcher:
    """Make a dispatcher that records what it's given and returns "dispatched"."""

    def dispatch[Payload](
        event: Named,
        calls: Mapping[Callable[[Payload], object], Callable[[Payload], Any]],
        payload: Payload,
        /,
    ) -> str:
        ran.append((event, calls, payload))
        return "dispatched"

    return dispatch


def _async_dispatching(ran: list[tuple[object, ...]], /) -> AsyncDispatcher:
    """Make an async dispatcher that records what it's given and returns "dispatched"."""

    async def dispatch[Payload](
        event: Named,
        calls: Mapping[Callable[[Payload], object], Callable[[Payload], Awaitable[Any]]],
        payload: Payload,
        /,
    ) -> str:
        await asyncio.sleep(0)
        ran.append((event, calls, payload))
        return "dispatched"

    return dispatch


def _hold_then_fail(dispatch: Dispatcher, /) -> None:
    """Dispatch inside a transaction, then raise."""
    with transaction():
        dispatch(_SAVED, {}, _Saved())
        raise _Failed


async def _async_hold_then_fail(dispatch: AsyncDispatcher, /) -> None:
    """Dispatch inside an async transaction, then raise."""
    async with async_transaction():
        await dispatch(_SAVED, {}, _Saved())
        raise _Failed


def test_after_commit_dispatches_now_with_no_transaction() -> None:
    """
    AfterCommit should dispatch now when no transaction is open.

    Given: A dispatcher wrapped with AfterCommit, and no transaction open
    When: It's called
    Then: It returns the wrapped dispatcher's result
    """
    # Arrange
    dispatch = AfterCommit(_dispatching([]))

    # Act / Assert
    assert dispatch(_SAVED, {}, _Saved()) == "dispatched"


async def test_async_after_commit_dispatches_now_with_no_transaction() -> None:
    """
    AsyncAfterCommit should dispatch now when no transaction is open.

    Given: An async dispatcher wrapped with AsyncAfterCommit, and no transaction open
    When: It's awaited
    Then: It returns the wrapped dispatcher's result
    """
    # Arrange
    dispatch = AsyncAfterCommit(_async_dispatching([]))

    # Act / Assert
    assert await dispatch(_SAVED, {}, _Saved()) == "dispatched"


def test_after_commit_runs_nothing_while_the_transaction_is_open() -> None:
    """
    AfterCommit should run nothing while the transaction is open.

    Given: A dispatcher wrapped with AfterCommit, and a transaction open
    When: It's called inside the block
    Then: The wrapped dispatcher hasn't run by the end of the block
    """
    # Arrange
    ran: list[tuple[object, ...]] = []
    dispatch = AfterCommit(_dispatching(ran))

    # Act
    with transaction():
        dispatch(_SAVED, {}, _Saved())
        inside = list(ran)

    # Assert
    assert inside == []


async def test_async_after_commit_runs_nothing_while_the_transaction_is_open() -> None:
    """
    AsyncAfterCommit should run nothing while the transaction is open.

    Given: An async dispatcher wrapped with AsyncAfterCommit, and an async transaction open
    When: It's awaited inside the block
    Then: The wrapped dispatcher hasn't run by the end of the block
    """
    # Arrange
    ran: list[tuple[object, ...]] = []
    dispatch = AsyncAfterCommit(_async_dispatching(ran))

    # Act
    async with async_transaction():
        await dispatch(_SAVED, {}, _Saved())
        inside = list(ran)

    # Assert
    assert inside == []


def test_after_commit_dispatches_when_the_transaction_commits() -> None:
    """
    AfterCommit should dispatch what the emit gave it once the transaction commits.

    Given: A dispatcher wrapped with AfterCommit, called inside a transaction
    When: The block ends without error
    Then: The wrapped dispatcher ran once, with the event, calls and payload it was given
    """
    # Arrange
    ran: list[tuple[object, ...]] = []
    dispatch = AfterCommit(_dispatching(ran))
    calls = _keyed(_recording([], "a"))
    saved = _Saved()

    # Act
    with transaction():
        dispatch(_SAVED, calls, saved)

    # Assert
    assert ran == [(_SAVED, calls, saved)]


async def test_async_after_commit_dispatches_when_the_transaction_commits() -> None:
    """
    AsyncAfterCommit should dispatch what the emit gave it once the transaction commits.

    Given: An async dispatcher wrapped with AsyncAfterCommit, awaited inside a transaction
    When: The block ends without error
    Then: The wrapped dispatcher ran once, with the event, calls and payload it was given
    """
    # Arrange
    ran: list[tuple[object, ...]] = []
    dispatch = AsyncAfterCommit(_async_dispatching(ran))
    calls = _awaited(_keyed(_recording([], "a")))
    saved = _Saved()

    # Act
    async with async_transaction():
        await dispatch(_SAVED, calls, saved)

    # Assert
    assert ran == [(_SAVED, calls, saved)]


def test_after_commit_dispatches_nothing_when_the_transaction_raises() -> None:
    """
    AfterCommit should dispatch nothing when the transaction raises.

    Given: A dispatcher wrapped with AfterCommit, called inside a transaction
    When: The block raises
    Then: The wrapped dispatcher never ran
    """
    # Arrange
    ran: list[tuple[object, ...]] = []

    # Act
    with pytest.raises(_Failed):
        _hold_then_fail(AfterCommit(_dispatching(ran)))

    # Assert
    assert ran == []


async def test_async_after_commit_dispatches_nothing_when_the_transaction_raises() -> None:
    """
    AsyncAfterCommit should dispatch nothing when the transaction raises.

    Given: An async dispatcher wrapped with AsyncAfterCommit, awaited inside a transaction
    When: The block raises
    Then: The wrapped dispatcher never ran
    """
    # Arrange
    ran: list[tuple[object, ...]] = []

    # Act
    with pytest.raises(_Failed):
        await _async_hold_then_fail(AsyncAfterCommit(_async_dispatching(ran)))

    # Assert
    assert ran == []


def test_after_commit_returns_none_when_it_holds() -> None:
    """
    AfterCommit should return None when it holds the dispatch.

    Given: A dispatcher wrapped with AfterCommit, and a transaction open
    When: It's called inside the block
    Then: It returns None
    """
    # Arrange
    dispatch = AfterCommit(_dispatching([]))

    # Act
    with transaction():
        returned = dispatch(_SAVED, {}, _Saved())

    # Assert
    assert returned is None


async def test_async_after_commit_returns_none_when_it_holds() -> None:
    """
    AsyncAfterCommit should return None when it holds the dispatch.

    Given: An async dispatcher wrapped with AsyncAfterCommit, and an async transaction open
    When: It's awaited inside the block
    Then: It returns None
    """
    # Arrange
    dispatch = AsyncAfterCommit(_async_dispatching([]))

    # Act
    async with async_transaction():
        returned = await dispatch(_SAVED, {}, _Saved())

    # Assert
    assert returned is None


async def test_after_commit_holds_in_an_async_transaction() -> None:
    """
    AfterCommit should hold in an async transaction, to run when it commits.

    Given: A dispatcher wrapped with AfterCommit, called inside an async transaction
    When: The block ends without error
    Then: The wrapped dispatcher ran once, after the block
    """
    # Arrange
    ran: list[tuple[object, ...]] = []
    dispatch = AfterCommit(_dispatching(ran))

    # Act
    async with async_transaction():
        dispatch(_SAVED, {}, _Saved())
        inside = len(ran)

    # Assert
    assert (inside, len(ran)) == (0, 1)


async def test_async_after_commit_refuses_a_sync_transaction() -> None:
    """
    AsyncAfterCommit should refuse a sync transaction, which can't await the dispatch.

    Given: An async dispatcher wrapped with AsyncAfterCommit, and a sync transaction open
    When: It's awaited inside the block
    Then: A TypeError says to open an async transaction
    """
    # Arrange
    dispatch = AsyncAfterCommit(_async_dispatching([]))
    refusal = (
        r"^the transaction is sync, so it can't await what's held in it; "
        r"open it with async_transaction\(\)$"
    )

    # Act / Assert
    with transaction(), pytest.raises(TypeError, match=refusal):
        await dispatch(_SAVED, {}, _Saved())
