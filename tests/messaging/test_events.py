"""
Unit tests for Events and AsyncEvents.

This test suite verifies the following behaviors:

- Functions attach in order, are listed in that order, and detach; detaching a function that
  isn't attached does nothing.
- The same function attached twice to one event is refused by the registry, on Events and on
  AsyncEvents.
- An async def function is refused when it's attached.
- A signal's functions are called with nothing, and an event's with its payload.
- Every pub/sub function runs; each error goes to on_failure, never to the emitter, and emit
  returns None.
- log_failures logs each failure at ERROR on stratae.messaging, with its traceback.
- An on_failure that raises is logged, and never reaches the emitter.
- A request returns its responder's reply, and a responder's error reaches the emitter.
- An event that isn't immediate is refused when it's handled and when it's emitted, on Events
  and on AsyncEvents.
- A pattern with no dispatcher is refused when it's handled and when it's emitted, on Events
  and on AsyncEvents.
- AsyncEvents awaits sync and async functions alike, one at a time in attach order, and lists
  and removes the functions as they were attached.
- On AsyncEvents, an async pub/sub function's error goes to on_failure, and an async responder's
  reply is returned.
"""

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import pytest

from stratae.messaging import AsyncEvents, Events, Immediate, Transactional, pubsub, request
from stratae.messaging.errors import DuplicateError
from stratae.messaging.event import Named, Pattern, Signal


class _OrderPlaced:
    """A payload."""


class _PlaceOrder:
    """A request's payload."""


_PLACED = pubsub(_OrderPlaced)
_PLACE = request(_PlaceOrder, reply=int)
_TICK = pubsub(name="tick")


@dataclass(frozen=True, slots=True)
class _Gather:
    """A pattern of the test's own, with no dispatcher."""

    @property
    def emits(self) -> type[list[int]]:
        return list

    @property
    def answers(self) -> bool:
        return False

    @property
    def local_only(self) -> bool:
        return True

    @property
    def mode(self) -> Immediate:
        return Immediate()

    def returned(self, result: int, /) -> None:
        pass


_KINDS = pytest.mark.parametrize("kind", [Events, AsyncEvents])


async def _emitted(events: Events | AsyncEvents, signal: Signal[Pattern[Any, Any]], /) -> object:
    """Emit the signal, awaiting it on AsyncEvents."""
    if isinstance(events, AsyncEvents):
        return await events.emit(signal)
    return events.emit(signal)


def test_attach_list_remove() -> None:
    """
    Functions should attach in order, list in that order, and detach.

    Given: Three functions attached to one event
    When: The middle one is removed, then a function that was never attached
    Then: The list was in attach order, and the rest keep theirs
    """
    # Arrange
    events = Events()

    def first(order: _OrderPlaced) -> None: ...
    def second(order: _OrderPlaced) -> None: ...
    def third(order: _OrderPlaced) -> None: ...
    def stranger(order: _OrderPlaced) -> None: ...

    for fn in (first, second, third):
        events.handle(_PLACED)(fn)
    before = events.handlers(_PLACED)

    # Act
    events.remove(_PLACED, second)
    events.remove(_PLACED, stranger)

    # Assert
    assert before == (first, second, third)
    assert events.handlers(_PLACED) == (first, third)


@_KINDS
def test_attaching_twice_is_refused(kind: type[Events | AsyncEvents]) -> None:
    """
    The same function attached twice to one event should be refused.

    Given: A function attached to an event
    When: It's attached again
    Then: The registry's DuplicateError names the function and the event
    """
    # Arrange
    events = kind()

    def notify(order: _OrderPlaced) -> None: ...

    events.handle(_PLACED)(notify)

    # Act
    with pytest.raises(DuplicateError) as caught:
        events.handle(_PLACED)(notify)

    # Assert
    assert str(caught.value) == f"{notify!r} is already registered for '_OrderPlaced'"
    assert events.handlers(_PLACED) == (notify,)


def test_async_function_is_refused() -> None:
    """
    An async def function should be refused when it's attached.

    Given: An async def responder
    When: It's attached
    Then: A TypeError says Events can't await it, and nothing is attached
    """
    # Arrange
    events = Events()

    async def priced_later(order: _PlaceOrder) -> int:
        await asyncio.sleep(0)
        return 1

    # Act
    with pytest.raises(TypeError) as caught:
        events.handle(_PLACE)(priced_later)  # pyright: ignore[reportArgumentType]

    # Assert
    assert str(caught.value) == (
        f"Events runs functions synchronously and can't await {priced_later!r}; use AsyncEvents"
    )
    assert events.handlers(_PLACE) == ()


def test_signal_functions_take_nothing() -> None:
    """
    A signal's functions should be called with nothing.

    Given: A function attached to a signal
    When: The signal is emitted
    Then: The function ran
    """
    # Arrange
    events = Events()
    ran: list[str] = []

    @events.handle(_TICK)
    def ticked() -> None:
        ran.append("ticked")

    # Act
    events.emit(_TICK)

    # Assert
    assert ran == ["ticked"]


def test_pubsub_failures_reach_on_failure_not_the_emitter() -> None:
    """
    Every pub/sub function should run, and each error go to on_failure.

    Given: Two functions on an event, the first raising
    When: The event is emitted
    Then: Both ran with the payload, on_failure got the event, function and error, and emit
        returned None
    """
    # Arrange
    failures: list[tuple[Named, Callable[..., object], Exception]] = []
    events = Events(on_failure=lambda event, fn, error: failures.append((event, fn, error)))
    seen: list[_OrderPlaced] = []
    error = RuntimeError("the audit store is down")
    order = _OrderPlaced()

    @events.handle(_PLACED)
    def audit(placed: _OrderPlaced) -> None:
        seen.append(placed)
        raise error

    @events.handle(_PLACED)
    def notify(placed: _OrderPlaced) -> None:
        seen.append(placed)

    # Act
    result = events.emit(_PLACED, order)

    # Assert
    assert seen == [order, order]
    assert failures == [(_PLACED, audit, error)]
    assert result is None


def test_log_failures_logs_with_traceback(caplog: pytest.LogCaptureFixture) -> None:
    """
    log_failures should log each failure at ERROR on stratae.messaging, with its traceback.

    Given: Events with the default on_failure, and a function that raises
    When: Its event is emitted
    Then: One ERROR record names the function and the event, and carries the error
    """
    # Arrange
    events = Events()
    error = RuntimeError("the audit store is down")

    @events.handle(_TICK)
    def audit() -> None:
        raise error

    # Act
    with caplog.at_level(logging.ERROR, logger="stratae.messaging"):
        events.emit(_TICK)

    # Assert
    [record] = caplog.records
    assert record.name == "stratae.messaging"
    assert record.levelno == logging.ERROR
    assert record.getMessage() == f"{audit!r} failed handling 'tick'"
    assert record.exc_info is not None
    assert record.exc_info[1] is error


def test_failing_on_failure_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    """
    An on_failure that raises should be logged, and never reach the emitter.

    Given: Events whose on_failure raises, and a function that raises
    When: Its event is emitted
    Then: emit returns, and the on_failure's own error is logged against it
    """
    # Arrange
    broken = RuntimeError("the report channel is down")

    def report(event: Named, fn: Callable[..., object], error: Exception) -> None:
        raise broken

    events = Events(on_failure=report)
    error = RuntimeError("the audit store is down")

    @events.handle(_TICK)
    def audit() -> None:
        raise error

    # Act
    with caplog.at_level(logging.ERROR, logger="stratae.messaging"):
        events.emit(_TICK)

    # Assert
    [record] = caplog.records
    assert record.getMessage() == f"{report!r} failed handling 'tick'"
    assert record.exc_info is not None
    assert record.exc_info[1] is broken


def test_request_returns_its_reply() -> None:
    """
    A request should return its responder's reply, and its error should reach the emitter.

    Given: A request with a responder, and one whose responder raises
    When: Each is emitted
    Then: The first returns the reply, and the second raises the responder's error
    """
    # Arrange
    events = Events()
    failing = request(name="failing", reply=int)
    error = LookupError("no such order")

    @events.handle(_PLACE)
    def price(order: _PlaceOrder) -> int:
        return 42

    @events.handle(failing)
    def refuse() -> int:
        raise error

    # Act
    reply = events.emit(_PLACE, _PlaceOrder())
    with pytest.raises(LookupError) as caught:
        events.emit(failing)

    # Assert
    assert reply == 42
    assert caught.value is error


@_KINDS
async def test_transactional_event_is_refused(kind: type[Events | AsyncEvents]) -> None:
    """
    An event that isn't immediate should be refused when it's handled and when it's emitted.

    Given: A transactional event
    When: It's handled, then emitted
    Then: Each raises a TypeError saying only immediate events are delivered
    """
    # Arrange
    events = kind()
    stored = pubsub(name="orders.placed", mode=Transactional())
    refusal = (
        r"^Events and AsyncEvents deliver immediate events only, "
        r"and 'orders\.placed' is transactional$"
    )

    # Act / Assert
    with pytest.raises(TypeError, match=refusal):
        events.handle(stored)
    with pytest.raises(TypeError, match=refusal):
        await _emitted(events, stored)


@_KINDS
async def test_pattern_with_no_dispatcher_is_refused(kind: type[Events | AsyncEvents]) -> None:
    """
    A pattern with no dispatcher should be refused when it's handled and when it's emitted.

    Given: A signal of a pattern the default dispatchers don't hold
    When: It's handled, then emitted
    Then: Each raises a TypeError saying where a dispatcher goes
    """
    # Arrange
    events = kind()
    lint = Signal("lint", _Gather())
    refusal = r"^no dispatcher for '_Gather' events like 'lint'; give one in dispatchers=$"

    # Act / Assert
    with pytest.raises(TypeError, match=refusal):
        events.handle(lint)
    with pytest.raises(TypeError, match=refusal):
        await _emitted(events, lint)


async def test_sync_and_async_functions_are_both_awaited() -> None:
    """
    AsyncEvents should await sync and async functions alike, one at a time in attach order.

    Given: A sync, an async and a sync function attached to one event
    When: The event is emitted
    Then: Each ran with the payload in attach order, and each is listed as it was attached
    """
    # Arrange
    events = AsyncEvents()
    ran: list[tuple[str, _OrderPlaced]] = []
    order = _OrderPlaced()

    @events.handle(_PLACED)
    def first(placed: _OrderPlaced) -> None:
        ran.append(("first", placed))

    @events.handle(_PLACED)
    async def second(placed: _OrderPlaced) -> None:
        await asyncio.sleep(0)
        ran.append(("second", placed))

    @events.handle(_PLACED)
    def third(placed: _OrderPlaced) -> None:
        ran.append(("third", placed))

    # Act
    result = await events.emit(_PLACED, order)

    # Assert
    assert ran == [("first", order), ("second", order), ("third", order)]
    assert events.handlers(_PLACED) == (first, second, third)
    assert result is None


async def test_async_events_removes_what_was_attached() -> None:
    """
    AsyncEvents should detach a function by the function that was attached.

    Given: A sync and an async function attached to a signal
    When: Each is removed, then one that was never attached
    Then: Nothing is listed, and emitting runs nothing
    """
    # Arrange
    events = AsyncEvents()
    ran: list[str] = []

    @events.handle(_TICK)
    def ticked() -> None:
        ran.append("ticked")

    @events.handle(_TICK)
    async def counted() -> None:
        await asyncio.sleep(0)
        ran.append("counted")

    def stranger() -> None: ...

    # Act
    for fn in (ticked, counted, stranger):
        events.remove(_TICK, fn)
    await events.emit(_TICK)

    # Assert
    assert events.handlers(_TICK) == ()
    assert ran == []


async def test_async_pubsub_failures_reach_on_failure_not_the_emitter() -> None:
    """
    On AsyncEvents, an async pub/sub function's error should go to on_failure.

    Given: Two async functions on a signal, the first raising
    When: The signal is emitted
    Then: Both ran, on_failure got the event, function and error, and emit returned None
    """
    # Arrange
    failures: list[tuple[Named, Callable[..., object], Exception]] = []
    events = AsyncEvents(on_failure=lambda event, fn, error: failures.append((event, fn, error)))
    ran: list[str] = []
    error = RuntimeError("the audit store is down")

    @events.handle(_TICK)
    async def audit() -> None:
        await asyncio.sleep(0)
        ran.append("audit")
        raise error

    @events.handle(_TICK)
    async def notify() -> None:
        await asyncio.sleep(0)
        ran.append("notify")

    # Act
    result = await events.emit(_TICK)

    # Assert
    assert ran == ["audit", "notify"]
    assert failures == [(_TICK, audit, error)]
    assert result is None


async def test_async_request_returns_its_reply() -> None:
    """
    On AsyncEvents, a request should return its async responder's reply.

    Given: A request with an async responder
    When: It's emitted
    Then: The reply comes back
    """
    # Arrange
    events = AsyncEvents()

    @events.handle(_PLACE)
    async def price(order: _PlaceOrder) -> int:
        await asyncio.sleep(0)
        return 42

    # Act
    reply = await events.emit(_PLACE, _PlaceOrder())

    # Assert
    assert reply == 42
