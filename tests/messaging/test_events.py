"""
Unit tests for Events and AsyncEvents.

This test suite verifies the following behaviors:

- Handled functions are registered in order, listed in that order, and removed; removing a
  function that isn't registered does nothing.
- The same function handled twice for one event is refused by the registry, on Events and on
  AsyncEvents.
- An async def function is refused when it's handled.
- A registered receiver is given the payload when its event is emitted, on Events and
  AsyncEvents, sync or async; Events refuses an async one.
- An event of an empty payload type is named after it, and its functions are given the payload
  emitted.
- An emit gives its dispatcher the registered calls, keyed by receiver, as they're held, and
  the payload.
- Every pub/sub function runs; each error goes with its receiver where the pub/sub dispatcher
  sends it, never to the emitter, and emit returns None.
- A request returns its responder's reply, and a responder's error reaches the emitter.
- A pattern with no dispatcher is refused when it's handled, bound with emits, and emitted, on
  Events and on AsyncEvents.
- AsyncEvents awaits sync and async functions alike, one at a time in the order they were
  handled, and lists and removes them.
- On AsyncEvents, an async pub/sub function's error goes with its receiver where the pub/sub
  dispatcher sends it, and an async responder's reply is returned.
- By default, Events and AsyncEvents hold a pub/sub emit made in a transaction until it
  commits, and a request made in one answers now.
- A held emit runs the receivers registered when it was made.
"""

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import pytest

from stratae.messaging import (
    AsyncEvents,
    Events,
    PubSub,
    pubsub,
    request,
)
from stratae.messaging.dispatch import ASYNC_DISPATCHERS, SYNC_DISPATCHERS, AsyncFanOut, FanOut
from stratae.messaging.errors import DuplicateError
from stratae.messaging.event import Event, Named, Pattern
from stratae.messaging.transactions import async_transaction, transaction


class _OrderPlaced:
    """A payload."""


class _PlaceOrder:
    """A request's payload."""


class _Tick:
    """An empty payload."""


class _Lint:
    """Another empty payload."""


_PLACED = pubsub(_OrderPlaced)
_PLACE = request(_PlaceOrder, reply=int)
_TICK = pubsub(_Tick)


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

    def returned(self, result: int, /) -> None:
        pass


_KINDS = pytest.mark.parametrize("kind", [Events, AsyncEvents])


async def _emitted[Payload](
    events: Events | AsyncEvents, event: Event[Payload, Pattern[Any, Any]], payload: Payload, /
) -> object:
    """Emit the event, awaiting it on AsyncEvents."""
    if isinstance(events, AsyncEvents):
        return await events.emit(event, payload)
    return events.emit(event, payload)


def test_handle_list_remove() -> None:
    """
    Handled functions should be listed in order, and removed.

    Given: Three functions handled for one event
    When: The middle one is removed, then a function that was never registered
    Then: The list was in the order they were handled, and the rest keep theirs
    """
    # Arrange
    events = Events()

    def first(order: _OrderPlaced) -> None: ...
    def second(order: _OrderPlaced) -> None: ...
    def third(order: _OrderPlaced) -> None: ...
    def stranger(order: _OrderPlaced) -> None: ...

    for fn in (first, second, third):
        events.handle(_PLACED)(fn)
    listed = events.handlers(_PLACED)

    # Act
    events.remove(_PLACED, second)
    events.remove(_PLACED, stranger)

    # Assert
    assert listed == (first, second, third)
    assert events.handlers(_PLACED) == (first, third)


@_KINDS
def test_handling_twice_is_refused(kind: type[Events | AsyncEvents]) -> None:
    """
    The same function handled twice for one event should be refused.

    Given: A function handled for an event
    When: It's handled again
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
    An async def function should be refused when it's handled.

    Given: An async def responder
    When: It's handled
    Then: A TypeError says Events can't await it, and nothing is registered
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


def test_an_async_receiver_registered_on_events_is_refused() -> None:
    """
    An async receiver should be refused on Events when it's registered.

    Given: An async def receiver
    When: It's registered on Events
    Then: A TypeError says Events can't await it, and nothing is registered
    """
    # Arrange
    events = Events()

    async def record_later(order: _OrderPlaced, /) -> None:
        await asyncio.sleep(0)

    # Act
    with pytest.raises(TypeError) as caught:
        events.register(_PLACED, record_later)  # pyright: ignore[reportArgumentType]

    # Assert
    assert str(caught.value) == (
        f"Events runs functions synchronously and can't await {record_later!r}; use AsyncEvents"
    )
    assert events.handlers(_PLACED) == ()


async def test_registered_receivers_run_when_the_event_is_emitted() -> None:
    """
    A registered receiver should be given the payload when its event is emitted.

    Given: A sync receiver registered on Events and on AsyncEvents, and an async one registered
        on AsyncEvents
    When: The event is emitted on each
    Then: Each was given the order, and each is listed as registered
    """
    # Arrange
    received: list[_OrderPlaced] = []
    order = _OrderPlaced()
    events, async_events = Events(), AsyncEvents()

    async def record_later(order: _OrderPlaced, /) -> None:
        await asyncio.sleep(0)
        received.append(order)

    events.register(_PLACED, received.append)
    async_events.register(_PLACED, received.append)
    async_events.register(_PLACED, record_later)

    # Act
    events.emit(_PLACED, order)
    await async_events.emit(_PLACED, order)

    # Assert
    assert received == [order] * 3
    assert events.handlers(_PLACED) == (received.append,)
    assert async_events.handlers(_PLACED) == (received.append, record_later)


def test_an_empty_payload_is_an_event() -> None:
    """
    An event of an empty payload type should be named after it, and give its functions the payload.

    Given: A function handled for an event of the empty payload type _Tick
    When: A _Tick is emitted
    Then: The event is named "_Tick", and the function was given that _Tick
    """
    # Arrange
    events = Events()
    given: list[_Tick] = []
    tick = _Tick()

    @events.handle(_TICK)
    def ticked(payload: _Tick) -> None:
        given.append(payload)

    # Act
    events.emit(_TICK, tick)

    # Assert
    assert _TICK.name == "_Tick"
    assert given == [tick]


def test_an_emit_passes_the_registered_calls() -> None:
    """
    An emit should give its dispatcher the registered calls as they're held, and the payload.

    Given: Events whose pub/sub dispatcher records what it's given, and one function
    When: The event is emitted twice
    Then: Each time the dispatcher got the same map of the function, and that emit's
        payload
    """
    # Arrange
    given: list[tuple[Mapping[Callable[..., object], Callable[[Any], object]], object]] = []

    def record(
        event: Named,
        calls: Mapping[Callable[..., object], Callable[[Any], object]],
        payload: Any,
        /,
    ) -> None:
        given.append((calls, payload))

    events = Events(dispatchers={**SYNC_DISPATCHERS, PubSub: record})
    first, second = _OrderPlaced(), _OrderPlaced()

    @events.handle(_PLACED)
    def audit(placed: _OrderPlaced) -> None: ...

    # Act
    events.emit(_PLACED, first)
    events.emit(_PLACED, second)

    # Assert
    (calls, first_given), (again, second_given) = given
    assert calls is again
    assert dict(calls) == {audit: audit}
    assert (first_given, second_given) == (first, second)


def test_failures_go_where_the_pubsub_dispatcher_says() -> None:
    """
    Every pub/sub function should run, and each error go where the pub/sub dispatcher sends it.

    Given: Events whose pub/sub dispatcher is a FanOut that records, and two functions on an
        event, the first raising
    When: The event is emitted
    Then: Both ran with the payload, the FanOut's on_failure got the event, the function's
        function and the error, and emit returned None
    """
    # Arrange
    failures: list[tuple[Named, Callable[..., object], Exception]] = []

    def report(event: Named, receiver: Callable[..., object], error: Exception) -> None:
        failures.append((event, receiver, error))

    events = Events(dispatchers={**SYNC_DISPATCHERS, PubSub: FanOut(report)})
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


def test_request_returns_its_reply() -> None:
    """
    A request should return its responder's reply, and its error should reach the emitter.

    Given: A request with a responder, and one whose responder raises
    When: Each is emitted
    Then: The first returns the reply, and the second raises the responder's error
    """
    # Arrange
    events = Events()
    failing = request(_Lint, name="failing", reply=int)
    error = LookupError("no such order")

    @events.handle(_PLACE)
    def price(order: _PlaceOrder) -> int:
        return 42

    @events.handle(failing)
    def refuse(_lint: _Lint) -> int:
        raise error

    # Act
    reply = events.emit(_PLACE, _PlaceOrder())
    with pytest.raises(LookupError) as caught:
        events.emit(failing, _Lint())

    # Assert
    assert reply == 42
    assert caught.value is error


@_KINDS
async def test_pattern_with_no_dispatcher_is_refused(kind: type[Events | AsyncEvents]) -> None:
    """
    A pattern with no dispatcher should be refused when it's handled and when it's emitted.

    Given: An event of a pattern the default dispatchers don't hold
    When: It's handled, then emitted
    Then: Each raises a TypeError saying where a dispatcher goes
    """
    # Arrange
    events = kind()
    lint = Event("lint", _Lint, _Gather())
    refusal = r"^no dispatcher for '_Gather' events like 'lint'; give one in dispatchers=$"

    # Act / Assert
    with pytest.raises(TypeError, match=refusal):
        events.handle(lint)
    with pytest.raises(TypeError, match=refusal):
        await _emitted(events, lint, _Lint())


@_KINDS
def test_emits_refuses_a_pattern_with_no_dispatcher(kind: type[Events | AsyncEvents]) -> None:
    """
    A pattern with no dispatcher should be refused when emits is called for it.

    Given: An event of a pattern the default dispatchers don't hold
    When: emits is called for it
    Then: A TypeError says where a dispatcher goes
    """
    # Arrange
    events = kind()
    lint = Event("lint", _Lint, _Gather())

    # Act / Assert
    with pytest.raises(TypeError, match=r"^no dispatcher for '_Gather' events like 'lint'; "):
        events.emits(lint)


async def test_sync_and_async_functions_are_both_awaited() -> None:
    """
    AsyncEvents should await sync and async functions alike, one at a time in handled order.

    Given: A sync, an async and a sync function handled for one event
    When: The event is emitted
    Then: Each ran with the payload in the order handled, and each is listed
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


async def test_async_events_removes_what_was_registered() -> None:
    """
    AsyncEvents should remove a handled function.

    Given: A sync and an async function handled for an event of an empty payload
    When: Each one is removed, then one that was never registered
    Then: Nothing is listed, and emitting runs nothing
    """
    # Arrange
    events = AsyncEvents()
    ran: list[str] = []

    @events.handle(_TICK)
    def ticked(_tick: _Tick) -> None:
        ran.append("ticked")

    @events.handle(_TICK)
    async def counted(_tick: _Tick) -> None:
        await asyncio.sleep(0)
        ran.append("counted")

    def stranger(_tick: _Tick) -> None: ...

    # Act
    for fn in (ticked, counted, stranger):
        events.remove(_TICK, fn)
    await events.emit(_TICK, _Tick())

    # Assert
    assert events.handlers(_TICK) == ()
    assert ran == []


async def test_async_failures_go_where_the_pubsub_dispatcher_says() -> None:
    """
    On AsyncEvents, an async pub/sub function's error should go where the dispatcher sends it.

    Given: AsyncEvents whose pub/sub dispatcher is an AsyncFanOut that records, and two async
        functions on an event of an empty payload, the first raising
    When: The event is emitted
    Then: Both ran, the AsyncFanOut's on_failure got the event, the function and the
        error, and emit returned None
    """
    # Arrange
    failures: list[tuple[Named, Callable[..., object], Exception]] = []

    def report(event: Named, receiver: Callable[..., object], error: Exception) -> None:
        failures.append((event, receiver, error))

    events = AsyncEvents(dispatchers={**ASYNC_DISPATCHERS, PubSub: AsyncFanOut(report)})
    ran: list[str] = []
    error = RuntimeError("the audit store is down")

    @events.handle(_TICK)
    async def audit(_tick: _Tick) -> None:
        await asyncio.sleep(0)
        ran.append("audit")
        raise error

    @events.handle(_TICK)
    async def notify(_tick: _Tick) -> None:
        await asyncio.sleep(0)
        ran.append("notify")

    # Act
    result = await events.emit(_TICK, _Tick())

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


def test_events_holds_a_pubsub_emit_by_default() -> None:
    """
    Events should hold a pub/sub emit made in a transaction until it commits.

    Given: Events with its default dispatchers and a registered receiver
    When: An event is emitted inside a transaction
    Then: The receiver hadn't run by the end of the block, and ran once after it
    """
    # Arrange
    events = Events()
    received: list[_OrderPlaced] = []
    events.register(_PLACED, received.append)
    order = _OrderPlaced()

    # Act
    with transaction():
        events.emit(_PLACED, order)
        inside = list(received)

    # Assert
    assert (inside, received) == ([], [order])


async def test_async_events_holds_a_pubsub_emit_by_default() -> None:
    """
    AsyncEvents should hold a pub/sub emit made in a transaction until it commits.

    Given: AsyncEvents with its default dispatchers and a registered receiver
    When: An event is emitted inside an async transaction
    Then: The receiver hadn't run by the end of the block, and ran once after it
    """
    # Arrange
    events = AsyncEvents()
    received: list[_OrderPlaced] = []
    events.register(_PLACED, received.append)
    order = _OrderPlaced()

    # Act
    async with async_transaction():
        await events.emit(_PLACED, order)
        inside = list(received)

    # Assert
    assert (inside, received) == ([], [order])


def test_a_request_in_a_transaction_answers_now() -> None:
    """
    A request emitted in a transaction should answer now.

    Given: Events with a responder, and a transaction open
    When: The request is emitted inside the block
    Then: The reply comes back
    """
    # Arrange
    events = Events()

    @events.handle(_PLACE)
    def price(order: _PlaceOrder) -> int:
        return 42

    # Act
    with transaction():
        reply = events.emit(_PLACE, _PlaceOrder())

    # Assert
    assert reply == 42


async def test_an_async_request_in_a_transaction_answers_now() -> None:
    """
    On AsyncEvents, a request emitted in a transaction should answer now.

    Given: AsyncEvents with an async responder, and an async transaction open
    When: The request is emitted inside the block
    Then: The reply comes back
    """
    # Arrange
    events = AsyncEvents()

    @events.handle(_PLACE)
    async def price(order: _PlaceOrder) -> int:
        await asyncio.sleep(0)
        return 42

    # Act
    async with async_transaction():
        reply = await events.emit(_PLACE, _PlaceOrder())

    # Assert
    assert reply == 42


def test_a_held_emit_runs_the_receivers_registered_when_it_was_made() -> None:
    """
    A held emit should run the receivers registered when it was made, not ones added later.

    Given: Events with one receiver, an emit held in a transaction, then a second receiver
    When: The transaction commits
    Then: Only the first receiver ran
    """
    # Arrange
    events = Events()
    first: list[_OrderPlaced] = []
    later: list[_OrderPlaced] = []
    events.register(_PLACED, first.append)

    # Act
    with transaction():
        events.emit(_PLACED, _OrderPlaced())
        events.register(_PLACED, later.append)

    # Assert
    assert (len(first), later) == (1, [])
