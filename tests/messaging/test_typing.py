"""
Typing tests for stratae.messaging, checked by pyright and run by pytest.

Each `assert_type` checks an exact type. Each `# pyright: ignore[rule]` marks an expected type
error. Pyright runs over this file in strict mode with `reportUnnecessaryTypeIgnoreComment`, so
a marked line that stops being an error fails the check. Every line also runs under pytest.

Overloads: `bind` has 3. `AsyncHandles` and `AsyncEvents.register` have 2. `pubsub`, `request`,
`Handles`, `Events.register`, `Events.emit`, `AsyncEvents.emit` and both `emits` have none.

This test suite verifies the following behaviors:

- pubsub and request give an Event typed by its payload and pattern, and a request's pattern is
  typed by its reply.
- pubsub and request need a payload.
- Each pattern meets Pattern of what it emits and takes, and no other.
- An event is made only with a pattern.
- A request isn't taken where pub/sub is, nor a request of another reply, even a subtype of
  it: a request is invariant in its reply.
- An event is invariant in its payload: it can't be widened, or given another payload.
- pubsub's events are typed by their delivery mode, a user's own included, and a value that
  isn't a mode is refused, as is a mode on a request.
- A parameter taking any delivery mode takes each, and one taking Transactional refuses
  Immediate.
- Events are Named, so a registry holds every kind, and a registry gives a read-only map
  typed by its key and call, and lists its events as Named.
- Each built-in dispatcher meets its protocol, a fan-out returns None, and a respond returns
  its call's reply.
- Handles and AsyncHandles take a handler of the event's payload returning what its pattern
  takes, and return it typed by the event. Handles refuses an async function, and AsyncHandles
  keeps one a coroutine function.
- handlers lists receivers of the event's payload, and remove refuses a receiver of another.
- register takes a receiver of the event's payload returning what its pattern takes, on Events
  and AsyncEvents; another payload, another reply, or a value from a pub/sub receiver is refused,
  and Events refuses an async receiver.
- Events.emit returns what the event's pattern emits: None for pub/sub, the reply for a
  request, and takes only the event's payload.
- bind gives a function typed by the event and factory: it takes the payload or the factory's
  parameters, returns the event's reply, or a coroutine of it with an async emit; an async factory
  needs an async emit, and a wrong argument is refused.
- Events.emits types the decorated function by the factory's parameters and the event's reply,
  and refuses a factory of another payload, and an async factory.
- AsyncEvents.emits types a decorated sync or async factory as returning a coroutine of the
  event's reply.
- AsyncEvents.emit awaits to what the event's pattern emits, whether its functions are sync or
  async, and takes only the event's payload.
"""

import asyncio
from collections.abc import Callable, Coroutine, Mapping
from dataclasses import dataclass
from types import CoroutineType, NoneType
from typing import Any, assert_type

import pytest

from stratae.depends import inject
from stratae.messaging.binding import bind
from stratae.messaging.dispatch import (
    ASYNC_DISPATCHERS,
    SYNC_DISPATCHERS,
    AsyncDispatcher,
    AsyncFanOut,
    Dispatcher,
    FanOut,
    respond,
    respond_async,
)
from stratae.messaging.event import (
    DeliveryMode,
    Event,
    Immediate,
    Named,
    Pattern,
    PubSub,
    Request,
    Transactional,
    pubsub,
    request,
)
from stratae.messaging.handling import AsyncHandles, Handles
from stratae.messaging.observer import AsyncEvents, Events
from stratae.messaging.registry import Registry


class _Order:
    """A payload and a reply."""


class _SpecialOrder(_Order):
    """A subtype of the reply."""


class _Invoice:
    """Another reply."""


class _PlaceOrder:
    """A request's payload."""


class _Tick:
    """An empty payload."""


@dataclass(frozen=True, slots=True)
class _Scheduled:
    """A user's own delivery mode."""

    @property
    def label(self) -> str:
        """How the mode reads."""
        return "scheduled"


def _log(order: _Order, /) -> None:
    """Log an order."""


def _quote(order: _PlaceOrder, /) -> _SpecialOrder:
    """Quote an order."""
    return _SpecialOrder()


async def _quote_later(order: _PlaceOrder, /) -> _SpecialOrder:
    """Quote an order, after yielding to the loop."""
    await asyncio.sleep(0)
    return _SpecialOrder()


def _invoice(order: _PlaceOrder, /) -> _Invoice:
    """Invoice an order: the wrong reply for a request of an order."""
    return _Invoice()


def _count(order: _Order, /) -> int:
    """Count an order: a value pub/sub doesn't take."""
    return 1


def _takes_any_mode[Payload](
    event: Event[Payload, PubSub[DeliveryMode]], /
) -> Event[Payload, PubSub[DeliveryMode]]:
    """Take a pub/sub event of any delivery mode."""
    return event


def _takes_transactional[Payload](
    event: Event[Payload, PubSub[Transactional]], /
) -> Event[Payload, PubSub[Transactional]]:
    """Take a transactional pub/sub event, as a due time would."""
    return event


def _takes_pubsub[Payload](event: Event[Payload, PubSub], /) -> Event[Payload, PubSub]:
    """Take a pub/sub event, as code carrying pub/sub only would."""
    return event


def _takes_order_request[Payload](
    event: Event[Payload, Request[_Order]], /
) -> Event[Payload, Request[_Order]]:
    """Take a request replying an _Order."""
    return event


def _emit[Payload](event: Event[Payload, PubSub], payload: Payload, /) -> Payload:
    """Take an event and a payload of it, as an emit would."""
    return payload


def test_factories_are_typed() -> None:
    """
    Pubsub and request should give an event typed by its payload and pattern.

    Given: Each form of pubsub and request
    When: Each is called
    Then: Its type is exact
    """
    # Act / Assert
    assert_type(pubsub(_Order), Event[_Order, PubSub])
    assert_type(request(_PlaceOrder, reply=_Order), Event[_PlaceOrder, Request[_Order]])
    assert_type(request(_PlaceOrder), Event[_PlaceOrder, Request[None]])
    assert_type(Request(), Request[None])
    assert_type(Request(None), Request[None])
    assert_type(Request(_Order), Request[_Order])


def test_a_payload_is_required() -> None:
    """
    Pubsub and request should refuse to make an event without a payload type.

    Given: pubsub and request
    When: Each is called with only a name
    Then: Pyright refuses each, and Python raises TypeError
    """
    # Act / Assert
    with pytest.raises(TypeError):
        pubsub(name="tick")  # pyright: ignore[reportCallIssue]
    with pytest.raises(TypeError):
        request(name="ping")  # pyright: ignore[reportCallIssue]


def test_patterns_meet_only_their_protocol() -> None:
    """
    Each pattern should meet Pattern of what it emits and takes, and no other.

    Given: A PubSub, a request replying _Order, and a request without a reply
    When: Each is assigned to a Pattern of its emits and result, and PubSub to another
    Then: Pyright accepts its own, refuses the other, and each emits what it says
    """
    # Arrange
    pubsub_pattern: Pattern[None, None] = PubSub()
    order_pattern: Pattern[_Order, _Order] = Request(reply=_Order)
    no_reply: Pattern[None, None] = Request()
    wrong: Pattern[_Order, _Order] = PubSub()  # pyright: ignore[reportAssignmentType]

    # Act / Assert
    assert (pubsub_pattern.emits, order_pattern.emits, no_reply.emits) == (
        NoneType,
        _Order,
        NoneType,
    )
    assert wrong.emits is NoneType


def test_an_event_needs_a_pattern() -> None:
    """
    An event made with a value that isn't a pattern should be a type error.

    Given: A string where a pattern goes
    When: An Event is made with it
    Then: Pyright refuses it, and one made with a pattern is taken
    """
    # Act / Assert
    assert Event("placed", _Order, PubSub()).pattern == PubSub()
    assert isinstance(Event("placed", _Order, "pubsub"), Event)  # pyright: ignore[reportArgumentType]


def test_request_where_pubsub_is_taken_is_refused() -> None:
    """
    A request should be refused where pub/sub is taken.

    Given: A function taking a pub/sub event
    When: A pub/sub event and a request are passed to it
    Then: The pub/sub event is taken, and the request refused
    """
    # Arrange
    placed = pubsub(_Order)
    priced = request(_PlaceOrder, reply=_Order)

    # Act / Assert
    assert _takes_pubsub(placed) is placed
    assert _takes_pubsub(priced) is priced  # pyright: ignore[reportArgumentType]


def test_request_of_another_reply_is_refused() -> None:
    """
    A request should be refused where a request of another reply is taken.

    Given: A function taking a request replying _Order
    When: Requests replying _Order, _Invoice and _SpecialOrder are passed to it
    Then: Only _Order is taken, even a subtype of it is refused
    """
    # Arrange
    priced = request(_PlaceOrder, reply=_Order)
    invoiced = request(_PlaceOrder, reply=_Invoice)
    special = request(_PlaceOrder, reply=_SpecialOrder)

    # Act / Assert
    assert _takes_order_request(priced) is priced
    assert _takes_order_request(invoiced) is invoiced  # pyright: ignore[reportArgumentType]
    assert _takes_order_request(special) is special  # pyright: ignore[reportArgumentType]


def test_an_event_is_invariant_in_its_payload() -> None:
    """
    An event should not be widened, nor given a payload of another type.

    Given: A pub/sub event of _Order
    When: It's assigned to an event of object, and emitted with a string
    Then: Both are refused, and an _Order is taken
    """
    # Arrange
    placed = pubsub(_Order)
    order = _Order()

    # Act / Assert
    wider: Event[object, PubSub] = placed  # pyright: ignore[reportAssignmentType]
    assert wider is placed
    assert _emit(placed, order) is order
    assert _emit(placed, "not an order") == "not an order"  # pyright: ignore[reportArgumentType]


def test_transactional_pubsub_types_its_event() -> None:
    """
    Pubsub should type its event by the delivery mode it's given.

    Given: pubsub with no mode, and with Transactional
    When: Each is called
    Then: Each event is typed by its mode
    """
    # Act / Assert
    assert_type(pubsub(_Order), Event[_Order, PubSub[Immediate]])
    assert_type(pubsub(_Order, mode=Transactional()), Event[_Order, PubSub[Transactional]])
    assert_type(PubSub(), PubSub[Immediate])
    assert_type(Request().mode, Immediate)


def test_a_users_own_mode_is_a_mode() -> None:
    """
    A user's own delivery mode should type its event as the built-in modes do.

    Given: A user's own mode
    When: pubsub is called with it
    Then: The event is typed by it, and a parameter taking any mode takes it
    """
    # Arrange
    scheduled = pubsub(_Order, mode=_Scheduled())

    # Act / Assert
    assert_type(scheduled, Event[_Order, PubSub[_Scheduled]])
    assert _takes_any_mode(scheduled) is scheduled


def test_taking_transactional_refuses_immediate() -> None:
    """
    A parameter should take the modes it names, and refuse the rest.

    Given: A parameter taking any mode, and one taking Transactional only
    When: Each is given an immediate and a transactional event
    Then: The first takes both, and the second refuses the immediate one
    """
    # Arrange
    placed = pubsub(_Order)
    stored = pubsub(_Order, mode=Transactional())

    # Act / Assert
    assert _takes_any_mode(placed) is placed
    assert _takes_any_mode(stored) is stored
    assert _takes_transactional(stored) is stored
    assert _takes_transactional(placed) is placed  # pyright: ignore[reportArgumentType]


def test_only_modes_are_modes() -> None:
    """
    A value that isn't a delivery mode should be refused, and so should a mode on a request.

    Given: pubsub and request
    When: pubsub is given a string as its mode, and request is given a mode
    Then: Both are type errors, and request also refuses the mode when called
    """
    # Act / Assert
    assert pubsub(_Order, mode="later").pattern.mode == "later"  # pyright: ignore[reportArgumentType]
    with pytest.raises(TypeError, match="mode"):
        request(_PlaceOrder, mode=Transactional())  # pyright: ignore[reportCallIssue]


def test_events_are_named() -> None:
    """
    Events should meet Named, and a registry should be typed by its key and call.

    Given: A pub/sub event, a request event, and a registry of str keys and int calls
    When: Each is assigned to Named, and the registry is given each kind and read
    Then: Both are taken, its calls are a typed read-only map, its events are Named, and a
        wrong key or call is refused
    """
    # Arrange
    placed: Named = pubsub(_Order)
    ping: Named = request(_Tick, name="ping", reply=_Order)
    registry = Registry[str, int]()

    # Act
    registry.register(placed, "count", 1)
    registry.register(ping, "count", 2)
    registry.register(placed, 3, 3)  # pyright: ignore[reportArgumentType]
    registry.register(placed, "total", "four")  # pyright: ignore[reportArgumentType]

    # Assert
    assert_type(registry.calls(placed), Mapping[str, int])
    assert_type(registry.events(), tuple[Named, ...])
    assert registry.calls(placed) == {"count": 1, 3: 3, "total": "four"}
    assert registry.calls(ping) == {"count": 2}
    unregistered = registry.calls(pubsub(_Tick, name="other"))
    with pytest.raises(TypeError):
        unregistered["count"] = 5  # pyright: ignore[reportIndexIssue]


async def test_dispatchers_are_typed() -> None:
    """
    Each built-in dispatcher should meet its protocol and keep its keys and reply types.

    Given: The built-in dispatchers and the default mappings
    When: Each is assigned to its protocol, and each is called
    Then: Pyright accepts each, a fan-out gives None, a respond its reply for a payload of its
        call's type, and another payload or a receiver of another payload is a type error
    """
    # Arrange
    placed = pubsub(_Order)
    priced = request(_PlaceOrder, reply=_Order)
    order = _Order()

    async def answer(asked: _PlaceOrder) -> _Order:
        await asyncio.sleep(0)
        return order

    async def nothing(placed: _Order) -> None:
        await asyncio.sleep(0)

    def log(placed: _Order) -> None: ...

    def price(asked: _PlaceOrder) -> _Order:
        return order

    sync: tuple[Dispatcher, ...] = (FanOut(), respond)
    awaited: tuple[AsyncDispatcher, ...] = (AsyncFanOut(), respond_async)

    # Act / Assert
    assert_type(SYNC_DISPATCHERS, Mapping[type, Dispatcher])
    assert_type(ASYNC_DISPATCHERS, Mapping[type, AsyncDispatcher])
    assert_type(FanOut()(placed, {log: log}, order), None)
    assert_type(await AsyncFanOut()(placed, {nothing: nothing}, order), None)
    assert_type(respond(priced, {price: price}, _PlaceOrder()), _Order)
    assert_type(await respond_async(priced, {answer: answer}, _PlaceOrder()), _Order)
    respond(priced, {price: price}, _Invoice())  # pyright: ignore[reportArgumentType]
    FanOut()(placed, {price: log}, order)  # pyright: ignore[reportArgumentType]
    assert (len(sync), len(awaited)) == (2, 2)


def test_wrong_payload_or_result_is_a_type_error() -> None:
    """
    A handler of another payload, or a responder of another reply, should be a type error.

    Given: A pub/sub event of _Order and a request replying _Order
    When: Each decorator is given a handler of _Invoice, and a responder giving _Invoice
    Then: Pyright refuses each, and each is still registered at runtime
    """
    # Arrange
    placed = pubsub(_Order)
    priced = request(_PlaceOrder, reply=_Order)
    registered: list[Callable[..., object]] = []

    def invoiced(invoice: _Invoice, /) -> None:
        return None

    def wrong_reply(order: _PlaceOrder, /) -> _Invoice:
        return _Invoice()

    # Act
    Handles(placed, registered.append)(invoiced)  # pyright: ignore[reportArgumentType]
    Handles(priced, registered.append)(wrong_reply)  # pyright: ignore[reportArgumentType]
    AsyncHandles(placed, registered.append)(invoiced)  # pyright: ignore[reportCallIssue, reportArgumentType]
    AsyncHandles(priced, registered.append)(wrong_reply)  # pyright: ignore[reportCallIssue, reportArgumentType]

    # Assert
    assert registered == [invoiced, wrong_reply, invoiced, wrong_reply]


def test_pubsub_handler_returning_a_value_is_a_type_error() -> None:
    """
    A pub/sub handler should return nothing.

    Given: A pub/sub event
    When: Each decorator is given a handler returning an int
    Then: Pyright refuses each
    """
    # Arrange
    placed = pubsub(_Order)
    registered: list[Callable[..., object]] = []

    def counted(order: _Order, /) -> int:
        return 1

    # Act
    Handles(placed, registered.append)(counted)  # pyright: ignore[reportArgumentType]
    AsyncHandles(placed, registered.append)(counted)  # pyright: ignore[reportCallIssue, reportArgumentType]

    # Assert
    assert len(registered) == 2


def test_async_function_on_handling_is_a_type_error() -> None:
    """
    Handles should refuse an async function, which a sync caller can't await.

    Given: A pub/sub event and a request
    When: Handles is given an async function for each
    Then: Pyright refuses each
    """
    # Arrange
    placed = pubsub(_Order)
    priced = request(_PlaceOrder, reply=_Order)
    registered: list[Callable[..., object]] = []

    async def notified(order: _Order, /) -> None:
        await asyncio.sleep(0)

    async def answered(order: _PlaceOrder, /) -> _Order:
        await asyncio.sleep(0)
        return _Order()

    # Act
    Handles(placed, registered.append)(notified)  # pyright: ignore[reportArgumentType]
    Handles(priced, registered.append)(answered)  # pyright: ignore[reportArgumentType]

    # Assert
    assert len(registered) == 2


async def test_decorated_function_keeps_its_type() -> None:
    """
    A handler should come back typed by its event, and stay a coroutine function if async.

    Given: Sync, async and injected async handlers of a request
    When: Each is given to its decorator
    Then: Each is the same object, typed by the event's payload and reply
    """
    # Arrange
    priced = request(_PlaceOrder, reply=_Order)
    registered: list[Callable[..., object]] = []

    def answered(order: _PlaceOrder, /) -> _SpecialOrder:
        return _SpecialOrder()

    async def awaited(order: _PlaceOrder, /) -> _SpecialOrder:
        await asyncio.sleep(0)
        return _SpecialOrder()

    @inject
    async def injected(order: _PlaceOrder, /) -> _SpecialOrder:
        await asyncio.sleep(0)
        return _SpecialOrder()

    # Act
    sync = Handles(priced, registered.append)(answered)
    async_ = AsyncHandles(priced, registered.append)(awaited)
    plain = AsyncHandles(priced, registered.append)(answered)
    through_inject = AsyncHandles(priced, registered.append)(injected)

    # Assert
    assert_type(sync, Callable[[_PlaceOrder], _Order])
    assert_type(async_, Callable[[_PlaceOrder], Coroutine[Any, Any, _Order]])
    assert_type(plain, Callable[[_PlaceOrder], _Order])
    assert_type(through_inject, Callable[[_PlaceOrder], Coroutine[Any, Any, _Order]])
    assert registered == [answered, awaited, answered, injected]
    assert (sync, async_, plain, through_inject) == (answered, awaited, answered, injected)
    assert isinstance(await through_inject(_PlaceOrder()), _SpecialOrder)


def test_register_is_typed_against_the_event() -> None:
    """
    Registering should take a receiver of the event's payload returning what its pattern takes.

    Given: A pub/sub event of _Order and a request of _PlaceOrder replying _Order
    When: Receivers are registered on Events and AsyncEvents
    Then: Pyright takes a receiver of the payload and a sync or async quote, and refuses another
        payload, another reply, a count from a pub/sub receiver, and an async receiver on Events
    """
    # Arrange
    placed = pubsub(_Order)
    invoiced = pubsub(_Invoice)
    priced = request(_PlaceOrder, reply=_Order)
    events, async_events = Events(), AsyncEvents()

    # Act / Assert
    events.register(placed, _log)
    events.register(priced, _quote)
    async_events.register(placed, _log)
    async_events.register(priced, _quote_later)
    events.register(invoiced, _log)  # pyright: ignore[reportArgumentType]
    events.register(placed, _count)  # pyright: ignore[reportArgumentType]
    async_events.register(priced, _invoice)  # pyright: ignore[reportCallIssue, reportArgumentType]
    with pytest.raises(TypeError, match="can't await"):
        events.register(priced, _quote_later)  # pyright: ignore[reportArgumentType]
    assert len(events.handlers(placed)) == 2


def test_handlers_and_remove_are_typed_by_the_payload() -> None:
    """
    Listing and removing should be typed by the event's payload.

    Given: A receiver of _Order registered for a pub/sub event of _Order, on Events and AsyncEvents
    When: Its receivers are listed, and receivers are removed
    Then: Each list is of receivers of _Order, and pyright refuses removing a receiver of another
        payload
    """
    # Arrange
    placed = pubsub(_Order)
    events, async_events = Events(), AsyncEvents()
    events.register(placed, _log)
    async_events.register(placed, _log)

    # Act
    listed, awaited = events.handlers(placed), async_events.handlers(placed)
    events.remove(placed, _quote)  # pyright: ignore[reportArgumentType]
    async_events.remove(placed, _quote)  # pyright: ignore[reportArgumentType]
    events.remove(placed, _log)

    # Assert
    assert_type(listed, tuple[Callable[[_Order], object], ...])
    assert_type(awaited, tuple[Callable[[_Order], object], ...])
    assert (listed, awaited, events.handlers(placed)) == ((_log,), (_log,), ())


def test_emit_returns_what_the_pattern_emits() -> None:
    """
    Events.emit should be typed by what the event's pattern emits, and take only its payload.

    Given: A pub/sub event, a request, a request of an empty payload, and their handlers
    When: Each is emitted, and the event with another payload
    Then: Pub/sub gives None, each request its reply, and another payload is a type error
    """
    # Arrange
    events = Events()
    placed = pubsub(_Order)
    priced = request(_PlaceOrder, reply=_Order)
    tick = request(_Tick, reply=int)

    @events.handle(placed)
    def notified(order: _Order) -> None: ...

    @events.handle(priced)
    def answered(order: _PlaceOrder) -> _Order:
        return _Order()

    @events.handle(tick)
    def counted(_tick: _Tick) -> int:
        return 1

    # Act
    published = events.emit(placed, _Order())
    reply = events.emit(priced, _PlaceOrder())
    count = events.emit(tick, _Tick())

    # Assert
    assert_type(published, None)
    assert_type(reply, _Order)
    assert_type(count, int)
    events.emit(placed, _Invoice())  # pyright: ignore[reportArgumentType]


async def test_async_emit_returns_what_the_pattern_emits() -> None:
    """
    AsyncEvents.emit should await to what the event's pattern emits, and take only its payload.

    Given: A pub/sub event, a request with an async responder, and a request of an empty
        payload with a sync one
    When: Each is emitted, and the event with another payload
    Then: Pub/sub gives None, each request its reply, and another payload is a type error
    """
    # Arrange
    events = AsyncEvents()
    placed = pubsub(_Order)
    priced = request(_PlaceOrder, reply=_Order)
    tick = request(_Tick, reply=int)

    @events.handle(placed)
    def notified(order: _Order) -> None: ...

    @events.handle(priced)
    async def answered(order: _PlaceOrder) -> _Order:
        await asyncio.sleep(0)
        return _Order()

    @events.handle(tick)
    def counted(_tick: _Tick) -> int:
        return 1

    # Act
    published = await events.emit(placed, _Order())
    reply = await events.emit(priced, _PlaceOrder())
    count = await events.emit(tick, _Tick())

    # Assert
    assert_type(published, None)
    assert_type(reply, _Order)
    assert_type(count, int)
    await events.emit(placed, _Invoice())  # pyright: ignore[reportArgumentType]


async def test_bind_is_typed_by_the_event_and_factory() -> None:
    """
    A bound function should be typed by its event, its emit and its factory.

    Given: A request of _PlaceOrder replying _Order, on Events and AsyncEvents
    When: It's bound with and without sync and async factories
    Then: Each takes the payload or the factory's parameters and returns the reply, or a coroutine
        of it with AsyncEvents; an async factory with Events, and a wrong argument, are refused
    """
    # Arrange
    priced = request(_PlaceOrder, reply=_Order)
    events, async_events = Events(), AsyncEvents()
    events.register(priced, _quote)
    async_events.register(priced, _quote_later)

    def placing(count: int, /) -> _PlaceOrder:
        return _PlaceOrder()

    async def placing_later(count: int, /) -> _PlaceOrder:
        await asyncio.sleep(0)
        return _PlaceOrder()

    # Act
    plain = bind(priced, events.emit)
    awaited = bind(priced, async_events.emit)
    built = bind(priced, events.emit, factory=placing)
    built_awaited = bind(priced, async_events.emit, factory=placing)
    built_later = bind(priced, async_events.emit, factory=placing_later)
    with pytest.raises(TypeError, match="sync emitter"):
        bind(priced, events.emit, factory=placing_later)  # pyright: ignore[reportCallIssue, reportArgumentType]

    # Assert
    assert_type(plain, Callable[[_PlaceOrder], _Order])
    assert_type(awaited, Callable[[_PlaceOrder], CoroutineType[Any, Any, _Order]])
    assert_type(built, Callable[[int], _Order])
    assert_type(built_awaited, Callable[[int], CoroutineType[Any, Any, _Order]])
    assert_type(built_later, Callable[[int], Coroutine[Any, Any, _Order]])
    assert isinstance(plain(_PlaceOrder()), _SpecialOrder)
    assert isinstance(await awaited(_PlaceOrder()), _SpecialOrder)
    assert isinstance(built(1), _SpecialOrder)
    assert isinstance(await built_awaited(1), _SpecialOrder)
    assert isinstance(await built_later(1), _SpecialOrder)
    plain(_Invoice())  # pyright: ignore[reportArgumentType]
    built("one")  # pyright: ignore[reportArgumentType]


def test_events_emits_is_typed_by_the_factory_and_reply() -> None:
    """
    A function decorated with Events.emits should be typed by its factory and the event's reply.

    Given: A request of _PlaceOrder replying _Order, on Events
    When: Factories are decorated with emits for it
    Then: A sync factory of the payload gives a function of its parameters returning the reply;
        a factory of another payload, and an async factory, are refused
    """
    # Arrange
    priced = request(_PlaceOrder, reply=_Order)
    events = Events()

    def placing(count: int, /) -> _PlaceOrder:
        return _PlaceOrder()

    async def placing_later(count: int, /) -> _PlaceOrder:
        await asyncio.sleep(0)
        return _PlaceOrder()

    def invoicing(count: int, /) -> _Invoice:
        return _Invoice()

    # Act
    built = events.emits(priced)(placing)
    events.emits(priced)(invoicing)  # pyright: ignore[reportArgumentType]
    with pytest.raises(TypeError):
        events.emits(priced)(placing_later)  # pyright: ignore[reportArgumentType]

    # Assert
    assert_type(built, Callable[[int], _Order])


def test_async_events_emits_is_typed_by_the_factory_and_reply() -> None:
    """
    A function decorated with AsyncEvents.emits should return a coroutine of the event's reply.

    Given: A request of _PlaceOrder replying _Order, on AsyncEvents
    When: A sync and an async factory are decorated with emits for it
    Then: Each gives a function of the factory's parameters returning a coroutine of the reply
    """
    # Arrange
    priced = request(_PlaceOrder, reply=_Order)
    events = AsyncEvents()

    def placing(count: int, /) -> _PlaceOrder:
        return _PlaceOrder()

    async def placing_later(count: int, /) -> _PlaceOrder:
        await asyncio.sleep(0)
        return _PlaceOrder()

    # Act
    built = events.emits(priced)(placing)
    built_later = events.emits(priced)(placing_later)

    # Assert
    assert_type(built, Callable[[int], Coroutine[Any, Any, _Order]])
    assert_type(built_later, Callable[[int], Coroutine[Any, Any, _Order]])
