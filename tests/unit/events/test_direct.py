"""
Unit tests for the DirectBus adapter.

This test suite verifies the following behaviors:

DirectBus:
- Calling a factory-bound callable dispatches the constructed payload to a registered handler.
- All handlers registered on a channel receive the payload.
- Handlers on different channels are isolated from each other.
- A handler bound to one event definition handles emits through an equal definition.
- handle returns a Handler.
- Async handlers are rejected with TypeError at registration, in both the
  direct and decorator forms of handle.
- A plain decorator hiding an async handler is rejected at registration too.
- remove removes a handler; subsequent emits do not invoke it.
- remove ignores a handler registered on another bus.
- A handler registered after an event's first emits receives its next emit, whether or not the
  event had handlers before.
- A pub/sub event with no handlers reaches none, and emitting it raises nothing.
- handlers returns an empty tuple for an event with no handlers.
- handlers returns every handler registered for an event.
- handlers excludes a removed handler.
- handlers returns a schema-less event's handlers.
- handlers returns a snapshot that later registrations do not change.
- handlers returns a snapshot that later removals do not change.
- handlers returns the same value until the event's handlers change.
- A dispatcher receives the event's registered Handlers as they are, not a copy.
- A handler registered during an emit is not called by that emit, only by the next.
- A handler removed during an emit is still called by that emit, but not by the next.
- Handlers registered at the same time from several threads are all kept.
- The same callable may be registered multiple times independently.
- emit dispatches the payload to all registered handlers.
- How sync handler failures are collected is tested against both buses in
  test_direct_fan_out.py.
- A handler that removes a registration during dispatch does not prevent
  other handlers on the same emission from running.
- A schema-less PubSub event's handler is called with no arguments.
- Each PubSub handler runs in its own copy of the context: context variables one sets reach
  neither the other handlers nor the emitter, and each sees what the emitter set.

DirectBus (request events):
- emit returns the responder's reply.
- A callable bound with a factory for a request event returns the reply when called.
- emit raises NoResponderError when no responder is registered.
- emit raises MultipleRespondersError when several responders are registered.
- A responder's exception propagates directly, not as an ExceptionGroup.
- A responder may be registered via the decorator form of handle.
- A schema-less Request event's responder is called with no arguments.

DirectBus (dispatchers):
- A custom pattern is dispatched through a dispatcher passed with dispatchers=.
- dispatchers= replaces a default pattern's dispatcher.
- A subclass of a supported pattern is dispatched as that pattern.
- An unsupported pattern raises TypeError at handle, at bind, and at emit.

DirectBus (hooks):
- Hooks passed to bind run around each emit and see a request's reply.
- Hooks passed to emit run once around a pub/sub emit; hooks passed to handle run around
  their own handler only.
- Hooks passed to handle see a responder's failure.
- A payload-less event's hooks receive a NoPayload instance.
- Hooks run inside the emission's envelope.
- Async hooks raise TypeError at handle, at bind, and at emit.
- An observing hook returning an awaitable is logged; the reply returns and complete runs.

DirectBus (middleware):
- Publish middleware runs once around each emit, outside its hooks.
- Handle middleware runs around each handler, outside its hooks, and sees the reply.
- Publish middleware runs inside the emission's envelope.
- Handle middleware raising before next refuses the handler call.
- An async def middleware is refused when the bus is built.
- An unsupported pattern emitted directly fails before any middleware runs.
- A call object a middleware keeps doesn't keep the bus alive.
- Handle middleware reads the headers publish middleware added, read-only.
- A header's value reaches handle middleware as publish middleware set it, whatever its type.
- A handler's own emit has its own headers, and the outer handler's are restored after it.
- Publish middleware adding an envelope header refuses the emit on a bus with an envelope; no
  handler runs. A bus without an envelope reserves no envelope header names.
- A bus given custom envelope header names refuses those, and accepts the default names.
- Handle middleware on a bus without publish middleware sees no headers, even inside another
  message's delivery.

DirectBus (emitter):
- emitter, bound with bind, gives what bind does: a factory-built emit reaching the handler,
  and its reply.
- emitter refuses an unsupported pattern.
- A sync bus's emitter refuses async hooks when it's bound with them, and when they're passed
  in a call, before any handler runs.

DirectBus (with envelope):
- Handlers can access the Envelope during dispatch.
- Each top-level emission creates an independent envelope.
- A handler that emits an event receives a child envelope.
- The envelope is cleaned up after dispatch completes.
- A request reply is returned when envelope tracking is enabled.
"""

import gc
import sys
import threading
import weakref
from collections.abc import Awaitable, Callable, Collection
from contextvars import ContextVar
from functools import wraps
from typing import Any, Literal, cast
from unittest.mock import Mock
from uuid import UUID

import pytest

from stratae.events import (
    Consumer,
    DirectBus,
    Dispatch,
    EmitCallable,
    Envelope,
    EnvelopeFactory,
    EnvelopeHeaders,
    HandleCall,
    Handler,
    Handlers,
    Hooks,
    Immutable,
    Middleware,
    NoPayload,
    Producer,
    PublishCall,
    PubSub,
    Request,
    SyncHandler,
    bind,
)
from stratae.events.exceptions import (
    DuplicateHandlerError,
    MultipleRespondersError,
    NoResponderError,
)
from stratae.middleware import MiddlewareKindError


class _NoSuchBook(LookupError):
    """A deliberate failure, raised by the test."""

    def __init__(self) -> None:
        super().__init__("no such book")


class _RateLimited(PermissionError):
    """A deliberate failure, raised by the test."""

    def __init__(self) -> None:
        super().__init__("rate limited")


class _TaskCreated:
    def __init__(self, task_id: int) -> None:
        self.task_id = task_id

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, _TaskCreated):
            return NotImplemented
        return self.task_id == other.task_id


_task_created = PubSub(_TaskCreated)


class _BookQuery:
    def __init__(self, query: str) -> None:
        self.query = query


class _BookResult:
    def __init__(self, title: str) -> None:
        self.title = title


_find_book = Request(_BookQuery, reply=_BookResult)

_heartbeat = PubSub(name="heartbeat")
_ping = Request(reply=str, name="ping")


class _Gather[S, R](Immutable):
    """A custom pattern: every handler replies, and the emitter gets every reply."""

    __slots__ = ("emit_returns", "handler_returns", "is_signal", "name", "schema")

    name: str
    schema: type[S]
    is_signal: Literal[False]
    emit_returns: type[list[R]]
    handler_returns: type[R]

    def __init__(self, schema: type[S], *, reply: type[R]) -> None:
        self._assign(
            name=schema.__name__,
            schema=schema,
            is_signal=False,
            emit_returns=cast(type[list[R]], list),
            handler_returns=reply,
        )


def _gather_replies[S, R](
    event: _Gather[S, R], handlers: Handlers[Any, S, R], message: HandleCall
) -> list[R]:
    """Dispatch a _Gather event: call every handler, all sync here, and collect the replies."""
    return [handler(message) for handler in handlers.sync]


class _Command(Request[_BookQuery, _BookResult]):
    """A subclass of a supported pattern, with no dispatcher of its own."""

    __slots__ = ()


_quotes = _Gather(_BookQuery, reply=int)


@pytest.fixture
def bus() -> DirectBus:
    """Return a fresh DirectBus instance with no envelope."""
    return DirectBus()


@pytest.fixture
def bus_with_envelope() -> DirectBus:
    """Return a fresh DirectBus instance with envelope tracking enabled."""
    return DirectBus(envelope_factory=EnvelopeFactory())


def test_bus_satisfies_producer_protocol(bus: DirectBus):
    """
    DirectBus should satisfy the Producer protocol.

    Given: A DirectBus
    When: checked against the Producer protocol
    Then: isinstance should return True
    """
    assert isinstance(bus, Producer)


def test_bus_emit_satisfies_emit_callable_protocol(bus: DirectBus):
    """
    DirectBus.emit should satisfy the EmitCallable protocol.

    Given: A DirectBus
    When: its bound emit method is checked against the EmitCallable protocol
    Then: isinstance should return True
    """
    assert isinstance(bus.emit, EmitCallable)


def test_bus_satisfies_consumer_protocol(bus: DirectBus):
    """
    DirectBus should satisfy the Consumer protocol.

    Given: A DirectBus
    When: checked against the Consumer protocol
    Then: isinstance should return True
    """
    assert isinstance(bus, Consumer)


def test_calling_bound_event_forwards_payload_to_handler(bus: DirectBus):
    """
    Calling a callable bound with no factory should dispatch an already-built payload.

    Given: A handler registered via bus.handle, and a callable bound with no factory
    When: The callable is called with a ready-made payload
    Then: The handler should be called with that payload
    """
    # Arrange
    handler = Mock()
    emit = bus.bind(_task_created)
    bus.handle(_task_created, handler)

    # Act
    emit(_TaskCreated(1))

    # Assert
    handler.assert_called_once_with(_TaskCreated(1))


def test_calling_factory_bound_event_dispatches_to_handler(bus: DirectBus):
    """
    Calling a callable bound with a factory should dispatch the constructed payload.

    Given: A handler registered via bus.handle
    When: The callable bound with a factory is called
    Then: The handler should be called with the constructed payload
    """
    # Arrange
    handler = Mock()
    emit = bus.bind(_task_created, factory=_TaskCreated)
    bus.handle(_task_created, handler)

    # Act
    emit(task_id=1)

    # Assert
    handler.assert_called_once_with(_TaskCreated(1))


def test_dispatches_to_all_handlers_on_channel(bus: DirectBus):
    """
    All handlers registered on the same event should receive the payload.

    Given: Two handlers registered to the same event
    When: An event is emitted
    Then: Both handlers should be called with the payload
    """
    # Arrange
    handler_a = Mock()
    handler_b = Mock()
    emit = bus.bind(_task_created, factory=_TaskCreated)
    bus.handle(_task_created, handler_a)
    bus.handle(_task_created, handler_b)

    # Act
    emit(task_id=2)

    # Assert
    handler_a.assert_called_once_with(_TaskCreated(2))
    handler_b.assert_called_once_with(_TaskCreated(2))


def test_channel_isolation(bus: DirectBus):
    """
    Handlers registered to one event should not receive events emitted on another.

    Given: Two handlers each registered to a different event
    When: An event is emitted on one event
    Then: Only the handler for that event should be called
    """
    # Arrange
    task_event = PubSub(_TaskCreated)
    order_event = PubSub(_TaskCreated, name="order")
    emit_task = bus.bind(task_event, factory=_TaskCreated)
    task_handler = Mock()
    order_handler = Mock()
    bus.handle(task_event, task_handler)
    bus.handle(order_event, order_handler)

    # Act
    emit_task(task_id=3)

    # Assert
    task_handler.assert_called_once_with(_TaskCreated(3))
    order_handler.assert_not_called()


def test_equal_event_reaches_handler(bus: DirectBus):
    """
    A handler should receive emits through an equal, separately built event definition.

    Given: A handler registered against one PubSub definition
    When: A payload is emitted through an equal definition built separately
    Then: The handler is called with the payload, and both definitions list it
    """
    # Arrange
    handler = Mock()
    handled_event = PubSub(_TaskCreated)
    emitted_event = PubSub(_TaskCreated)
    registered = bus.handle(handled_event, handler)

    # Act
    bus.emit(emitted_event, _TaskCreated(4))

    # Assert
    handler.assert_called_once_with(_TaskCreated(4))
    assert tuple(bus.handlers(emitted_event)) == (registered,)


def test_handle_returns_handler(bus: DirectBus):
    """
    ``handle`` should return the Handler wrapping the registered callable.

    Given: A DirectBus
    When: handle is called with a callable
    Then: The returned Handler should call it with the payload of the message it's given
    """
    fn = Mock()
    handle = bus.handle(_task_created, fn)

    handle.call(HandleCall(_task_created, None, _TaskCreated(1)))

    fn.assert_called_once_with(_TaskCreated(1))


def test_async_handler_rejected_at_registration(bus: DirectBus):
    """
    Registering an async handler directly should raise TypeError.

    Given: An async callable
    When: handle is called with it and an event
    Then: A TypeError names the bus and says it runs handlers synchronously
    """

    # Arrange
    async def handler(_: _TaskCreated) -> None: ...

    # Act / Assert
    with pytest.raises(TypeError, match="DirectBus runs handlers synchronously"):
        bus.handle(_task_created, handler)  # pyright: ignore[reportCallIssue, reportArgumentType]


def test_async_handler_rejected_in_decorator_form(bus: DirectBus):
    """
    The decorator form of handle should reject an async handler.

    Given: A decorator produced by handle without a callable
    When: The decorator is applied to an async callable
    Then: A TypeError should be raised
    """
    # Arrange
    decorator = bus.handle(_task_created)

    async def handler(_: _TaskCreated) -> None: ...

    # Act / Assert
    with pytest.raises(TypeError):
        decorator(handler)  # pyright: ignore[reportArgumentType]


def test_decorated_async_handler_rejected_at_registration(bus: DirectBus):
    """
    A plain decorator hiding an async handler should be refused, not run and dropped.

    Given: A sync `functools.wraps` decorator passing an async handler's coroutine through
    When: handle is called with it
    Then: A TypeError says the bus runs handlers synchronously
    """

    # Arrange
    async def handler(_: _TaskCreated) -> None: ...

    @wraps(handler)
    def logged(created: _TaskCreated) -> Awaitable[None]:
        return handler(created)

    # Act / Assert
    with pytest.raises(TypeError, match="DirectBus runs handlers synchronously"):
        bus.handle(_task_created, logged)  # pyright: ignore[reportCallIssue, reportArgumentType]


def test_remove_prevents_further_dispatch(bus: DirectBus):
    """
    Removed handlers should not receive subsequent emissions.

    Given: A handler registered and then removed
    When: An event is emitted
    Then: The handler should not be called
    """
    # Arrange
    handler = Mock()
    emit = bus.bind(_task_created, factory=_TaskCreated)
    handle = bus.handle(_task_created, handler)
    bus.remove(handle)

    # Act
    emit(task_id=4)

    # Assert
    handler.assert_not_called()


def test_remove_ignores_handler_from_another_bus(bus: DirectBus):
    """
    Remove should ignore a handler this bus doesn't have.

    Given: A handler registered on another bus, for an event this bus has never seen
    When: This bus removes it
    Then: Nothing is raised, and the other bus still dispatches to it
    """
    # Arrange
    other = DirectBus()
    handler = Mock()
    foreign = other.handle(_task_created, handler)

    # Act
    bus.remove(foreign)

    # Assert
    other.emit(_task_created, _TaskCreated(1))
    handler.assert_called_once_with(_TaskCreated(1))


def test_handler_registered_after_first_emits_receives_next(bus: DirectBus):
    """
    A handler registered after an event's first emits should receive its next emit.

    Given: An event emitted with no handlers, then with one handler
    When: A second handler is registered and the event emitted again
    Then: The first handler received both later emits, and the second only the last
    """
    # Arrange
    first, second = Mock(), Mock()
    bus.emit(_task_created, _TaskCreated(1))
    bus.handle(_task_created, first)
    bus.emit(_task_created, _TaskCreated(2))
    bus.handle(_task_created, second)

    # Act
    bus.emit(_task_created, _TaskCreated(3))

    # Assert
    assert first.call_count == 2
    second.assert_called_once_with(_TaskCreated(3))


def test_emit_without_handlers_reaches_none(bus: DirectBus):
    """
    A pub/sub event with no handlers should reach none, without raising.

    Given: A pub/sub event with no handlers on this bus
    When: It's emitted
    Then: The emit returns None, and the bus still has no handlers for it
    """
    # Act
    result = bus.emit(_task_created, _TaskCreated(1))

    # Assert
    assert result is None
    assert tuple(bus.handlers(_task_created)) == ()


def test_handlers_empty_for_event_without_handlers(bus: DirectBus):
    """
    ``handlers`` should return an empty tuple for an event nothing handles.

    Given: A DirectBus with no handlers registered
    When: handlers is called for an event
    Then: An empty tuple should be returned
    """
    # Act
    result = bus.handlers(_task_created)

    # Assert
    assert tuple(result) == ()


def test_handlers_returns_registered_handlers(bus: DirectBus):
    """
    ``handlers`` should return every handler registered for an event.

    Given: Two handlers registered to the same event
    When: handlers is called for that event
    Then: Both Handlers should be returned
    """
    # Arrange
    handle_a = bus.handle(_task_created, Mock())
    handle_b = bus.handle(_task_created, Mock())

    # Act
    result = bus.handlers(_task_created)

    # Assert
    assert set(result) == {handle_a, handle_b}


def test_handlers_excludes_removed_handler(bus: DirectBus):
    """
    ``handlers`` should not return a handler after it is removed.

    Given: Two handlers registered to the same event, one of them then removed
    When: handlers is called for that event
    Then: Only the remaining Handler should be returned
    """
    # Arrange
    kept = bus.handle(_task_created, Mock())
    removed = bus.handle(_task_created, Mock())
    bus.remove(removed)

    # Act
    result = bus.handlers(_task_created)

    # Assert
    assert tuple(result) == (kept,)


def test_handlers_returns_signal_event_handlers(bus: DirectBus):
    """
    ``handlers`` should return the handlers of a schema-less event.

    Given: A responder registered to a schema-less Request event
    When: handlers is called for that event
    Then: The responder's Handler should be returned
    """
    # Arrange
    responder = bus.handle(_ping, Mock(return_value="pong"))

    # Act
    result = bus.handlers(_ping)

    # Assert
    assert tuple(result) == (responder,)


def test_handlers_snapshot_unchanged_by_later_registration(bus: DirectBus):
    """
    ``handlers`` should return a snapshot that later registrations don't change.

    Given: The handlers of an event, looked up while it has one handler
    When: Another handler is registered to that event
    Then: The earlier result should still hold only the first Handler
    """
    # Arrange
    first = bus.handle(_task_created, Mock())
    result = bus.handlers(_task_created)

    # Act
    bus.handle(_task_created, Mock())

    # Assert
    assert tuple(result) == (first,)


def test_handlers_snapshot_unchanged_by_later_removal(bus: DirectBus):
    """
    ``handlers`` should return a snapshot that later removals don't change.

    Given: The handlers of an event, looked up while it has two handlers
    When: One of them is removed
    Then: The earlier result should still hold both Handlers
    """
    # Arrange
    kept = bus.handle(_task_created, Mock())
    removed = bus.handle(_task_created, Mock())
    result = bus.handlers(_task_created)

    # Act
    bus.remove(removed)

    # Assert
    assert tuple(result) == (kept, removed)


def test_handlers_same_value_until_changed(bus: DirectBus):
    """
    ``handlers`` should return the same value until the event's handlers change.

    Given: An event with one handler
    When: handlers is called twice, then again after another registration
    Then: The first two calls should return the same object, and the third a new one
    """
    # Arrange
    bus.handle(_task_created, Mock())

    # Act
    first, second = bus.handlers(_task_created), bus.handlers(_task_created)
    bus.handle(_task_created, Mock())
    third = bus.handlers(_task_created)

    # Assert
    assert first is second
    assert third is not first


def test_dispatcher_receives_registered_handlers_as_given():
    """
    A dispatcher should receive the event's registered handlers as they are, not a copy.

    Given: A bus whose PubSub dispatcher records the handlers it's given, and two handlers
    When: The event is emitted
    Then: The dispatcher should receive the same Handlers that handlers returns
    """
    # Arrange
    received: list[Collection[Handler[Any, Any, ..., Any]]] = []

    def record[S](
        event: PubSub[S, Any],
        handlers: Collection[Handler[Any, S, ..., object]],
        message: HandleCall,
    ) -> None:
        received.append(handlers)

    bus = DirectBus(dispatchers=[Dispatch(PubSub, record)])
    bus.handle(_task_created, Mock())
    bus.handle(_task_created, Mock())

    # Act
    bus.emit(_task_created, _TaskCreated(1))

    # Assert
    assert len(received) == 1
    assert received[0] is bus.handlers(_task_created)
    assert isinstance(received[0], Handlers)


def test_handler_registered_during_emit_waits_for_next_emit(bus: DirectBus):
    """
    A handler registered while an emit runs should be called by the next emit, not that one.

    Given: A handler that registers another handler the first time it runs
    When: The event is emitted twice
    Then: The registered handler should be called by the second emit only
    """
    # Arrange
    late = Mock()
    registered: list[Handler[Any, Any, ..., Any]] = []

    def register_late(_: object) -> None:
        if not registered:
            registered.append(bus.handle(_task_created, late))

    bus.handle(_task_created, register_late)

    # Act
    bus.emit(_task_created, _TaskCreated(1))
    late.assert_not_called()
    bus.emit(_task_created, _TaskCreated(2))

    # Assert
    late.assert_called_once_with(_TaskCreated(2))


def test_handler_removed_during_emit_still_runs_in_that_emit(bus: DirectBus):
    """
    A handler removed while an emit runs should still be called by that emit, not the next.

    Given: A handler that removes another handler of the same event
    When: The event is emitted twice
    Then: The removed handler should be called by the first emit only, whatever the order
    """
    # Arrange
    removed_mock = Mock()
    removed = bus.handle(_task_created, removed_mock)
    bus.handle(_task_created, lambda _: bus.remove(removed))

    # Act
    bus.emit(_task_created, _TaskCreated(1))
    bus.emit(_task_created, _TaskCreated(2))

    # Assert
    removed_mock.assert_called_once_with(_TaskCreated(1))


def test_concurrent_registrations_keep_every_handler(bus: DirectBus):
    """
    Handlers registered at the same time from several threads should all be kept.

    Given: Several threads released together, each registering many handlers to one event,
        with the interpreter switching threads as often as it can
    When: Every thread has finished
    Then: The event should hold every handler registered
    """
    # Arrange
    threads, per_thread = 8, 100
    start = threading.Barrier(threads)

    def register() -> None:
        start.wait()
        for _ in range(per_thread):
            bus.handle(_task_created, lambda _: None)

    workers = [threading.Thread(target=register) for _ in range(threads)]
    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)

    # Act
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join()
    finally:
        sys.setswitchinterval(interval)

    # Assert
    assert len(bus.handlers(_task_created)) == threads * per_thread


def _noted(event: object, payload: object) -> None:
    """Do nothing, as a hook to give."""


class _Listener:
    def on_created(self, task: _TaskCreated) -> None:
        """Do nothing, as a method of one instance."""


class _Unhashable:
    __hash__ = None  # pyright: ignore[reportAssignmentType]

    def __call__(self, task: _TaskCreated) -> None:
        """Do nothing, as a callable that can't be hashed."""


def _directly(bus: Any, fn: Callable[..., Any], hooks: Hooks[Any, Any]) -> object:
    """Register `fn` with `hooks` by calling handle with it."""
    return bus.handle(_task_created, fn, hooks=hooks)


def _decorating(bus: Any, fn: Callable[..., Any], hooks: Hooks[Any, Any]) -> object:
    """Register `fn` with `hooks` through handle's decorator."""
    return bus.handle(_task_created, hooks=hooks)(fn)


@pytest.mark.parametrize("register", [_directly, _decorating])
def test_same_function_with_equal_hooks_is_refused(bus: DirectBus, register: Callable[..., object]):
    """
    A function an event already has, with equal hooks, should be refused when it's registered.

    Given: A function registered for an event with hooks
    When: It's registered again with equal hooks, directly or as a decorator
    Then: DuplicateHandlerError names the event, and the event keeps its one handler
    """

    # Arrange
    def handler(task: _TaskCreated) -> None: ...

    first = bus.handle(_task_created, handler, hooks=Hooks(before=(_noted,)))

    # Act / Assert
    with pytest.raises(DuplicateHandlerError, match="_TaskCreated"):
        register(bus, handler, Hooks(before=(_noted,)))
    assert tuple(bus.handlers(_task_created)) == (first,)


def test_empty_hooks_count_as_none(bus: DirectBus):
    """
    A handler registered with empty hooks should be the handler registered with none.

    Given: A function registered for an event with no hooks
    When: It's registered again with empty Hooks()
    Then: DuplicateHandlerError is raised, and the first handler holds no hooks
    """

    # Arrange
    def handler(task: _TaskCreated) -> None: ...

    first = bus.handle(_task_created, handler)

    # Act / Assert
    with pytest.raises(DuplicateHandlerError):
        bus.handle(_task_created, handler, hooks=Hooks())
    assert first.hooks is None


def test_same_method_of_one_instance_is_refused(bus: DirectBus):
    """
    The same method of one instance, read twice, should be refused the second time.

    Given: A method of one instance registered for an event
    When: The same instance's method is read again and registered
    Then: DuplicateHandlerError is raised
    """
    # Arrange
    listener = _Listener()
    bus.handle(_task_created, listener.on_created)

    # Act / Assert
    with pytest.raises(DuplicateHandlerError):
        bus.handle(_task_created, listener.on_created)


def test_unequal_registrations_of_one_function_all_register(bus: DirectBus):
    """
    Registrations that aren't equal should all register, even of one function.

    Given: A function, another event, two instances of a class, and a closure factory
    When: The function is registered with no hooks and with hooks, and on the other event;
        each instance's method is registered; and two closures from the factory are
        registered
    Then: Every registration is kept, and an emit runs each handler of the event once
    """
    # Arrange
    calls: list[str] = []

    def handler(task: _TaskCreated) -> None:
        calls.append("handler")

    def closure() -> Callable[[_TaskCreated], None]:
        def handle(task: _TaskCreated) -> None:
            calls.append("closure")

        return handle

    # Act
    bus.handle(_task_created, handler)
    bus.handle(_task_created, handler, hooks=Hooks(before=(_noted,)))
    bus.handle(_heartbeat, lambda: None)
    bus.handle(_task_created, _Listener().on_created)
    bus.handle(_task_created, _Listener().on_created)
    bus.handle(_task_created, closure())
    bus.handle(_task_created, closure())
    bus.emit(_task_created, _TaskCreated(1))

    # Assert
    assert len(bus.handlers(_task_created)) == 6
    assert sorted(calls) == ["closure", "closure", "handler", "handler"]


def test_same_function_on_another_event_registers(bus: DirectBus):
    """
    A function should register once on each event it handles.

    Given: A function registered for one event
    When: It's registered for another event of the same payload
    Then: Both events have it
    """
    # Arrange
    other = PubSub(_TaskCreated, name="task archived")

    def handler(task: _TaskCreated) -> None: ...

    bus.handle(_task_created, handler)

    # Act
    bus.handle(other, handler)

    # Assert
    assert len(bus.handlers(_task_created)) == len(bus.handlers(other)) == 1


def test_removed_handler_can_be_registered_again(bus: DirectBus):
    """
    A handler should register again once it's removed, and remove takes an equal handler.

    Given: A function registered for an event, and a handler equal to it built apart
    When: The equal handler is removed, and the function registered again
    Then: The event has no handlers in between, and the new registration runs
    """
    # Arrange
    handler = Mock()
    registered = bus.handle(_task_created, handler)
    equal: SyncHandler[Any, _TaskCreated, ..., None] = SyncHandler(
        handler, None, lambda message: None, registered.config
    )

    # Act
    bus.remove(equal)
    between = bus.handlers(_task_created)
    bus.handle(_task_created, handler)
    bus.emit(_task_created, _TaskCreated(2))

    # Assert
    assert tuple(between) == ()
    handler.assert_called_once()


def test_unhashable_function_is_refused(bus: DirectBus):
    """
    An unhashable function should be refused with TypeError, leaving the event unchanged.

    Given: A callable that can't be hashed
    When: It's registered for an event
    Then: TypeError says it's unhashable, and the event has no handlers
    """
    # Act / Assert
    with pytest.raises(TypeError, match="unhashable"):
        bus.handle(_task_created, _Unhashable())
    assert tuple(bus.handlers(_task_created)) == ()


def test_emit_dispatches_payload(bus: DirectBus):
    """
    ``emit`` should dispatch the payload to registered handlers.

    Given: A handler registered to an event
    When: emit is called with that event
    Then: The handler should receive the payload
    """
    # Arrange
    handler = Mock()
    bus.handle(_task_created, handler)
    payload = _TaskCreated(6)

    # Act
    bus.emit(_task_created, payload)

    # Assert
    handler.assert_called_once_with(payload)


def test_emit_invokes_all_handlers(bus: DirectBus):
    """
    ``emit`` should invoke every handler registered for the given event.

    Given: Two handlers registered to an event
    When: emit is called directly
    Then: Both handlers should receive the payload
    """
    # Arrange
    handler_a = Mock()
    handler_b = Mock()
    bus.handle(_task_created, handler_a)
    bus.handle(_task_created, handler_b)
    payload = _TaskCreated(7)

    # Act
    bus.emit(_task_created, payload)

    # Assert
    handler_a.assert_called_once_with(payload)
    handler_b.assert_called_once_with(payload)


def test_handler_removing_registration_during_dispatch_does_not_break_other_handlers(
    bus: DirectBus,
):
    """
    A removed handler mid-dispatch should not prevent other handlers from running.

    Handler order isn't specified, so several other handlers are registered alongside the
    self-removing one, so that some run after it whatever the order.

    Given: A self-removing handler and several other handlers registered to an event
    When: an event is emitted
    Then: Every other handler should still be called, and no error should be raised
    """
    # Arrange
    other_handlers = [Mock() for _ in range(20)]

    def self_removing(_: object) -> None:
        bus.remove(first_handle)

    first_handle = bus.handle(_task_created, self_removing)
    for handler in other_handlers:
        bus.handle(_task_created, handler)
    payload = _TaskCreated(12)

    # Act
    bus.emit(_task_created, payload)

    # Assert
    for handler in other_handlers:
        handler.assert_called_once_with(payload)


def test_signal_pubsub_calls_handler_with_no_arguments(bus: DirectBus):
    """
    A schema-less PubSub event's handler should be called with no arguments.

    Given: A handler that takes no parameters, registered to a PubSub event with no schema
    When: The event is emitted via its bound BoundSignal callable
    Then: The handler should run, receiving no arguments
    """
    # Arrange
    calls: list[bool] = []

    @bus.handle(_heartbeat)
    def _() -> None:
        calls.append(True)

    signal = bus.bind(_heartbeat)

    # Act
    signal()

    # Assert
    assert calls == [True]


def test_request_emit_returns_responder_reply(bus: DirectBus):
    """
    ``emit`` should return the responder's reply for a request event.

    Given: A responder registered to a request event
    When: emit is called with that event
    Then: The responder's return value should be returned
    """
    # Arrange
    reply = _BookResult("Dune")
    bus.handle(_find_book, Mock(return_value=reply))
    payload = _BookQuery("dune")

    # Act
    result = bus.emit(_find_book, payload)

    # Assert
    assert result is reply


def test_bound_request_event_returns_reply(bus: DirectBus):
    """
    Calling a callable bound with a factory for a request event should return the responder's reply.

    Given: A responder registered to a request event bound via bus.bind
    When: The callable is called
    Then: The responder's return value should be returned
    """
    # Arrange
    reply = _BookResult("Dune")
    find_book = bus.bind(_find_book, factory=_BookQuery)
    bus.handle(_find_book, Mock(return_value=reply))

    # Act
    result = find_book(query="dune")

    # Assert
    assert result is reply


def test_request_emit_raises_without_responder(bus: DirectBus):
    """
    ``emit`` should raise NoResponderError when a request event has no responder.

    Given: A request event with no registered responder
    When: emit is called with that event
    Then: A NoResponderError should be raised
    """
    with pytest.raises(NoResponderError):
        bus.emit(_find_book, _BookQuery("dune"))


def test_request_emit_raises_with_multiple_responders(bus: DirectBus):
    """
    ``emit`` should raise MultipleRespondersError when several responders are registered.

    Given: Two responders registered to a request event
    When: emit is called with that event
    Then: A MultipleRespondersError should be raised
    """
    # Arrange
    bus.handle(_find_book, Mock(return_value=_BookResult("first")))
    bus.handle(_find_book, Mock(return_value=_BookResult("second")))

    # Act / Assert
    with pytest.raises(MultipleRespondersError):
        bus.emit(_find_book, _BookQuery("dune"))


def test_request_responder_exception_propagates_directly(bus: DirectBus):
    """
    A responder's exception should propagate to the emitter unwrapped.

    Given: A responder that raises, registered to a request event
    When: emit is called with that event
    Then: The responder's exception should be raised directly, not as an ExceptionGroup
    """
    # Arrange
    error = ValueError("boom")
    bus.handle(_find_book, Mock(side_effect=error))

    # Act / Assert
    with pytest.raises(ValueError, match="boom") as exc_info:
        bus.emit(_find_book, _BookQuery("dune"))

    assert exc_info.value is error


def test_request_responder_registered_via_decorator(bus: DirectBus):
    """
    A responder registered via the decorator form of handle should serve requests.

    Given: A responder registered with @bus.handle on a request event
    When: emit is called with that event
    Then: The responder's return value should be returned
    """
    # Arrange
    reply = _BookResult("Dune")

    @bus.handle(_find_book)
    def _(_: _BookQuery) -> _BookResult:
        return reply

    # Act
    result = bus.emit(_find_book, _BookQuery("dune"))

    # Assert
    assert result is reply


def test_signal_request_calls_responder_with_no_arguments(bus: DirectBus):
    """
    A schema-less Request event's responder should be called with no arguments.

    Given: A responder that takes no parameters, registered to a Request event with no schema
    When: The event is emitted via its bound BoundSignal callable
    Then: The responder's return value should be returned
    """

    # Arrange
    @bus.handle(_ping)
    def _() -> str:
        return "pong"

    ping = bus.bind(_ping)

    # Act
    result = ping()

    # Assert
    assert result == "pong"


def test_handler_can_access_envelope_during_dispatch(bus_with_envelope: DirectBus):
    """
    Handlers should be able to access a valid Envelope during dispatch.

    Given: A handler that captures the current envelope
    When: An event is emitted
    Then: The captured value should be an Envelope instance
    """
    # Arrange
    emit = bus_with_envelope.bind(_task_created, factory=_TaskCreated)
    captured: list[Envelope] = []

    def handler(_: object) -> None:
        envelope = Envelope.current()
        assert envelope is not None
        captured.append(envelope)

    bus_with_envelope.handle(_task_created, handler)

    # Act
    emit(task_id=1)

    # Assert
    assert len(captured) == 1
    assert isinstance(captured[0], Envelope)


def test_each_emission_creates_independent_envelope(bus_with_envelope: DirectBus):
    """
    Each top-level emission should produce an envelope with a unique correlation id.

    Given: A handler that captures the current envelope
    When: Two separate events are emitted
    Then: Each emission should have a distinct correlation id
    """
    # Arrange
    emit = bus_with_envelope.bind(_task_created, factory=_TaskCreated)
    captured: list[Envelope] = []

    def handler(_: object) -> None:
        envelope = Envelope.current()
        assert envelope is not None
        captured.append(envelope)

    bus_with_envelope.handle(_task_created, handler)

    # Act
    emit(task_id=1)
    emit(task_id=2)

    # Assert
    assert captured[0].correlation_id != captured[1].correlation_id


def test_nested_emission_produces_child_envelope(bus_with_envelope: DirectBus):
    """
    A handler that emits an event should receive a child envelope linked to the outer one.

    Given: An outer handler that emits on a second event, and an inner handler on that event
    When: The outer event is emitted
    Then: The inner envelope should share the outer correlation id and
          have the outer message id as its causation id
    """
    # Arrange
    outer_event = PubSub(_TaskCreated)
    inner_event = PubSub(_TaskCreated, name="inner")
    emit_outer = bus_with_envelope.bind(outer_event, factory=_TaskCreated)
    emit_inner = bus_with_envelope.bind(inner_event, factory=_TaskCreated)
    outer_envelopes: list[Envelope] = []
    inner_envelopes: list[Envelope] = []

    @bus_with_envelope.handle(outer_event)
    def _(_: object) -> None:
        envelope = Envelope.current()
        assert envelope is not None
        outer_envelopes.append(envelope)
        emit_inner(task_id=99)

    @bus_with_envelope.handle(inner_event)
    def _(_: object) -> None:
        envelope = Envelope.current()
        assert envelope is not None
        inner_envelopes.append(envelope)

    # Act
    emit_outer(task_id=1)

    # Assert
    assert inner_envelopes[0].correlation_id == outer_envelopes[0].correlation_id
    assert inner_envelopes[0].causation_id == outer_envelopes[0].message_id
    assert inner_envelopes[0].message_id != outer_envelopes[0].message_id


def test_envelope_cleaned_up_after_dispatch(bus_with_envelope: DirectBus):
    """
    The Envelope should not be accessible after dispatch completes.

    Given: A DirectBus with a registered handler
    When: An event is emitted and dispatch completes
    Then: Accessing the current envelope should return None
    """
    # Arrange
    emit = bus_with_envelope.bind(_task_created, factory=_TaskCreated)

    @bus_with_envelope.handle(_task_created)
    def _(_: _TaskCreated) -> None: ...

    # Act
    emit(task_id=1)

    # Assert
    assert Envelope.current() is None


def test_request_reply_returned_with_envelope(bus_with_envelope: DirectBus):
    """
    A request event should return its reply when envelope tracking is enabled.

    Given: A responder registered to a request event on an envelope-tracking bus
    When: emit is called with that event
    Then: The responder's return value should be returned
    """
    # Arrange
    reply = _BookResult("Dune")
    bus_with_envelope.handle(_find_book, Mock(return_value=reply))

    # Act
    result = bus_with_envelope.emit(_find_book, _BookQuery("dune"))

    # Assert
    assert result is reply


def test_async_callable_object_rejected_at_registration(bus: DirectBus):
    """
    Registering an object with async __call__ should raise TypeError, like an async function.

    Given: An instance of a class whose __call__ is async
    When: handle is called with it and an event
    Then: A TypeError should be raised
    """

    # Arrange
    class Handler:
        async def __call__(self, _: _TaskCreated) -> None: ...

    # Act / Assert
    with pytest.raises(TypeError):
        bus.handle(_task_created, Handler())  # pyright: ignore[reportCallIssue, reportArgumentType]


# region: Dispatchers


def test_custom_pattern_dispatched_via_dispatchers_argument():
    """
    A custom pattern should be dispatched through a dispatcher passed to the bus.

    Given: A bus constructed with a dispatcher for a custom pattern, and two handlers
    When: An event of that pattern is emitted
    Then: The emitter gets the dispatcher's result, every handler's reply
    """
    # Arrange
    bus = DirectBus(dispatchers=[Dispatch(_Gather, _gather_replies)])
    bus.handle(_quotes, lambda query: len(query.query))
    bus.handle(_quotes, lambda query: 2 * len(query.query))

    # Act
    replies = bus.emit(_quotes, _BookQuery("dune"))

    # Assert
    assert sorted(replies) == [4, 8]


def test_dispatchers_argument_replaces_default():
    """
    A dispatcher passed for a default pattern should replace the bus's own.

    Given: A bus whose PubSub dispatcher is replaced by one that records the message's payload
    When: A pub/sub event is emitted
    Then: The replacement runs instead of the default fan-out
    """
    # Arrange
    dispatched: list[Any] = []

    def record[S](
        event: PubSub[S, Any],
        handlers: Collection[Handler[Any, S, ..., object]],
        message: HandleCall,
    ) -> None:
        dispatched.append(message.payload)

    bus = DirectBus(dispatchers=[Dispatch(PubSub, record)])
    handler = Mock()
    bus.handle(_task_created, handler)

    # Act
    bus.emit(_task_created, _TaskCreated(1))

    # Assert
    assert dispatched == [_TaskCreated(1)]
    handler.assert_not_called()


def test_request_subclass_dispatched_as_request(bus: DirectBus):
    """
    A subclass of a supported pattern should be dispatched as that pattern.

    Given: A subclass of Request with no dispatcher of its own, and a responder for it
    When: An event of the subclass is emitted
    Then: The responder's reply is returned, as for a Request
    """
    # Arrange
    command = _Command(_BookQuery, reply=_BookResult)
    reply = _BookResult("Dune")
    bus.handle(command, Mock(return_value=reply))

    # Act
    result = bus.emit(command, _BookQuery("dune"))

    # Assert
    assert result is reply


def test_unsupported_pattern_refused_at_handle(bus: DirectBus):
    """
    Registering a handler for an unsupported pattern should fail immediately.

    Given: A bus with no dispatcher for a custom pattern
    When: A handler is registered for an event of that pattern
    Then: A TypeError names the bus and the pattern, and nothing is registered
    """
    # Act / Assert
    with pytest.raises(
        TypeError, match="DirectBus doesn't support _Gather events: register one with dispatchers="
    ):
        bus.handle(_quotes, lambda query: 1)
    assert tuple(bus.handlers(_quotes)) == ()


def test_unsupported_pattern_refused_at_bind(bus: DirectBus):
    """
    Binding an unsupported pattern should fail before anything emits it.

    Given: A bus with no dispatcher for a custom pattern
    When: An event of that pattern is bound
    Then: A TypeError names the bus and the pattern
    """
    # Act / Assert
    with pytest.raises(
        TypeError, match="DirectBus doesn't support _Gather events: register one with dispatchers="
    ):
        bus.bind(_quotes, factory=_BookQuery)


def test_unsupported_pattern_refused_at_emit(bus: DirectBus):
    """
    Emitting an unsupported pattern directly should fail.

    Given: A bus with no dispatcher for a custom pattern
    When: An event of that pattern is emitted without being registered or bound
    Then: A TypeError names the pattern
    """
    # Act / Assert
    with pytest.raises(TypeError, match="doesn't support _Gather events"):
        bus.emit(_quotes, _BookQuery("dune"))


# endregion


# region: Hooks


def _log_hooks(log: list[str], label: str) -> Hooks[Any, Any]:
    """Return hooks logging, under a label, the payload they see and the reply or error."""

    def before(event: Any, payload: Any) -> None:
        log.append(f"{label} before {type(payload).__name__}")

    def success(event: Any, payload: Any, reply: Any) -> None:
        log.append(f"{label} success {reply!r}")

    def failure(event: Any, payload: Any, error: Exception) -> None:
        log.append(f"{label} failure {error}")

    return Hooks(before=(before,), success=(success,), failure=(failure,))


def test_publish_hooks_see_request_reply(bus: DirectBus):
    """
    Hooks passed to bind should run around each emit and see the responder's reply.

    Given: A request event bound with hooks, and a responder
    When: The bound callable is called
    Then: The hooks run before and after, and success sees the reply
    """
    # Arrange
    log: list[str] = []
    find_book = Request(_BookQuery, reply=str)
    bus.handle(find_book, lambda query: query.query.title())
    find = bus.bind(find_book, factory=_BookQuery, hooks=_log_hooks(log, "publish"))

    # Act
    reply = find(query="dune")

    # Assert
    assert reply == "Dune"
    assert log == ["publish before _BookQuery", "publish success 'Dune'"]


def test_emit_and_handle_hooks_on_pubsub(bus: DirectBus):
    """
    Emit hooks should run once around a pub/sub emit, and handle hooks around their handler.

    Given: A pub/sub event with two handlers, only one registered with hooks
    When: The event is emitted with hooks
    Then: The emit hooks run around the whole emit; the handler's hooks run around that
        handler only, seeing its return of None
    """
    # Arrange
    log: list[str] = []
    bus.handle(_task_created, lambda task: None, hooks=_log_hooks(log, "handle"))
    bus.handle(_task_created, lambda task: None)

    # Act
    bus.emit(_task_created, _TaskCreated(4), hooks=_log_hooks(log, "publish"))

    # Assert
    assert log == [
        "publish before _TaskCreated",
        "handle before _TaskCreated",
        "handle success None",
        "publish success None",
    ]


def test_handle_hooks_see_responder_failure(bus: DirectBus):
    """
    Hooks passed to handle should see a responder's failure, which still propagates.

    Given: A request event whose responder raises, registered with hooks
    When: The event is emitted
    Then: The failure hook sees the error, and the error propagates
    """
    # Arrange
    log: list[str] = []

    def missing(_: _BookQuery) -> _BookResult:
        raise _NoSuchBook()

    bus.handle(_find_book, missing, hooks=_log_hooks(log, "handle"))

    # Act
    with pytest.raises(LookupError, match="no such book"):
        bus.emit(_find_book, _BookQuery("dune"))

    # Assert
    assert log == ["handle before _BookQuery", "handle failure no such book"]


def test_signal_event_hooks_receive_no_payload(bus: DirectBus):
    """
    A payload-less event's hooks should receive a NoPayload instance, matching its type.

    Given: A payload-less request bound with hooks, and a responder registered with hooks
    When: The bound callable is called
    Then: Both hooks see a NoPayload payload, and the responder is called with no arguments
    """
    # Arrange
    payloads: list[object] = []

    def record(event: Any, payload: NoPayload) -> None:
        payloads.append(payload)

    bus.handle(_ping, lambda: "pong", hooks=Hooks(before=(record,)))

    # Act
    reply = bus.bind(_ping, hooks=Hooks(before=(record,)))()

    # Assert
    assert reply == "pong"
    assert len(payloads) == 2
    assert all(isinstance(payload, NoPayload) for payload in payloads)


def test_hooks_run_inside_envelope(bus_with_envelope: DirectBus):
    """
    Emit and handle hooks should run inside the emission's envelope.

    Given: A bus with envelopes, and a handler registered with hooks
    When: An event is emitted with hooks
    Then: Both hooks see the same envelope as the handler
    """
    # Arrange
    seen: list[Envelope | None] = []

    def record(event: Any, payload: Any) -> None:
        seen.append(Envelope.current())

    bus_with_envelope.handle(
        _task_created, lambda task: seen.append(Envelope.current()), hooks=Hooks(before=(record,))
    )

    # Act
    bus_with_envelope.emit(_task_created, _TaskCreated(1), hooks=Hooks(before=(record,)))

    # Assert
    assert len(seen) == 3
    assert seen[0] is not None
    assert seen[0] is seen[1] is seen[2]


async def _async_before(event: Any, payload: Any) -> None:
    """Do nothing, asynchronously: a hook DirectBus can't run."""


def test_async_handle_hooks_refused_at_handle(bus: DirectBus):
    """
    Registering a handler with async hooks should fail immediately.

    Given: Hooks including an async hook
    When: A handler is registered with them
    Then: A TypeError names the event, and nothing is registered
    """
    # Act / Assert
    with pytest.raises(TypeError, match="DirectBus runs hooks for '_TaskCreated' synchronously"):
        bus.handle(_task_created, lambda task: None, hooks=Hooks(before=(_async_before,)))
    assert tuple(bus.handlers(_task_created)) == ()


def test_async_publish_hooks_refused_at_bind(bus: DirectBus):
    """
    Binding with async hooks should fail before anything emits.

    Given: Hooks including an async hook
    When: An event is bound with them
    Then: A TypeError names the event
    """
    # Act / Assert
    with pytest.raises(TypeError, match="'_TaskCreated' is bound to a sync emitter"):
        bus.bind(_task_created, factory=_TaskCreated, hooks=Hooks(before=(_async_before,)))


def test_async_publish_hooks_refused_at_emit(bus: DirectBus):
    """
    Emitting with async hooks should fail.

    Given: Hooks including an async hook
    When: An event is emitted with them
    Then: A TypeError names the event, before any hook or handler runs
    """
    # Act / Assert
    with pytest.raises(TypeError, match="DirectBus runs hooks for '_TaskCreated' synchronously"):
        bus.emit(_task_created, _TaskCreated(1), hooks=Hooks(before=(_async_before,)))


def test_observing_hook_returning_awaitable_is_logged(
    bus: DirectBus, caplog: pytest.LogCaptureFixture
):
    """
    A success hook returning an awaitable should be logged, not break the call.

    Given: A success hook that returns a coroutine without being detected as async, and a
        complete hook recording that it ran
    When: An event is emitted with them
    Then: The reply is returned, the complete hook runs, and the hook's error is logged
    """
    # Arrange
    completed: list[BaseException | None] = []

    async def work() -> None: ...

    def returns_coroutine(event: Any, payload: Any, reply: Any) -> object:
        return work()

    def record(event: Any, payload: Any, error: BaseException | None) -> None:
        completed.append(error)

    bus.handle(_find_book, lambda query: _BookResult(query.query))
    hooks: Hooks[_BookQuery, _BookResult] = Hooks(
        success=(returns_coroutine,),  # pyright: ignore[reportArgumentType]
        complete=(record,),
    )

    # Act
    reply = bus.emit(_find_book, _BookQuery("dune"), hooks=hooks)

    # Assert
    assert reply.title == "dune"
    assert completed == [None]
    assert "returned an awaitable" in caplog.text


# endregion


# region: Middleware


def _labelled(log: list[str], label: str) -> Any:
    """Return middleware logging under a label before and after the rest of the chain."""

    def labelled(call: PublishCall | HandleCall, next: Callable[[Any], Any]) -> Any:
        log.append(f"{label} in")
        reply = next(call)
        log.append(f"{label} out")
        return reply

    return labelled


def _labelled_hooks(log: list[str], label: str) -> Hooks[Any, Any]:
    """Return hooks logging under a label before and after the call."""

    def before(event: Any, payload: Any) -> None:
        log.append(f"{label} before")

    def complete(event: Any, payload: Any, error: BaseException | None) -> None:
        log.append(f"{label} complete")

    return Hooks(before=(before,), complete=(complete,))


def test_middleware_wraps_hooks_and_handlers():
    """
    Publish middleware should wrap each emit, and handle middleware each handler, outside hooks.

    Given: A bus with publish and handle middleware, and two handlers, one with hooks
    When: A pub/sub event is emitted with hooks
    Then: Publish middleware wraps the emit's hooks once; handle middleware wraps each
        handler, outside that handler's hooks
    """
    # Arrange
    log: list[str] = []
    bus = DirectBus(
        middleware=Middleware(
            publish=(_labelled(log, "publish mw"),), handle=(_labelled(log, "handle mw"),)
        )
    )
    bus.handle(_task_created, lambda task: log.append("handler"), hooks=_labelled_hooks(log, "h"))

    # Act
    bus.emit(_task_created, _TaskCreated(1), hooks=_labelled_hooks(log, "p"))

    # Assert
    assert log == [
        "publish mw in",
        "p before",
        "handle mw in",
        "h before",
        "handler",
        "h complete",
        "handle mw out",
        "p complete",
        "publish mw out",
    ]


def test_handle_middleware_sees_event_and_reply():
    """
    Handle middleware should see the event, the payload and the responder's reply.

    Given: A bus with handle middleware recording what it sees, and a responder
    When: A request is emitted
    Then: The middleware sees the event, payload and reply, and the reply is returned
    """
    # Arrange
    seen: list[object] = []

    def record(call: HandleCall, next: Callable[[HandleCall], Any]) -> Any:
        reply = next(call)
        seen.extend((call.event, call.payload.query, reply))
        return reply

    bus = DirectBus(middleware=Middleware(handle=(record,)))
    bus.handle(_find_book, lambda query: _BookResult(query.query))

    # Act
    reply = bus.emit(_find_book, _BookQuery("dune"))

    # Assert
    assert reply.title == "dune"
    assert seen == [_find_book, "dune", reply]


def test_publish_middleware_inside_envelope():
    """
    Publish middleware should run inside the emission's envelope.

    Given: A bus with envelopes and publish middleware recording the current envelope
    When: An event is emitted
    Then: The middleware sees the same envelope as the handler
    """
    # Arrange
    seen: list[Envelope | None] = []

    def record(call: PublishCall, next: Callable[[PublishCall], Any]) -> Any:
        seen.append(Envelope.current())
        return next(call)

    bus = DirectBus(envelope_factory=EnvelopeFactory(), middleware=Middleware(publish=(record,)))
    bus.handle(_task_created, lambda task: seen.append(Envelope.current()))

    # Act
    bus.emit(_task_created, _TaskCreated(1))

    # Assert
    assert seen[0] is not None
    assert seen == [seen[0], seen[0]]


def test_handle_middleware_raising_refuses_handler():
    """
    Handle middleware raising before next should refuse the handler call.

    Given: A bus whose handle middleware raises before calling next, and a responder
    When: A request is emitted
    Then: The middleware's error is raised, and the responder doesn't run
    """
    # Arrange
    calls: list[str] = []

    def refuse(call: HandleCall, next: Callable[[HandleCall], Any]) -> Any:
        raise _RateLimited()

    def respond(query: _BookQuery) -> _BookResult:
        calls.append("responder")
        return _BookResult(query.query)

    bus = DirectBus(middleware=Middleware(handle=(refuse,)))
    bus.handle(_find_book, respond)

    # Act / Assert
    with pytest.raises(PermissionError, match="rate limited"):
        bus.emit(_find_book, _BookQuery("dune"))
    assert calls == []


def test_async_middleware_refused():
    """
    DirectBus should refuse an async def middleware when it's built.

    Given: Publish middleware that's an async def
    When: A DirectBus is built with it
    Then: MiddlewareKindError keeps the middleware and says it must be a sync function
        returning a value
    """

    # Arrange
    async def trace(call: PublishCall, next: Callable[[PublishCall], Any]) -> Any:
        return await next(call)

    # Act / Assert
    with pytest.raises(MiddlewareKindError) as caught:
        DirectBus(middleware=Middleware(publish=(trace,)))

    assert caught.value.middleware is trace
    assert (
        str(caught.value) == f"middleware must be a sync function returning a value, not {trace!r}"
    )


def test_unsupported_pattern_fails_before_middleware():
    """
    Emitting an unsupported pattern directly should fail before any middleware runs.

    Given: A bus with publish middleware recording each emit, and no dispatcher for a pattern
    When: An event of that pattern is emitted directly
    Then: TypeError is raised, and the middleware never ran
    """
    # Arrange
    log: list[str] = []
    bus = DirectBus(middleware=Middleware(publish=(_labelled(log, "mw"),)))

    # Act / Assert
    with pytest.raises(TypeError, match="doesn't support _Gather events"):
        bus.emit(_quotes, _BookQuery("dune"))
    assert log == []


def test_kept_call_does_not_keep_bus_alive():
    """
    A call a middleware keeps shouldn't keep the bus alive.

    Given: A bus whose publish middleware keeps every call, and a responder
    When: A request is emitted, and the bus is dropped
    Then: The bus is collected, though the call is still kept
    """
    # Arrange
    kept: list[PublishCall] = []

    def keep(call: PublishCall, next: Callable[[PublishCall], Any]) -> Any:
        kept.append(call)
        return next(call)

    bus = DirectBus(middleware=Middleware(publish=(keep,)))
    bus.handle(_find_book, lambda query: _BookResult(query.query))
    bus.emit(_find_book, _BookQuery("dune"))
    collected = weakref.ref(bus)

    # Act
    del bus
    gc.collect()

    # Assert
    assert len(kept) == 1
    assert collected() is None


def _tag_tenant(call: PublishCall, next: Callable[[PublishCall], Any]) -> Any:
    """Publish middleware adding the tenant header."""
    return next(call.with_headers({"x-tenant": "acme"}))


def _recording_headers(seen: list[object]) -> Any:
    """Return handle middleware recording the event's name and the headers it reads."""

    def record(call: HandleCall, next: Callable[[HandleCall], Any]) -> Any:
        seen.append((call.event.name, dict(call.headers)))
        reply = next(call)
        seen.append((call.event.name, dict(call.headers)))
        return reply

    return record


def test_header_value_reaches_handle_middleware_as_set():
    """
    A header's value should reach handle middleware as publish middleware set it.

    Given: A bus whose publish middleware adds a number as a header's value, and handle
           middleware recording it
    When: An event is emitted
    Then: The handle middleware read the number itself
    """
    # Arrange
    seen: list[object] = []

    def prioritize(call: PublishCall, next: Callable[[PublishCall], Any]) -> Any:
        return next(call.with_headers({"x-priority": 3}))

    def record(call: HandleCall, next: Callable[[HandleCall], Any]) -> Any:
        seen.append(call.headers["x-priority"])
        return next(call)

    bus = DirectBus(middleware=Middleware(publish=(prioritize,), handle=(record,)))
    bus.handle(_task_created, lambda task: None)

    # Act
    bus.emit(_task_created, _TaskCreated(1))

    # Assert
    assert seen == [3]


def test_handle_middleware_reads_publish_headers():
    """
    Handle middleware should read the headers publish middleware added, without changing them.

    Given: A bus whose publish middleware adds a tenant header, and handle middleware that
        records the headers, then tries to set one
    When: An event is emitted
    Then: The handle middleware read the tenant header, and setting one raised TypeError
    """
    # Arrange
    seen: list[object] = []

    def record(call: HandleCall, next: Callable[[HandleCall], Any]) -> Any:
        seen.append(dict(call.headers))
        try:
            cast(Any, call.headers)["x-tenant"] = "other"
        except TypeError:
            seen.append("read-only")
        return next(call)

    bus = DirectBus(middleware=Middleware(publish=(_tag_tenant,), handle=(record,)))
    bus.handle(_task_created, lambda task: None)

    # Act
    bus.emit(_task_created, _TaskCreated(1))

    # Assert
    assert seen == [{"x-tenant": "acme"}, "read-only"]


def test_nested_emit_has_own_headers():
    """
    A handler's own emit should be handled with its own headers, then the outer ones restored.

    Given: A bus whose publish middleware tags each emit with its event's name, handle
        middleware recording the headers before and after the handler, and a handler
        emitting a request
    When: The outer event is emitted
    Then: Each handler's middleware read its own event's tag, the outer one on both sides
    """
    # Arrange
    seen: list[object] = []

    def tag(call: PublishCall, next: Callable[[PublishCall], Any]) -> Any:
        return next(call.with_headers({"x-event": call.event.name}))

    bus = DirectBus(middleware=Middleware(publish=(tag,), handle=(_recording_headers(seen),)))
    bus.handle(_find_book, lambda query: _BookResult(query.query))

    def ask(_: _TaskCreated) -> None:
        bus.emit(_find_book, _BookQuery("dune"))

    bus.handle(_task_created, ask)

    # Act
    bus.emit(_task_created, _TaskCreated(1))

    # Assert
    outer = ("_TaskCreated", {"x-event": "_TaskCreated"})
    inner = ("_BookQuery", {"x-event": "_BookQuery"})
    assert seen == [outer, inner, inner, outer]


@pytest.mark.parametrize("name", ["x-correlation-id", "X-Message-Id"])
def test_reserved_header_refuses_emit(name: str):
    """
    Publish middleware adding an envelope header should refuse the emit on a bus with one.

    Given: A bus with an envelope whose publish middleware adds an envelope header, in any
        case, and a handler
    When: An event is emitted
    Then: ValueError names the header, and the handler doesn't run
    """
    # Arrange
    ran: list[str] = []

    def forge(call: PublishCall, next: Callable[[PublishCall], Any]) -> Any:
        return next(call.with_headers({name: "forged"}))

    bus = DirectBus(envelope_factory=EnvelopeFactory(), middleware=Middleware(publish=(forge,)))
    bus.handle(_task_created, lambda task: ran.append("handler"))

    # Act / Assert
    with pytest.raises(ValueError, match=f"'{name}' is a header the bus sets itself"):
        bus.emit(_task_created, _TaskCreated(1))
    assert ran == []


def test_bus_without_envelope_reserves_no_envelope_names():
    """
    A bus that opens no envelope should accept a header named like the envelope's.

    Given: A bus without an envelope whose publish middleware adds x-message-id, and handle
        middleware recording the headers
    When: An event is emitted
    Then: The handler runs, and handle middleware sees the header
    """
    # Arrange
    seen: list[dict[str, object]] = []

    def add(call: PublishCall, next: Callable[[PublishCall], Any]) -> Any:
        return next(call.with_headers({"x-message-id": "mine"}))

    def record(call: HandleCall, next: Callable[[HandleCall], Any]) -> Any:
        seen.append(dict(call.headers))
        return next(call)

    bus = DirectBus(middleware=Middleware(publish=(add,), handle=(record,)))
    bus.handle(_task_created, lambda task: None)

    # Act
    bus.emit(_task_created, _TaskCreated(1))

    # Assert
    assert seen == [{"x-message-id": "mine"}]


@pytest.mark.parametrize(
    ("name", "refused"), [("acme-msg", True), ("x-message-id", False)], ids=["custom", "default"]
)
def test_custom_envelope_names_are_the_ones_reserved(name: str, refused: bool):
    """
    A bus given custom envelope header names should refuse those, not the defaults.

    Given: A bus with envelope headers named acme-*, whose publish middleware adds a header
    When: It adds acme-msg, or the default x-message-id, and an event is emitted
    Then: acme-msg is refused with ValueError; x-message-id reaches the handler
    """
    # Arrange
    ran: list[str] = []

    def add(call: PublishCall, next: Callable[[PublishCall], Any]) -> Any:
        return next(call.with_headers({name: "forged"}))

    headers = EnvelopeHeaders("acme-msg", "acme-corr", "acme-cause", "acme-at")
    bus = DirectBus(
        envelope_factory=EnvelopeFactory(headers=headers), middleware=Middleware(publish=(add,))
    )
    bus.handle(_task_created, lambda task: ran.append("handler"))

    # Act / Assert
    if refused:
        with pytest.raises(ValueError, match=f"'{name}' is a header the bus sets itself"):
            bus.emit(_task_created, _TaskCreated(1))
        assert ran == []
    else:
        bus.emit(_task_created, _TaskCreated(1))
        assert ran == ["handler"]


def test_handle_middleware_without_publish_middleware_sees_no_headers():
    """
    Handle middleware on a bus without publish middleware should see no headers.

    Given: A bus with only handle middleware recording the headers, and an outer bus whose
           publish middleware adds a header
    When: The outer bus's handler, handling a message with that header, emits on the first bus
    Then: The middleware saw no headers, not the enclosing message's
    """
    # Arrange
    seen: list[object] = []
    bus = DirectBus(middleware=Middleware(handle=(_recording_headers(seen),)))
    bus.handle(_task_created, lambda task: None)

    def tenant(call: PublishCall, next: Callable[[PublishCall], Any]) -> Any:
        return next(call.with_headers({"x-tenant": "acme"}))

    outer = DirectBus(middleware=Middleware(publish=(tenant,)))
    outer.handle(_task_created, lambda task: bus.emit(_task_created, task))

    # Act
    outer.emit(_task_created, _TaskCreated(1))

    # Assert
    assert seen == [("_TaskCreated", {}), ("_TaskCreated", {})]


# endregion


class _Ids:
    """An id source handing out UUID(int=1), UUID(int=2), and so on, in order."""

    def __init__(self) -> None:
        self.made: list[UUID] = []

    def __call__(self) -> UUID:
        made = UUID(int=len(self.made) + 1)
        self.made.append(made)
        return made


def test_envelope_ids_come_from_bus_source():
    """
    An enveloped bus should draw each emission's envelope ids from its id source.

    Given: A bus with envelopes and a counting id source, and a handler that emits again
    When: An event is emitted
    Then: The root takes the source's first two ids, and the nested emit's child its third
    """
    # Arrange
    bus = DirectBus(envelope_factory=EnvelopeFactory(new_id=_Ids()))
    seen: list[Envelope] = []
    inner = PubSub(name="inner")

    @bus.handle(_task_created)
    def outer(_: _TaskCreated) -> None:
        seen.append(cast(Envelope, Envelope.current()))
        bus.emit(inner, NoPayload())

    bus.handle(inner, lambda: seen.append(cast(Envelope, Envelope.current())))

    # Act
    bus.emit(_task_created, _TaskCreated(1))

    # Assert
    root, child = seen
    assert (root.message_id, root.correlation_id) == (UUID(int=1), UUID(int=2))
    assert child.message_id == UUID(int=3)
    assert child.causation_id == root.message_id


_marker: ContextVar[str] = ContextVar("_marker", default="unset")


def test_handler_context_changes_stay_with_handler(bus: DirectBus):
    """
    Context variables a handler sets should reach neither the other handlers nor the emitter.

    Given: Two handlers that each read a context variable, then set it
    When: An event is emitted
    Then: Each handler read the unset value, whatever order they ran in, and the emitter
        still reads the unset value
    """
    # Arrange
    seen: list[str] = []

    def handler() -> Callable[[_TaskCreated], None]:
        def handle(task: _TaskCreated) -> None:
            seen.append(_marker.get())
            _marker.set(f"handler {len(seen)}")

        return handle

    bus.handle(_task_created, handler())
    bus.handle(_task_created, handler())

    # Act
    bus.emit(_task_created, _TaskCreated(1))

    # Assert
    assert seen == ["unset", "unset"]
    assert _marker.get() == "unset"


def test_handlers_see_emitter_context(bus: DirectBus):
    """
    Each handler should see the context variables the emitter set.

    Given: An emitter that has set a context variable, and two handlers reading it
    When: An event is emitted
    Then: Both handlers read the emitter's value
    """
    # Arrange
    seen: list[str] = []
    bus.handle(_task_created, lambda task: seen.append(_marker.get()))
    bus.handle(_task_created, lambda task: seen.append(_marker.get()))
    token = _marker.set("emitter")

    # Act
    try:
        bus.emit(_task_created, _TaskCreated(1))
    finally:
        _marker.reset(token)

    # Assert
    assert seen == ["emitter", "emitter"]


# region: Emitter


def test_emitter_binds_as_bind_does(bus: DirectBus):
    """
    The bus's emitter, bound with bind, should give what the bus's bind does.

    Given: A request with a responder
    When: The bus's emitter is bound with a factory, and so is the bus's bind
    Then: Both reach the responder with the built payload and return its reply
    """
    # Arrange
    bus.handle(_find_book, lambda query: _BookResult(query.query.title()))

    # Act
    through_emitter = bind(_find_book, bus.emitter(_find_book), factory=_BookQuery)
    through_bind = bus.bind(_find_book, factory=_BookQuery)

    # Assert
    assert through_emitter(query="dune").title == "Dune"
    assert through_bind(query="dune").title == "Dune"


def test_emitter_refuses_unsupported_pattern(bus: DirectBus):
    """
    The emitter of an event the bus can't dispatch should be refused.

    Given: An event of a pattern the bus has no dispatcher for
    When: Its emitter is asked for
    Then: A TypeError names the bus and the pattern
    """
    # Act / Assert
    with pytest.raises(TypeError, match="DirectBus doesn't support _Gather events"):
        bus.emitter(_quotes)


def test_emitter_bound_with_async_hooks_is_refused(bus: DirectBus):
    """
    A sync bus's emitter bound with async hooks should be refused when it's bound.

    Given: Hooks including an async hook
    When: The bus's emitter is bound with them
    Then: A TypeError names the event
    """
    # Arrange
    hooks: Hooks[Any, Any] = Hooks(before=(_async_before,))

    # Act / Assert
    with pytest.raises(TypeError, match="'_TaskCreated' is bound to a sync emitter"):
        bind(_task_created, bus.emitter(_task_created), hooks=hooks)


def test_emitter_called_with_async_hooks_is_refused(bus: DirectBus):
    """
    A sync bus's emitter called with async hooks should refuse them.

    Given: A handler, and hooks including an async hook
    When: The emitter is called with them
    Then: A TypeError names the event, and the handler doesn't run
    """
    # Arrange
    ran: list[_TaskCreated] = []
    bus.handle(_task_created, ran.append)
    hooks: Hooks[Any, Any] = Hooks(before=(_async_before,))
    emitter = bus.emitter(_task_created)

    # Act / Assert
    with pytest.raises(TypeError, match="DirectBus runs hooks for '_TaskCreated' synchronously"):
        emitter.call(_task_created, _TaskCreated(1), hooks=hooks)
    assert ran == []


# endregion
