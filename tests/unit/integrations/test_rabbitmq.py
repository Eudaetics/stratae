"""
Unit tests for the RabbitMQ publish adapter.

This test suite verifies the following behaviors:

RabbitMQConfig:
- The exchange and routing_key are stored on initialization.
- The exchange_type is stored on initialization, defaulting to None.
- It's an immutable value: assignment is refused, and configs with the same fields are equal.
- An outbox accepts equal but distinct configs bound to the same route.

RabbitMQPublisher:
- Constructing a publisher without a serializer is a type error and raises TypeError.
- Entering the context opens the connection and allocates a channel.
- Exiting the context closes the connection.
- Exiting without a connection closes nothing.
- Entering the context while already connected raises AlreadyConnectedError.
- A failed close on exit still leaves the publisher disconnected.
- emit raises NotConnectedError before the context is entered.
- emit publishes the serialized payload to the configured exchange
  and routing key.
- emit uses the route's serializer when its config has one.
- The outbox encodes a record with its RabbitMQ config's serializer, if it has one.
- emit refuses an event with no route, and publishes nothing.
- An event keeps one route: routing or binding it again to an equal config is accepted, and to
  a different config raises ValueError.
- emitter routes the event, and bound with bind publishes as bind does; it refuses a
  different config with ValueError.
- A bound emit publishes on the route its emitter holds, without looking its event up.
- A config whose routing key is a function addresses each payload, gives a message's config
  with its key, has its exchange as its destination, and is Addressed.
- A routing-key function publishes each message with its own key, and publish middleware sees
  that message's concrete config.
- An Encoded payload is published as its bytes, at its address if it has one, on either kind
  of route; on a routing-key function route, one without an address raises ValueError and
  isn't published.
- An emitter's call with an Encoded payload without an address, on a routing-key function
  route, raises ValueError when called; a callable bound with it raises it when awaited.
- The outbox stores a record's routing key as its address, and the relay publishes it there.
- Awaiting a factory-bound callable produced by bind constructs and publishes the payload.
- emit declares an exchange_type-carrying config's exchange once, before
  its first publish.
- emit declares no exchange for configs without an exchange_type.
- emit publishes the config's AMQP properties with each message, without
  mutating the config's properties object.
- emit stamps envelope ids onto every message as x- headers and native
  fields, chaining a child of the active envelope scope.
- emit raises TypeError for a request/reply event, naming the publisher, pattern and reason.
- route and bind raise TypeError for a request/reply event.
- emit publishes an empty body for a schema-less event.
- emit runs the hooks passed to it around the publish, with a reply of None.
- A failed publish reaches the failure hook, and still propagates.
- Publish hooks run inside the message's envelope, seeing the ids it's sent with.
- Publish middleware runs around the publish and its hooks, inside the message's envelope.
- Publish middleware sees where the emit is published, a RabbitMQPublish, as call.config.
- A publish middleware that isn't an async def is refused when the publisher is built;
  handle middleware isn't checked, so one Middleware can be shared with a consumer.
- emit given an envelope sends its ids and timestamp unchanged, as x- headers and native
  fields, instead of a child of the active envelope.
- Emitting twice with one envelope sends the same message id both times.
- Publish middleware and hooks see the given envelope.
- Headers publish middleware adds are sent with the config's and the envelope's; without
  middleware, a message carries the envelope's headers alone.
- emit given headers sends them, and publish middleware sees them and can add to them.
- A reserved header, added by middleware or given to emit, raises ValueError, and nothing is
  published: the envelope's, the attempts header and the failure header.
- An outbox route relayed to a RabbitMQ config refuses the attempts and failure headers when
  it writes, and keeps nothing.
- Header values AMQP carries, such as numbers, booleans and timestamps, are sent as they are;
  a value it can't carry raises TypeError naming the header, and nothing is published.
- A topology config without a named queue is refused when the publisher is built.
- Entering the context declares each topology config's queue, failure queues, exchange and
  bindings, as a consumer would.
- A failed topology declaration closes the connection and leaves the publisher disconnected.
- A publisher without topology declares no queues on entering.
- RabbitMQConfig doesn't require routing unless mandatory is set.
- The publisher opens its channel with publisher confirms and raising returns.
- emit publishes with the config's mandatory flag.
- A returned mandatory message raises UnroutableError naming its exchange and routing key.
- emit doesn't return until the broker's confirm arrives.

Connection health and reconnecting:
- Publishers reconnect after 0.5 s, doubling up to 30 s, without end, by default.
- A publisher whose reconnect backoff runs out logs that it gave up, and stays closed.
- The publisher reports closed before entering and after exiting, and connected inside.
- When the channel closes unexpectedly, the publisher reports reconnecting, emit raises
  NotConnectedError at once, and after reconnecting it's connected, has declared its topology
  again, and publishes on the new channel.
- A failed reconnect attempt is logged and retried.
- Exiting while reconnecting stops trying and leaves the publisher closed.
- With reconnecting turned off, a lost channel leaves the publisher closed, and emit raises
  NotConnectedError.
- Closing the publisher on purpose doesn't start reconnecting.
"""

import asyncio
import dataclasses
import inspect
import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, assert_type
from unittest.mock import AsyncMock, call
from uuid import UUID

import pytest
from aiormq.exceptions import PublishError
from pamqp.commands import Basic
from pytest_mock import MockerFixture

from stratae.backoff import Delays, Exponential, Limited
from stratae.events import (
    Addressed,
    AsyncPubSubProducer,
    Encoded,
    Envelope,
    EnvelopeFactory,
    Hooks,
    Middleware,
    NoPayload,
    Producer,
    PublishCall,
    PubSub,
    PubSubProducer,
    Request,
    bind,
)
from stratae.events.envelope import EnvelopeHeaders
from stratae.events.exceptions import AlreadyConnectedError, NotConnectedError, UnroutableError
from stratae.events.outbox import InMemoryOutboxStore, OutboxConfig, OutboxProducer, OutboxRelay
from stratae.events.routes import Routes
from stratae.integrations.rabbitmq import (
    ConnectionState,
    RabbitMQConfig,
    RabbitMQConsumeConfig,
    RabbitMQFailurePolicy,
    RabbitMQPublish,
    RabbitMQPublisher,
)
from stratae.middleware import MiddlewareKindError

_HEADERS = EnvelopeHeaders()
_ENVELOPES = EnvelopeFactory()
"""The default names an envelope travels under."""

_URL = "amqp://guest:guest@localhost/"


class _OrderPlaced:
    def __init__(self, order_id: int) -> None:
        self.order_id = order_id


def _encode(payload: object) -> bytes:
    """Serialize a test payload's attributes as JSON."""
    return json.dumps(vars(payload)).encode()


_order_placed = PubSub(_OrderPlaced)
_config = RabbitMQConfig("events", "order.placed")


@pytest.fixture
def connection(channel: AsyncMock) -> AsyncMock:
    """Return a mock AMQP connection that allocates the mock channel."""
    connection = AsyncMock()
    connection.channel.return_value = channel
    return connection


@pytest.fixture
def connect_mock(mocker: MockerFixture, connection: AsyncMock) -> AsyncMock:
    """Patch aiormq's connect in the adapter module and return the mock."""
    mock = AsyncMock(return_value=connection)
    mocker.patch("stratae.integrations.rabbitmq._link.connect", mock)
    return mock


@pytest.fixture
def publisher(connect_mock: AsyncMock) -> RabbitMQPublisher:
    """Return a RabbitMQPublisher wired to the mocked connection."""
    return RabbitMQPublisher(_URL, serializer=_encode)


def test_config_stores_exchange_and_routing_key():
    """
    RabbitMQConfig should store its routing fields.

    Given: An exchange and a routing key
    When: A RabbitMQConfig is created
    Then: Both fields should be stored as attributes
    """
    config = RabbitMQConfig("events", "order.placed")

    assert config.exchange == "events"
    assert config.routing_key == "order.placed"


def test_config_is_an_immutable_value():
    """
    RabbitMQConfig should be an immutable value.

    Given: Two configs built from the same fields, and one with another routing key
    When: They're compared, and a field is assigned
    Then: The first two are equal, the third isn't, and assignment raises
    """
    config = RabbitMQConfig("events", "order.placed", mandatory=True)

    assert config == RabbitMQConfig("events", "order.placed", mandatory=True)
    assert config != RabbitMQConfig("events", "order.shipped", mandatory=True)
    with pytest.raises(dataclasses.FrozenInstanceError):
        config.routing_key = "order.shipped"  # pyright: ignore[reportAttributeAccessIssue]


def test_outbox_accepts_equal_configs_on_one_route():
    """
    An outbox should accept an equal RabbitMQ config, built separately, on a bound route.

    Given: An outbox route bound to an event with a RabbitMQ config
    When: The same event binds the route again with an equal config, then a different one
    Then: The equal config is accepted, and the different one raises ValueError
    """
    outbox = OutboxProducer[RabbitMQConfig](InMemoryOutboxStore(), serializer=lambda payload: b"")
    outbox.bind(_order_placed, config=OutboxConfig(RabbitMQConfig("events", "order.placed")))

    outbox.bind(_order_placed, config=OutboxConfig(RabbitMQConfig("events", "order.placed")))
    with pytest.raises(ValueError, match="already routed"):
        outbox.bind(_order_placed, config=OutboxConfig(RabbitMQConfig("events", "other")))


def test_config_stores_exchange_type():
    """
    RabbitMQConfig should store its exchange type.

    Given: An exchange type
    When: A RabbitMQConfig is created with and without one
    Then: The exchange type should be stored, defaulting to None
    """
    declared = RabbitMQConfig("events", "order.placed", exchange_type="fanout")
    plain = RabbitMQConfig("events", "order.placed")

    assert declared.exchange_type == "fanout"
    assert plain.exchange_type is None


async def test_context_opens_connection_and_channel(
    publisher: RabbitMQPublisher, connect_mock: AsyncMock, connection: AsyncMock
):
    """
    Entering the context should connect and allocate a channel.

    Given: A publisher with a mocked connection
    When: The async context is entered
    Then: connect should be awaited with the URL and a channel allocated
    """
    # Act
    async with publisher as entered:
        pass

    # Assert
    assert entered is publisher
    connect_mock.assert_awaited_once_with(_URL)
    connection.channel.assert_awaited_once()


async def test_context_closes_connection_on_exit(
    publisher: RabbitMQPublisher, connection: AsyncMock
):
    """
    Exiting the context should close the connection.

    Given: A publisher whose context has been entered
    When: The context exits
    Then: The connection should be closed
    """
    # Act
    async with publisher:
        pass

    # Assert
    connection.close.assert_awaited_once()


async def test_exit_without_connection_is_noop(
    publisher: RabbitMQPublisher, connect_mock: AsyncMock, connection: AsyncMock
):
    """
    Exiting a publisher that never connected should close nothing.

    Given: A publisher whose context was never entered
    When: The context exits
    Then: No connection should be opened or closed
    """
    # Act
    await publisher.__aexit__(None, None, None)

    # Assert
    connect_mock.assert_not_awaited()
    connection.close.assert_not_awaited()


async def test_context_reentered_while_connected_raises(
    publisher: RabbitMQPublisher, connect_mock: AsyncMock
):
    """
    Entering the context again while connected should raise instead of orphaning the connection.

    Given: A publisher whose context has been entered
    When: The context is entered again
    Then: AlreadyConnectedError should be raised without opening a second connection
    """
    # Act & Assert
    async with publisher:
        with pytest.raises(AlreadyConnectedError):
            await publisher.__aenter__()

    connect_mock.assert_awaited_once()


async def test_failed_close_leaves_publisher_disconnected(
    publisher: RabbitMQPublisher, connection: AsyncMock
):
    """
    A close that raises on exit should still leave the publisher disconnected.

    Given: A publisher whose connection's close raises
    When: The context exits
    Then: The error propagates, and emitting afterwards raises NotConnectedError
    """
    # Arrange
    connection.close.side_effect = ConnectionError("broker gone")

    # Act
    with pytest.raises(ConnectionError):
        async with publisher:
            pass

    # Assert
    publisher.route(_order_placed, _config)
    with pytest.raises(NotConnectedError):
        await publisher.emit(_order_placed, _OrderPlaced(1))


async def test_emit_without_connection_raises(publisher: RabbitMQPublisher):
    """
    ``emit`` should raise NotConnectedError before the context is entered.

    Given: A publisher whose context has not been entered
    When: emit is awaited
    Then: A NotConnectedError should be raised
    """
    publisher.route(_order_placed, _config)
    with pytest.raises(NotConnectedError):
        await publisher.emit(_order_placed, _OrderPlaced(1))


_REQUEST_REFUSED = (
    r"^RabbitMQPublisher doesn't support Request events: it publishes PubSub events only$"
)


async def test_emit_refuses_request(publisher: RabbitMQPublisher):
    """
    ``emit`` should refuse a request/reply event, for type checkers and at runtime.

    The `# pyright: ignore[...]` marks an expected type error: the project enables
    `reportUnnecessaryTypeIgnoreComment`, so if it stops being an error, the type check fails.

    Given: A publisher, a Request event, and a command (a Request without a reply)
    When: emit is awaited with each
    Then: Each call is a type error, and raises TypeError naming the publisher, the pattern
        and the reason
    """
    request_event = Request(_OrderPlaced, reply=_OrderPlaced)
    command_event = Request(_OrderPlaced)

    with pytest.raises(TypeError, match=_REQUEST_REFUSED):
        await publisher.emit(
            request_event,  # pyright: ignore[reportArgumentType]
            _OrderPlaced(1),
        )
    with pytest.raises(TypeError, match=_REQUEST_REFUSED):
        await publisher.emit(
            command_event,  # pyright: ignore[reportArgumentType]
            _OrderPlaced(1),
        )


def test_route_and_bind_refuse_request(publisher: RabbitMQPublisher):
    """
    ``route`` and ``bind`` should refuse a request/reply event before anything emits it.

    The `# pyright: ignore[...]` comments mark expected type errors.

    Given: A publisher, a Request event, and a command (a Request without a reply)
    When: Each is routed, and bound
    Then: Each call is a type error, and raises TypeError
    """
    # Arrange
    request_event = Request(_OrderPlaced, reply=_OrderPlaced)
    command_event = Request(_OrderPlaced)

    # Act / Assert
    for event in (request_event, command_event):
        with pytest.raises(TypeError, match=_REQUEST_REFUSED):
            publisher.route(event, _config)  # pyright: ignore[reportArgumentType]
        with pytest.raises(TypeError, match=_REQUEST_REFUSED):
            publisher.bind(  # pyright: ignore[reportCallIssue]
                event,  # pyright: ignore[reportArgumentType]
                factory=_OrderPlaced,
                config=_config,
            )


def test_publisher_matches_pubsub_producer_only(publisher: RabbitMQPublisher):
    """
    RabbitMQPublisher should match PubSubProducer and AsyncPubSubProducer, and not Producer.

    The `# pyright: ignore[...]` marks an expected type error.

    Given: A publisher
    When: It's assigned to PubSubProducer, AsyncPubSubProducer and Producer
    Then: The first two type-check, and the last is a type error
    """
    # Act
    pubsub_producer: PubSubProducer = publisher
    async_producer: AsyncPubSubProducer = publisher
    producer: Producer = publisher  # pyright: ignore[reportAssignmentType]

    # Assert
    assert isinstance(pubsub_producer, PubSubProducer)
    assert async_producer is publisher
    assert producer is publisher


def test_bound_pubsub_events_are_typed_as_giving_none(publisher: RabbitMQPublisher):
    """
    A PubSub event bound to the publisher should be typed as giving `None`.

    Given: A PubSub event with a payload, and one without
    When: Each is bound to the publisher, and the first is also bound through its emitter
    Then: The bound callables are typed as taking the payload, or nothing, and giving `None`
    """
    # Act
    bound = publisher.bind(_order_placed, config=_config)
    signal = publisher.bind(PubSub(name="ping"), config=_config)
    from_emitter = bind(_order_placed, publisher.emitter(_order_placed, _config))

    # Assert
    assert_type(bound, Callable[[_OrderPlaced], Awaitable[None]])
    assert_type(signal, Callable[[], Awaitable[None]])
    assert_type(from_emitter, Callable[[_OrderPlaced], Awaitable[None]])


async def test_emit_publishes_packed_payload(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    ``emit`` should publish the serialized payload to the configured target.

    Given: A connected publisher and a payload
    When: emit is awaited without a serializer
    Then: The payload should be serialized and published with the config's
          exchange and routing key
    """
    # Arrange
    payload = _OrderPlaced(7)

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(_order_placed, payload)

    # Assert
    call = channel.basic_publish.await_args
    assert call.args[0] == _encode(payload)
    assert call.kwargs["exchange"] == "events"
    assert call.kwargs["routing_key"] == "order.placed"


async def test_emitter_routes_and_publishes(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    ``emitter`` should route the event, and its bound callable publish as ``bind``'s does.

    Given: A connected publisher
    When: An event's emitter is asked for with a config, bound with bind and awaited, and
        asked for again with a different config
    Then: The payload is published to the config's exchange and routing key, and the different
        config raises ValueError
    """
    # Arrange
    payload = _OrderPlaced(7)

    # Act
    place = bind(_order_placed, publisher.emitter(_order_placed, _config))
    async with publisher:
        await place(payload)

    # Assert
    assert inspect.iscoroutinefunction(place)
    call = channel.basic_publish.await_args
    assert call.args[0] == _encode(payload)
    assert (call.kwargs["exchange"], call.kwargs["routing_key"]) == ("events", "order.placed")
    with pytest.raises(ValueError, match="_OrderPlaced"):
        publisher.emitter(_order_placed, RabbitMQConfig("events", "other"))


async def test_bound_emit_holds_its_route(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    A bound emit should publish on the route its emitter holds, without looking its event up.

    Given: An event bound through its emitter, then the publisher's routes emptied
    When: The bound callable is awaited, and the event is emitted directly
    Then: The bound emit publishes to the route's exchange and key; the direct one finds no route
    """
    # Arrange
    place = bind(_order_placed, publisher.emitter(_order_placed, _config))
    publisher._routes = Routes()  # pyright: ignore[reportPrivateUsage]

    # Act / Assert
    async with publisher:
        await place(_OrderPlaced(7))
        with pytest.raises(LookupError, match="no route"):
            await publisher.emit(_order_placed, _OrderPlaced(8))
    call = channel.basic_publish.await_args
    assert (call.kwargs["exchange"], call.kwargs["routing_key"]) == ("events", "order.placed")
    assert channel.basic_publish.await_count == 1


async def test_emit_publishes_empty_body_for_signal_event(
    publisher: RabbitMQPublisher, channel: AsyncMock
):
    """
    ``emit`` should publish an empty body for a schema-less event.

    Given: A connected publisher and a schema-less event
    When: emit is awaited with that event
    Then: An empty body should be published, without invoking the serializer
    """
    # Arrange
    heartbeat_event = PubSub(name="heartbeat")

    # Act
    publisher.route(heartbeat_event, _config)
    async with publisher:
        await publisher.emit(heartbeat_event, NoPayload())

    # Assert
    call = channel.basic_publish.await_args
    assert call.args[0] == b""


async def test_emit_refuses_an_unrouted_event(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    ``emit`` should refuse an event with no route, and publish nothing.

    Given: A connected publisher with nothing routed
    When: An event is emitted
    Then: LookupError names the event, and nothing is published
    """
    # Act / Assert
    async with publisher:
        with pytest.raises(LookupError, match="no route for '_OrderPlaced'"):
            await publisher.emit(_order_placed, _OrderPlaced(1))
    channel.basic_publish.assert_not_awaited()


def test_route_refuses_a_second_config(publisher: RabbitMQPublisher):
    """
    An event should keep one route per publisher, however it's routed.

    Given: An event routed to a config
    When: It's routed again to an equal config, and bound to it; then routed and bound to a
          different config
    Then: The equal config is accepted both ways, and the different one raises ValueError
    """
    # Arrange
    publisher.route(_order_placed, _config)
    other = RabbitMQConfig("audit", "order.placed")

    # Act / Assert
    publisher.route(_order_placed, RabbitMQConfig("events", "order.placed"))
    publisher.bind(_order_placed, config=_config)
    with pytest.raises(ValueError, match="already routed to another RabbitMQConfig"):
        publisher.route(_order_placed, other)
    with pytest.raises(ValueError, match="already routed to another RabbitMQConfig"):
        publisher.bind(_order_placed, config=other)


def test_config_with_routing_key_function():
    """
    A config whose routing key is a function should address each payload, and have a destination.

    Given: A config whose routing key comes from the payload, and one with a fixed key
    When: Each is asked for a payload's address
    Then: The first gives the payload's key, and the fixed one gives None. The function config's
          destination is its exchange, and it's Addressed
    """
    # Arrange
    by_order = RabbitMQConfig("events", lambda order: f"order.{order.order_id}")

    # Act / Assert
    assert by_order.address(_OrderPlaced(3)) == "order.3"
    assert _config.address(_OrderPlaced(3)) is None
    assert by_order.messaging_destination.name == "events"
    assert isinstance(by_order, Addressed)


async def test_emit_routes_by_payload(connect_mock: AsyncMock, channel: AsyncMock):
    """
    A routing-key function should give each message its own key, which middleware sees.

    Given: An event routed to a config whose routing key comes from the payload, and publish
           middleware recording each call's config
    When: Two payloads with different keys are emitted
    Then: Each is published with its own key, and middleware saw each one's publish: the route
          and the message's key
    """
    # Arrange
    seen: list[RabbitMQPublish] = []

    async def record(call: PublishCall, next: Callable[[PublishCall], Awaitable[Any]]) -> Any:
        seen.append(call.config)
        return await next(call)

    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, middleware=Middleware(publish=(record,))
    )
    by_order = RabbitMQConfig("events", lambda order: f"order.{order.order_id}")
    publisher.route(_order_placed, by_order)

    # Act
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1))
        await publisher.emit(_order_placed, _OrderPlaced(2))

    # Assert
    keys = [call.kwargs["routing_key"] for call in channel.basic_publish.await_args_list]
    assert keys == ["order.1", "order.2"]
    assert seen == [RabbitMQPublish(by_order, "order.1"), RabbitMQPublish(by_order, "order.2")]
    assert [publish.messaging_destination.name for publish in seen] == [
        "events:order.1",
        "events:order.2",
    ]


async def test_emit_sends_encoded_payloads_as_they_are(
    publisher: RabbitMQPublisher, channel: AsyncMock
):
    """
    An Encoded payload should be published as its bytes, at its address if it has one.

    Given: One event routed to a fixed key, and another to a routing-key function
    When: Encoded payloads are emitted: on the fixed route without an address and with one,
          then on the function route with an address, then without one
    Then: The bodies are published unchanged, each with an address at it, even on the fixed
          route; the one without an address on the function route raises ValueError and isn't
          published
    """
    # Arrange
    by_order = PubSub(_OrderPlaced, name="by_order")
    publisher.route(_order_placed, _config)
    publisher.route(by_order, RabbitMQConfig("events", lambda order: "never.used"))

    # Act
    async with publisher:
        await publisher.emit(_order_placed, Encoded(b"fixed"))
        await publisher.emit(_order_placed, Encoded(b"redirected", "order.audit"))
        await publisher.emit(by_order, Encoded(b"addressed", "order.7"))
        with pytest.raises(ValueError, match="needs its address"):
            await publisher.emit(by_order, Encoded(b"lost"))

    # Assert
    published = [
        (call.args[0], call.kwargs["routing_key"]) for call in channel.basic_publish.await_args_list
    ]
    assert published == [
        (b"fixed", "order.placed"),
        (b"redirected", "order.audit"),
        (b"addressed", "order.7"),
    ]


async def test_emitter_raises_an_unaddressed_payload(
    publisher: RabbitMQPublisher, channel: AsyncMock
):
    """
    An emitter's call should raise a payload's missing address; a bound callable, when awaited.

    Given: A connected publisher's emitter for an event routed by a routing-key function, and a
           callable bound with it
    When: Each is given an Encoded payload without an address
    Then: The emitter's call raises ValueError; the bound call returns, and raises it when
          awaited; nothing is published
    """
    # Arrange
    by_order = PubSub(_OrderPlaced, name="by_order")
    emitter = publisher.emitter(by_order, RabbitMQConfig("events", lambda order: "never.used"))
    bound: Callable[[Any], Awaitable[None]] = bind(by_order, emitter)

    # Act / Assert
    async with publisher:
        with pytest.raises(ValueError, match="needs its address"):
            emitter.call(by_order, Encoded(b"lost"))  # pyright: ignore[reportArgumentType]
        unaddressed = bound(Encoded(b"lost"))
        with pytest.raises(ValueError, match="needs its address"):
            await unaddressed
    channel.basic_publish.assert_not_awaited()


async def test_outbox_relays_to_each_records_address(
    publisher: RabbitMQPublisher, channel: AsyncMock
):
    """
    The outbox should store each record's routing key, and the relay should publish it there.

    Given: An outbox binding routed by a config whose routing key comes from the payload
    When: A payload is written, and the relay publishes it
    Then: The record stores its key as its address, and is published there, with its stored
          body and message id
    """
    # Arrange
    store = InMemoryOutboxStore()
    outbox = OutboxProducer[RabbitMQConfig](store, serializer=_encode)
    by_order = RabbitMQConfig("events", lambda order: f"order.{order.order_id}")
    place = outbox.bind(_order_placed, factory=_OrderPlaced, config=OutboxConfig(by_order))

    # Act
    await place(order_id=4)
    (record,) = store.pending()
    async with publisher:
        await OutboxRelay(store, publisher, outbox).run_once()

    # Assert
    published = channel.basic_publish.await_args
    assert record.message.address == "order.4"
    assert published.kwargs["routing_key"] == "order.4"
    assert published.args[0] == record.message.body
    assert published.kwargs["properties"].message_id == str(record.message.id)


async def test_outbox_encodes_with_the_configs_serializer(
    publisher: RabbitMQPublisher, channel: AsyncMock
):
    """
    The outbox should encode a record with its RabbitMQ config's serializer, if it has one.

    Given: An outbox binding routed by a config with its own serializer
    When: A payload is written, and the relay publishes it
    Then: The record's body, as published, comes from the config's serializer
    """
    # Arrange
    store = InMemoryOutboxStore()
    outbox = OutboxProducer[RabbitMQConfig](store, serializer=_encode)

    def custom(_: _OrderPlaced) -> bytes:
        return b"custom"

    config = replace(_config, serializer=custom)
    place = outbox.bind(_order_placed, factory=_OrderPlaced, config=OutboxConfig(config))

    # Act
    await place(order_id=4)
    async with publisher:
        await OutboxRelay(store, publisher, outbox).run_once()

    # Assert
    assert channel.basic_publish.await_args.args[0] == b"custom"


async def test_emit_uses_custom_serializer(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    ``emit`` should use the route's serializer instead of the publisher's.

    Given: A connected publisher, and an event routed to a config with its own serializer
    When: emit is awaited
    Then: The serializer's bytes should be published
    """

    # Arrange
    def to_bytes(_: object) -> bytes:
        return b"custom"

    # Act
    publisher.route(_order_placed, replace(_config, serializer=to_bytes))
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(7))

    # Assert
    call = channel.basic_publish.await_args
    assert call.args[0] == b"custom"
    assert call.kwargs["exchange"] == "events"
    assert call.kwargs["routing_key"] == "order.placed"


async def test_emit_declares_exchange_once(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    ``emit`` should declare an exchange_type-carrying config's exchange once.

    Given: A connected publisher and a config carrying an exchange type
    When: emit is awaited twice with the config
    Then: The exchange should be declared once, and both payloads published
    """
    # Arrange
    config = RabbitMQConfig("events", "order.placed", exchange_type="fanout")

    # Act
    publisher.route(_order_placed, config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1))
        await publisher.emit(_order_placed, _OrderPlaced(2))

    # Assert
    channel.exchange_declare.assert_awaited_once_with(
        "events", exchange_type="fanout", durable=False
    )
    assert channel.basic_publish.await_count == 2


async def test_emit_skips_declaration_without_exchange_type(
    publisher: RabbitMQPublisher, channel: AsyncMock
):
    """
    ``emit`` should not declare exchanges for configs without an exchange type.

    Given: A connected publisher and a config without an exchange type
    When: emit is awaited
    Then: No exchange should be declared
    """
    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1))

    # Assert
    channel.exchange_declare.assert_not_awaited()


async def test_emit_publishes_with_properties(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    ``emit`` should publish the config's AMQP properties with the message.

    Given: A connected publisher and a config carrying properties and headers
    When: emit is awaited
    Then: The published properties should keep the config's values alongside
          the envelope stamp, and the config's object should not be mutated
    """
    # Arrange
    properties = Basic.Properties(delivery_mode=2, headers={"custom": "v"})
    config = RabbitMQConfig("events", "order.placed", properties=properties)

    # Act
    publisher.route(_order_placed, config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(7))

    # Assert
    sent = channel.basic_publish.await_args.kwargs["properties"]
    assert sent.delivery_mode == 2
    assert sent.headers["custom"] == "v"
    assert _HEADERS.message_id in sent.headers
    assert properties.headers == {"custom": "v"}


async def test_emit_stamps_envelope(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    ``emit`` should stamp a child of the active envelope onto the message.

    Given: A connected publisher inside an envelope scope
    When: emit is awaited
    Then: The message should carry x- headers and native fields for a child
          envelope; same correlation chain, caused by the active envelope
    """
    # Act
    publisher.route(_order_placed, _config)
    with _ENVELOPES.scope() as envelope:
        async with publisher:
            await publisher.emit(_order_placed, _OrderPlaced(7))

    # Assert
    sent = channel.basic_publish.await_args.kwargs["properties"]
    assert sent.headers[_HEADERS.correlation_id] == str(envelope.correlation_id)
    assert sent.headers[_HEADERS.causation_id] == str(envelope.message_id)
    assert sent.headers[_HEADERS.message_id] != str(envelope.message_id)
    assert sent.message_id == sent.headers[_HEADERS.message_id]
    assert sent.correlation_id == str(envelope.correlation_id)
    assert sent.timestamp is not None


async def test_emit_stamps_envelope_under_custom_names(connect_mock: AsyncMock, channel: AsyncMock):
    """
    A publisher given custom envelope header names should send the envelope under them alone.

    Given: A publisher whose EnvelopeFactory names the envelope's headers acme-*
    When: An event is emitted inside an envelope scope
    Then: The message carries the envelope under the acme-* names and none of the defaults,
        with AMQP's own message id and correlation id as before
    """
    # Arrange
    names = EnvelopeHeaders("acme-msg", "acme-corr", "acme-cause", "acme-at")
    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, envelope_factory=EnvelopeFactory(headers=names)
    )

    # Act
    publisher.route(_order_placed, _config)
    with _ENVELOPES.scope() as envelope:
        async with publisher:
            await publisher.emit(_order_placed, _OrderPlaced(7))

    # Assert
    sent = channel.basic_publish.await_args.kwargs["properties"]
    assert set(sent.headers) == names.names
    assert sent.headers["acme-corr"] == str(envelope.correlation_id)
    assert sent.headers["acme-cause"] == str(envelope.message_id)
    assert sent.message_id == sent.headers["acme-msg"]
    assert sent.correlation_id == str(envelope.correlation_id)


async def test_bound_event_publishes(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    Awaiting a factory-bound callable produced by bind should construct the payload and publish it.

    Given: A connected publisher and a callable bound with a factory
    When: The callable is awaited with factory arguments
    Then: The constructed payload should be serialized and published
    """
    # Arrange
    order_placed = publisher.bind(_order_placed, factory=_OrderPlaced, config=_config)

    # Act
    async with publisher:
        await order_placed(order_id=7)

    # Assert
    call = channel.basic_publish.await_args
    assert call.args[0] == _encode(_OrderPlaced(7))
    assert call.kwargs["exchange"] == "events"
    assert call.kwargs["routing_key"] == "order.placed"


async def test_failed_channel_allocation_closes_connection(
    publisher: RabbitMQPublisher, connection: AsyncMock
):
    """
    A failure while entering the context should close the connection it opened.

    Given: A publisher whose connection fails to allocate a channel
    When: The context is entered
    Then: The error propagates, the connection is closed, and emit reports not connected
    """
    # Arrange
    connection.channel.side_effect = RuntimeError("no channel")

    # Act
    with pytest.raises(RuntimeError, match="no channel"):
        async with publisher:
            pass

    # Assert
    connection.close.assert_awaited_once()
    publisher.route(_order_placed, _config)
    with pytest.raises(NotConnectedError):
        await publisher.emit(_order_placed, _OrderPlaced(1))


def _logging_hooks(log: list[str]) -> Hooks[Any, Any]:
    """Return publish hooks logging what they see."""

    def before(event: Any, payload: Any) -> None:
        log.append(f"before {type(payload).__name__}")

    def success(event: Any, payload: Any, reply: Any) -> None:
        log.append(f"success {reply!r}")

    def failure(event: Any, payload: Any, error: Exception) -> None:
        log.append(f"failure {type(error).__name__}")

    return Hooks(before=(before,), success=(success,), failure=(failure,))


async def test_emit_runs_publish_hooks_around_publish(
    publisher: RabbitMQPublisher, channel: AsyncMock
):
    """
    ``emit`` should run the hooks passed to it around the publish.

    Given: A connected publisher and a pub/sub event
    When: emit is awaited with hooks
    Then: before runs, then the publish, then success with a reply of None
    """
    # Arrange
    log: list[str] = []

    def record_publish(*_: object, **__: object) -> None:
        log.append("publish")

    channel.basic_publish.side_effect = record_publish

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1), hooks=_logging_hooks(log))

    # Assert
    assert log == ["before _OrderPlaced", "publish", "success None"]


async def test_failed_publish_reaches_failure_hook(publisher: RabbitMQPublisher):
    """
    A publish that fails should reach the failure hook, and still raise.

    Given: A disconnected publisher and a pub/sub event
    When: emit is awaited with hooks
    Then: The failure hook sees NotConnectedError, which propagates
    """
    # Arrange
    log: list[str] = []

    # Act
    publisher.route(_order_placed, _config)
    with pytest.raises(NotConnectedError):
        await publisher.emit(_order_placed, _OrderPlaced(1), hooks=_logging_hooks(log))

    # Assert
    assert log == ["before _OrderPlaced", "failure NotConnectedError"]


async def test_publish_hooks_see_sent_envelope(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    Publish hooks should run inside the message's envelope, so they see the ids it carries.

    Given: A connected publisher, inside a caller's envelope scope
    When: An event is emitted with a before hook recording the current envelope
    Then: The hook's envelope is the message's: a child of the caller's, whose message id
        and correlation id are the ones stamped on the message
    """
    # Arrange
    seen: list[Envelope | None] = []

    def record(event: Any, payload: Any) -> None:
        seen.append(Envelope.current())

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        with _ENVELOPES.scope() as caller:
            await publisher.emit(_order_placed, _OrderPlaced(1), hooks=Hooks(before=(record,)))

    # Assert
    (envelope,) = seen
    assert envelope is not None
    assert envelope.causation_id == caller.message_id
    properties = channel.basic_publish.await_args.kwargs["properties"]
    assert properties.message_id == str(envelope.message_id)
    assert properties.correlation_id == str(envelope.correlation_id)


async def test_publish_middleware_wraps_hooks_inside_envelope(
    connect_mock: AsyncMock, channel: AsyncMock
):
    """
    Publish middleware should wrap the publish and its hooks, inside the message's envelope.

    Given: A publisher with async publish middleware recording the current envelope
    When: An event is emitted with a before hook
    Then: The middleware runs outside the hook, and sees the envelope stamped on the message
    """
    # Arrange
    log: list[str] = []
    seen: list[Envelope | None] = []

    async def record(call: PublishCall, next: Callable[[PublishCall], Awaitable[Any]]) -> Any:
        log.append("mw in")
        seen.append(Envelope.current())
        reply = await next(call)
        log.append("mw out")
        return reply

    def before(event: Any, payload: Any) -> None:
        log.append("hook")

    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, middleware=Middleware(publish=(record,))
    )

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1), hooks=Hooks(before=(before,)))

    # Assert
    assert log == ["mw in", "hook", "mw out"]
    (envelope,) = seen
    assert envelope is not None
    properties = channel.basic_publish.await_args.kwargs["properties"]
    assert properties.message_id == str(envelope.message_id)


async def test_publish_middleware_without_hooks(connect_mock: AsyncMock, channel: AsyncMock):
    """
    Publish middleware should wrap a publish that has no hooks.

    Given: A publisher with async publish middleware
    When: An event is emitted without hooks
    Then: The middleware runs around the publish
    """
    # Arrange
    log: list[str] = []

    async def record(call: PublishCall, next: Callable[[PublishCall], Awaitable[Any]]) -> Any:
        log.append("mw in")
        reply = await next(call)
        log.append("mw out")
        return reply

    def record_publish(*_: object, **__: object) -> None:
        log.append("publish")

    channel.basic_publish.side_effect = record_publish
    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, middleware=Middleware(publish=(record,))
    )

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1))

    # Assert
    assert log == ["mw in", "publish", "mw out"]


async def _trace(call: PublishCall, next: Callable[[PublishCall], Awaitable[Any]]) -> Any:
    return await next(call)


def _sync(call: Any, next: Callable[[Any], Any]) -> Any:
    return next(call)


def test_publisher_refuses_sync_middleware():
    """
    The publisher should refuse a middleware that isn't an async def when it's built.

    Given: Publish middleware that's a sync function
    When: A RabbitMQPublisher is built with it
    Then: MiddlewareKindError keeps the middleware and says it must be an async def
    """
    # Act / Assert
    with pytest.raises(MiddlewareKindError) as caught:
        RabbitMQPublisher(_URL, serializer=_encode, middleware=Middleware(publish=(_sync,)))

    assert caught.value.middleware is _sync
    assert str(caught.value) == f"middleware must be an async def, not {_sync!r}"


def test_publisher_accepts_shared_middleware():
    """
    The publisher should accept a Middleware shared with a consumer, checking only its half.

    Given: Middleware with an async publish middleware, and a sync handle middleware
    When: A RabbitMQPublisher is built with it
    Then: It's accepted, since the publisher never runs the handle half
    """
    # Arrange
    middleware = Middleware(publish=(_trace,), handle=(_sync,))

    # Act
    publisher = RabbitMQPublisher(_URL, serializer=_encode, middleware=middleware)

    # Assert
    assert isinstance(publisher, RabbitMQPublisher)


async def test_publish_middleware_sees_config(connect_mock: AsyncMock, channel: AsyncMock):
    """
    Publish middleware should see where the emit is published: its route and routing key.

    Given: A publisher with publish middleware recording call.config
    When: An event routed to a RabbitMQConfig is emitted
    Then: The middleware sees a RabbitMQPublish of that route at its routing key
    """
    # Arrange
    seen: list[RabbitMQPublish] = []

    async def record(call: PublishCall, next: Callable[[PublishCall], Awaitable[Any]]) -> Any:
        seen.append(call.config)
        return await next(call)

    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, middleware=Middleware(publish=(record,))
    )

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1))

    # Assert
    assert seen == [RabbitMQPublish(_config, "order.placed")]
    assert seen[0].messaging_destination.name == "events:order.placed"


async def test_emit_sends_given_envelope(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    ``emit`` given an envelope should send its ids and timestamp unchanged.

    Given: A connected publisher inside an envelope scope, and a held envelope from an earlier
           message
    When: emit is awaited with the held envelope
    Then: The message carries the held envelope's ids and timestamp as x- headers and native
          fields, not a child of the active envelope
    """
    # Arrange
    held = _ENVELOPES.child(_ENVELOPES.root())

    # Act
    publisher.route(_order_placed, _config)
    with _ENVELOPES.scope():
        async with publisher:
            await publisher.emit(_order_placed, _OrderPlaced(7), envelope=held)

    # Assert
    sent = channel.basic_publish.await_args.kwargs["properties"]
    assert sent.headers[_HEADERS.message_id] == str(held.message_id)
    assert sent.headers[_HEADERS.correlation_id] == str(held.correlation_id)
    assert sent.headers[_HEADERS.causation_id] == str(held.causation_id)
    assert sent.message_id == str(held.message_id)
    assert sent.correlation_id == str(held.correlation_id)
    assert sent.timestamp == held.timestamp


async def test_republishing_keeps_message_id(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    Emitting twice with one envelope should send the same message id both times.

    Given: A connected publisher and a held envelope
    When: The same event is emitted twice with that envelope
    Then: Both messages carry the held envelope's message id
    """
    # Arrange
    held = _ENVELOPES.root()

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(7), envelope=held)
        await publisher.emit(_order_placed, _OrderPlaced(7), envelope=held)

    # Assert
    sent = [call.kwargs["properties"].message_id for call in channel.basic_publish.await_args_list]
    assert sent == [str(held.message_id), str(held.message_id)]


async def test_middleware_and_hooks_see_given_envelope(connect_mock: AsyncMock, channel: AsyncMock):
    """
    Publish middleware and hooks should see the envelope given to emit.

    Given: A publisher with publish middleware, and a before hook, each recording the current
           envelope
    When: An event is emitted with a held envelope
    Then: Both see the held envelope
    """
    # Arrange
    held = _ENVELOPES.root()
    seen: list[Envelope | None] = []

    async def record(call: PublishCall, next: Callable[[PublishCall], Awaitable[Any]]) -> Any:
        seen.append(Envelope.current())
        return await next(call)

    def before(event: Any, payload: Any) -> None:
        seen.append(Envelope.current())

    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, middleware=Middleware(publish=(record,))
    )

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(
            _order_placed,
            _OrderPlaced(1),
            hooks=Hooks(before=(before,)),
            envelope=held,
        )

    # Assert
    assert seen == [held, held]


async def _tag_tenant(call: PublishCall, next: Callable[[PublishCall], Awaitable[Any]]) -> Any:
    return await next(call.with_headers({"x-tenant": "acme"}))


async def test_middleware_headers_sent(connect_mock: AsyncMock, channel: AsyncMock):
    """
    Headers publish middleware adds should be sent with the config's and the envelope's.

    Given: A publisher whose middleware adds a tenant header, and a config carrying a header
    When: An event is emitted with the config, then without middleware
    Then: The first message carries all three kinds of header; the second the envelope's alone
    """
    # Arrange
    config = RabbitMQConfig(
        "events", "order.placed", properties=Basic.Properties(headers={"custom": "v"})
    )
    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, middleware=Middleware(publish=(_tag_tenant,))
    )
    plain = RabbitMQPublisher(_URL, serializer=_encode)

    # Act
    publisher.route(_order_placed, config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1))
    plain.route(_order_placed, _config)
    async with plain:
        await plain.emit(_order_placed, _OrderPlaced(2))

    # Assert
    tagged, untagged = (c.kwargs["properties"] for c in channel.basic_publish.await_args_list)
    envelope = _ENVELOPES.read(tagged.headers)
    assert tagged.headers == {"custom": "v", "x-tenant": "acme"} | _HEADERS.write(envelope)
    assert untagged.headers == _HEADERS.write(_ENVELOPES.read(untagged.headers))


async def test_emit_given_headers(connect_mock: AsyncMock, channel: AsyncMock):
    """
    ``emit`` given headers should send them, and middleware should see and add to them.

    Given: A publisher whose middleware records the headers it sees, then adds a tenant
    When: An event is emitted with a trace header
    Then: The middleware saw the trace header, and the message carries both
    """
    # Arrange
    seen: list[dict[str, object]] = []

    async def record(call: PublishCall, next: Callable[[PublishCall], Awaitable[Any]]) -> Any:
        seen.append(dict(call.headers))
        return await next(call)

    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, middleware=Middleware(publish=(record, _tag_tenant))
    )

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1), headers={"traceparent": "00-trace"})

    # Assert
    sent = channel.basic_publish.await_args.kwargs["properties"]
    assert seen == [{"traceparent": "00-trace"}]
    assert (sent.headers["traceparent"], sent.headers["x-tenant"]) == ("00-trace", "acme")


async def test_header_values_sent_as_they_are(connect_mock: AsyncMock, channel: AsyncMock):
    """
    Header values AMQP carries should be sent as they are, not as text.

    Given: A publisher
    When: An event is emitted with a number, a boolean and a timestamp as headers
    Then: The message carries each with its own type
    """
    # Arrange
    publisher = RabbitMQPublisher(_URL, serializer=_encode)
    sent_at = datetime(2026, 11, 15, tzinfo=UTC)
    headers = {"x-priority": 3, "x-replay": True, "x-sent-at": sent_at}

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1), headers=headers)

    # Assert
    sent = channel.basic_publish.await_args.kwargs["properties"]
    assert {name: sent.headers[name] for name in headers} == headers


async def test_header_value_amqp_cannot_carry_refused(connect_mock: AsyncMock, channel: AsyncMock):
    """
    A header value AMQP can't carry should raise TypeError naming it, and send nothing.

    Given: A publisher
    When: An event is emitted with a set as a header's value
    Then: TypeError names the header and the value's type, and nothing is published
    """
    # Arrange
    publisher = RabbitMQPublisher(_URL, serializer=_encode)

    # Act / Assert
    publisher.route(_order_placed, _config)
    async with publisher:
        with pytest.raises(TypeError, match="AMQP can't carry header 'x-tags' of type set"):
            await publisher.emit(_order_placed, _OrderPlaced(1), headers={"x-tags": {"a"}})
    channel.basic_publish.assert_not_awaited()


@pytest.mark.parametrize("name", [_HEADERS.message_id, "x-attempts", "X-Failure"])
async def test_reserved_header_refused(connect_mock: AsyncMock, channel: AsyncMock, name: str):
    """
    A reserved header should raise ValueError, from middleware or given to emit.

    Given: A publisher whose middleware adds a reserved header, and one without middleware
    When: Each emits, the second given the reserved header
    Then: Both raise ValueError naming it, and nothing is published
    """

    # Arrange
    async def forge(call: PublishCall, next: Callable[[PublishCall], Awaitable[Any]]) -> Any:
        return await next(call.with_headers({name: "forged"}))

    publisher = RabbitMQPublisher(_URL, serializer=_encode, middleware=Middleware(publish=(forge,)))
    plain = RabbitMQPublisher(_URL, serializer=_encode)
    message = f"'{name}' is a header the bus sets itself"

    # Act / Assert
    plain.route(_order_placed, _config)
    publisher.route(_order_placed, _config)
    async with publisher, plain:
        with pytest.raises(ValueError, match=message):
            await publisher.emit(_order_placed, _OrderPlaced(1))
        with pytest.raises(ValueError, match=message):
            await plain.emit(_order_placed, _OrderPlaced(1), headers={name: "forged"})
    channel.basic_publish.assert_not_awaited()


@pytest.mark.parametrize("name", ["x-attempts", "X-Failure"])
async def test_outbox_refuses_rabbitmq_headers_when_writing(name: str):
    """
    An outbox route relayed to RabbitMQ should refuse the headers RabbitMQ sets itself.

    Given: An outbox route to a RabbitMQ config, and publish middleware adding the attempts or
        failure header
    When: An event is written in a transaction
    Then: ValueError names the header, and the store keeps nothing
    """

    # Arrange
    async def forge(call: PublishCall, next: Callable[[PublishCall], Awaitable[Any]]) -> Any:
        return await next(call.with_headers({name: "forged"}))

    store = InMemoryOutboxStore()
    outbox = OutboxProducer[RabbitMQConfig](
        store, serializer=_encode, middleware=Middleware(publish=(forge,))
    )
    outbox.route(_order_placed, OutboxConfig(_config))

    # Act / Assert
    with pytest.raises(ValueError, match=f"'{name}' is a header the bus sets itself"):
        async with store.transaction():
            await outbox.emit(_order_placed, _OrderPlaced(1))
    assert store.pending() == []


def test_topology_needs_named_queue(connect_mock: AsyncMock):
    """
    A publisher should refuse a topology config without a named queue.

    Given: A consume config binding a private queue to an exchange
    When: A publisher is built with it as topology
    Then: A ValueError should be raised
    """
    with pytest.raises(ValueError, match="named queue"):
        RabbitMQPublisher(
            _URL, serializer=_encode, topology=[RabbitMQConsumeConfig(exchange="events")]
        )


async def test_entering_declares_topology(connect_mock: AsyncMock, channel: AsyncMock):
    """
    Entering the context should declare the topology as a consumer would.

    Given: A publisher whose topology is a queue with a failure policy bound to a topic
           exchange, and a plain queue
    When: The context is entered
    Then: Each queue, its retry and dead-letter queues, the exchange and its binding are
          declared before the context body runs
    """
    # Arrange
    jobs = RabbitMQConsumeConfig(
        "jobs",
        exchange="work",
        binding_key="job.*",
        exchange_type="topic",
        exchange_durable=True,
        on_failure=RabbitMQFailurePolicy(Delays(5)),
    )
    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, topology=[jobs, RabbitMQConsumeConfig("audit")]
    )

    # Act
    async with publisher:
        # Assert
        assert channel.queue_declare.await_args_list == [
            call("jobs", durable=True, exclusive=False, auto_delete=False, arguments=None),
            call(
                "jobs.retry.5000",
                durable=True,
                arguments={
                    "x-message-ttl": 5000,
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": "jobs",
                },
            ),
            call("jobs.dead-letter", durable=True),
            call("audit", durable=True, exclusive=False, auto_delete=False, arguments=None),
        ]
        channel.exchange_declare.assert_awaited_once_with(
            "work", exchange_type="topic", durable=True
        )
        channel.queue_bind.assert_awaited_once_with("jobs", "work", routing_key="job.*")


async def test_failed_topology_declaration_disconnects(
    connect_mock: AsyncMock, channel: AsyncMock, connection: AsyncMock
):
    """
    A topology declaration the broker refuses should leave the publisher disconnected.

    Given: A publisher with topology, whose queue declaration fails
    When: The context is entered
    Then: The error propagates, the connection is closed, and emit reports not connected
    """
    # Arrange
    channel.queue_declare.side_effect = RuntimeError("inequivalent arg 'durable'")
    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, topology=[RabbitMQConsumeConfig("jobs")]
    )

    # Act
    with pytest.raises(RuntimeError, match="inequivalent"):
        async with publisher:
            pass

    # Assert
    connection.close.assert_awaited_once()
    publisher.route(_order_placed, _config)
    with pytest.raises(NotConnectedError):
        await publisher.emit(_order_placed, _OrderPlaced(1))


async def test_no_topology_declares_nothing(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    A publisher without topology should declare no queues on entering.

    Given: A publisher built without topology
    When: The context is entered
    Then: No queue, exchange or binding is declared
    """
    # Act
    async with publisher:
        pass

    # Assert
    channel.queue_declare.assert_not_awaited()
    channel.exchange_declare.assert_not_awaited()
    channel.queue_bind.assert_not_awaited()


def test_config_mandatory_defaults_off():
    """
    RabbitMQConfig should not require routing unless asked to.

    Given: Configs with and without mandatory
    When: They're created
    Then: mandatory is stored, defaulting to False
    """
    assert RabbitMQConfig("events", "order.placed").mandatory is False
    assert RabbitMQConfig("events", "order.placed", mandatory=True).mandatory is True


async def test_channel_opened_with_confirms(publisher: RabbitMQPublisher, connection: AsyncMock):
    """
    The publisher should open its channel with publisher confirms, raising on returns.

    Given: A publisher
    When: The context is entered
    Then: The channel is opened with publisher_confirms and on_return_raises set
    """
    # Act
    async with publisher:
        pass

    # Assert
    connection.channel.assert_awaited_once_with(publisher_confirms=True, on_return_raises=True)


async def test_emit_passes_mandatory(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    ``emit`` should publish with its config's mandatory flag.

    Given: A config requiring routing
    When: An event is emitted with it
    Then: The message is published with mandatory=True
    """
    # Arrange
    config = RabbitMQConfig("events", "order.placed", mandatory=True)

    # Act
    publisher.route(_order_placed, config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(1))

    # Assert
    assert channel.basic_publish.await_args.kwargs["mandatory"] is True


async def test_returned_message_raises_unroutable(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    A mandatory message the broker returns should raise UnroutableError.

    Given: A channel whose publish raises aiormq's PublishError, as a returned message does
    When: An event is emitted with a mandatory config
    Then: UnroutableError is raised, naming the exchange and routing key, from the PublishError
    """
    # Arrange
    returned = PublishError.__new__(PublishError)
    channel.basic_publish.side_effect = returned
    config = RabbitMQConfig("events", "order.lost", mandatory=True)

    # Act
    publisher.route(_order_placed, config)
    async with publisher:
        with pytest.raises(UnroutableError, match=r"'events'.*'order\.lost'") as raised:
            await publisher.emit(_order_placed, _OrderPlaced(1))

    # Assert
    assert raised.value.__cause__ is returned


async def test_emit_waits_for_confirm(publisher: RabbitMQPublisher, channel: AsyncMock):
    """
    ``emit`` should not return until the broker's confirm arrives.

    Given: A channel whose publish resolves only once the broker confirms
    When: An event is emitted
    Then: emit is still waiting before the confirm, and returns after it
    """
    # Arrange
    confirmed = asyncio.Event()

    async def publish(*args: Any, **kwargs: Any) -> None:
        await confirmed.wait()

    channel.basic_publish.side_effect = publish

    publisher.route(_order_placed, _config)
    async with publisher:
        emitting = asyncio.ensure_future(publisher.emit(_order_placed, _OrderPlaced(1)))
        await asyncio.sleep(0.01)
        waiting = not emitting.done()

        # Act
        confirmed.set()
        await emitting

    # Assert
    assert waiting
    assert emitting.done()


_FAST = Exponential(0.001, factor=1)


def _new_channels(connection: AsyncMock) -> list[AsyncMock]:
    """Make the connection open a fresh mock channel each time, returning those opened."""
    opened: list[AsyncMock] = []

    async def open_channel(**_: Any) -> AsyncMock:
        await asyncio.sleep(0)
        channel = AsyncMock()
        channel.closing = asyncio.get_running_loop().create_future()
        opened.append(channel)
        return channel

    connection.channel.side_effect = open_channel
    return opened


def test_reconnect_default():
    """
    A publisher should reconnect after 0.5 s, doubling up to 30 s, without end, by default.

    Given: RabbitMQPublisher's signature
    When: Its reconnect default is read
    Then: It's Exponential(0.5, cap=30.0)
    """
    default = inspect.signature(RabbitMQPublisher).parameters["reconnect"].default

    assert default == Exponential(0.5, cap=30.0)


async def test_publisher_reports_state(publisher: RabbitMQPublisher):
    """
    The publisher should report its connection state.

    Given: A publisher
    When: It's created, entered and exited
    Then: It's closed, connected, then closed
    """
    # Act / Assert
    assert publisher.state is ConnectionState.CLOSED
    async with publisher:
        assert publisher.state is ConnectionState.CONNECTED
    assert publisher.state is ConnectionState.CLOSED


async def test_wait_for_state_returns_at_once_when_there(publisher: RabbitMQPublisher):
    """
    Waiting for the state a publisher is already in should return at once.

    Given: A publisher that hasn't been entered
    When: Its caller waits for it to be closed
    Then: The wait returns without the loop running anything else
    """
    # Act / Assert
    async with asyncio.timeout(0):
        await publisher.wait_for_state(ConnectionState.CLOSED)


async def test_wait_for_state_wakes_when_reached(publisher: RabbitMQPublisher):
    """
    Waiting for a state should return once the publisher reaches it, even after a waiter gave up.

    Given: One waiter for the connected state that times out, and another still waiting
    When: The publisher is entered
    Then: The remaining waiter returns
    """
    # Arrange
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0):
            await publisher.wait_for_state(ConnectionState.CONNECTED)
    waiting = asyncio.create_task(publisher.wait_for_state(ConnectionState.CONNECTED))
    await asyncio.sleep(0)

    # Act
    async with publisher:
        async with asyncio.timeout(1):
            await waiting

    # Assert
    assert waiting.done()


async def test_publisher_reconnects_after_channel_loss(
    connect_mock: AsyncMock, connection: AsyncMock
):
    """
    A publisher whose channel closes unexpectedly should reconnect and publish again.

    Given: A connected publisher with topology
    When: Its channel closes with an error
    Then: It reports reconnecting and emit raises NotConnectedError at once; then it's
          connected again, has declared its topology on the new channel, and publishes there
    """
    # Arrange
    channels = _new_channels(connection)
    publisher = RabbitMQPublisher(
        _URL,
        serializer=_encode,
        topology=[RabbitMQConsumeConfig("jobs")],
        reconnect=Exponential(0.05, factor=1),
    )

    publisher.route(_order_placed, _config)
    async with publisher:
        # Act
        channels[0].closing.set_exception(ConnectionError("broker gone"))
        await asyncio.sleep(0)

        # Assert
        assert publisher.state is ConnectionState.RECONNECTING
        with pytest.raises(NotConnectedError, match="reconnecting"):
            await publisher.emit(_order_placed, _OrderPlaced(1))
        async with asyncio.timeout(1):
            await publisher.wait_for_state(ConnectionState.CONNECTED)
        await publisher.emit(_order_placed, _OrderPlaced(2))

    assert connect_mock.await_count == 2
    channels[1].queue_declare.assert_awaited()
    channels[0].basic_publish.assert_not_awaited()
    channels[1].basic_publish.assert_awaited_once()
    assert connection.close.await_count == 2  # the stale connection, then on exit


async def test_failed_reconnect_attempt_retried(
    connect_mock: AsyncMock, connection: AsyncMock, caplog: pytest.LogCaptureFixture
):
    """
    A failed reconnect attempt should be logged and retried.

    Given: A connected publisher, and a broker refusing the first reconnect attempt
    When: Its channel closes unexpectedly
    Then: The failed attempt is logged, and the next one reconnects
    """
    # Arrange
    channels = _new_channels(connection)
    publisher = RabbitMQPublisher(_URL, serializer=_encode, reconnect=_FAST)

    async with publisher:
        connect_mock.side_effect = [OSError("refused"), connection]

        # Act
        channels[0].closing.set_exception(ConnectionError("gone"))
        async with asyncio.timeout(1):
            await publisher.wait_for_state(ConnectionState.RECONNECTING)
            await publisher.wait_for_state(ConnectionState.CONNECTED)

        # Assert
        assert len(channels) == 2

    assert "publisher failed to reconnect" in caplog.text
    assert connect_mock.await_count == 3


async def test_reconnect_gives_up_once_backoff_runs_out(
    connect_mock: AsyncMock, connection: AsyncMock, caplog: pytest.LogCaptureFixture
):
    """
    A publisher whose reconnect backoff runs out should stop trying and stay closed.

    Given: A connected publisher whose backoff allows two attempts, and a broker refusing
           every reconnect
    When: Its channel closes unexpectedly
    Then: It tries twice, logs that it gave up, and is closed
    """
    # Arrange
    channels = _new_channels(connection)
    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, reconnect=Limited(Exponential(0.001, factor=1), retries=2)
    )

    async with publisher:
        connect_mock.side_effect = OSError("refused")

        # Act
        channels[0].closing.set_exception(ConnectionError("gone"))
        async with asyncio.timeout(1):
            await publisher.wait_for_state(ConnectionState.RECONNECTING)
            await publisher.wait_for_state(ConnectionState.CLOSED)

        # Assert
        assert connect_mock.await_count == 3

    assert "publisher gave up reconnecting after 2 attempt(s)" in caplog.text


async def test_exit_while_reconnecting_stops(connect_mock: AsyncMock, connection: AsyncMock):
    """
    Exiting while reconnecting should stop trying and leave the publisher closed.

    Given: A connected publisher, and a broker that never answers a reconnect
    When: Its channel closes, then its context exits
    Then: The exit returns promptly, and the publisher is closed
    """
    # Arrange
    channels = _new_channels(connection)
    publisher = RabbitMQPublisher(_URL, serializer=_encode, reconnect=_FAST)

    attempted = asyncio.Event()

    async def never(*_: Any) -> None:
        attempted.set()
        await asyncio.Event().wait()

    await publisher.__aenter__()
    connect_mock.side_effect = never
    channels[0].closing.set_exception(ConnectionError("gone"))
    async with asyncio.timeout(1):
        await attempted.wait()

    # Act
    async with asyncio.timeout(1):
        await publisher.__aexit__(None, None, None)

    # Assert
    assert publisher.state is ConnectionState.CLOSED


async def test_lost_channel_without_reconnect_closes(
    connect_mock: AsyncMock, channel: AsyncMock, connection: AsyncMock
):
    """
    With reconnecting turned off, a lost channel should leave the publisher closed.

    Given: A connected publisher with reconnect=None
    When: Its channel closes unexpectedly
    Then: It's closed, emit raises NotConnectedError, the old connection is closed, and it
          never reconnects
    """
    # Arrange
    publisher = RabbitMQPublisher(_URL, serializer=_encode, reconnect=None)

    publisher.route(_order_placed, _config)
    async with publisher:
        # Act
        closed = asyncio.Event()
        connection.close.side_effect = lambda: closed.set()
        channel.closing.set_exception(ConnectionError("gone"))
        async with asyncio.timeout(1):
            await closed.wait()

        # Assert
        assert publisher.state is ConnectionState.CLOSED
        with pytest.raises(NotConnectedError, match="not connected"):
            await publisher.emit(_order_placed, _OrderPlaced(1))

    connect_mock.assert_awaited_once()


async def test_closing_on_purpose_does_not_reconnect(
    publisher: RabbitMQPublisher, connect_mock: AsyncMock, channel: AsyncMock
):
    """
    Closing the publisher on purpose shouldn't start reconnecting.

    Given: A connected publisher
    When: Its context exits
    Then: It stops watching the channel, stays closed, and never reconnects
    """
    # Act
    async with publisher:
        pass
    await asyncio.sleep(0.01)

    # Assert
    assert channel.closing.cancelled()
    assert publisher.state is ConnectionState.CLOSED
    connect_mock.assert_awaited_once()


def test_publisher_requires_a_serializer():
    """
    A publisher built without a serializer should be refused.

    Given: no serializer
    When: a publisher is constructed
    Then: it's a type error, and raises TypeError
    """
    # Act / Assert
    with pytest.raises(TypeError, match="serializer"):
        RabbitMQPublisher(_URL)  # pyright: ignore[reportCallIssue]


class _Ids:
    """An id source handing out UUID(int=1), UUID(int=2), and so on, in order."""

    def __init__(self) -> None:
        self.made: list[UUID] = []

    def __call__(self) -> UUID:
        made = UUID(int=len(self.made) + 1)
        self.made.append(made)
        return made


async def test_emit_draws_envelope_ids_from_publisher_source(
    connect_mock: AsyncMock, channel: AsyncMock
):
    """
    A publisher should draw a message's envelope ids from its id source.

    Given: A publisher with a counting id source, outside any envelope
    When: A payload is emitted without a given envelope
    Then: The message carries the source's first two ids as its message and correlation ids
    """
    # Arrange
    publisher = RabbitMQPublisher(
        _URL, serializer=_encode, envelope_factory=EnvelopeFactory(new_id=_Ids())
    )

    # Act
    publisher.route(_order_placed, _config)
    async with publisher:
        await publisher.emit(_order_placed, _OrderPlaced(7))

    # Assert
    sent = channel.basic_publish.await_args.kwargs["properties"]
    assert (sent.message_id, sent.correlation_id) == (str(UUID(int=1)), str(UUID(int=2)))
