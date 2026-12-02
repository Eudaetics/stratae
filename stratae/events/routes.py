"""
A routed producer's routes and emits, as values and functions.

A routed producer, such as an outbox or a broker's publisher, sends each event on the route it
was given. {py:class}`Routes` holds each event's config and route, set once: adding it again
with an equal config gives the same routes back, and a different config is refused. A route,
an {py:class}`Outbound`, holds what an emit needs beyond the config: how a message is sent, the
header names it can't be given, and how each message's publish config is made from its payload.
{py:func}`emit_on` emits a payload on a route: it makes the payload's config, raising if that
fails, and returns the pipeline's coroutine.

Values never change. The producer keeps its current `Routes` in a ref of its own, replaced
under its own lock, and readers read it without one. What its routes are made from, which
patterns it routes, and any other index, such as an outbox's route names, are the producer's.

````{example} Routing events to configs, once each
```{code-block} python
from stratae.events import PubSub
from stratae.events.routes import Routes

class OrderPlaced:
    pass

order_placed = PubSub(OrderPlaced)
routes = Routes().adding(order_placed, "orders", "to orders")

print(routes.routed(order_placed, "orders"))
print(routes.adding(order_placed, "orders", "to orders") is routes)
try:
    routes.adding(order_placed, "audit", "to audit")
except ValueError as error:
    print(error)
```
```{output}
to orders
True
'OrderPlaced' is already routed to another str; give each event one route
```
````
"""

from collections.abc import Callable, Coroutine, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from stratae.events.envelope import Envelope, EnvelopeFactory
from stratae.events.hooks import Hooks
from stratae.events.pipeline import Publishing, Send, publish_enveloped_async
from stratae.events.protocols import AnyEvent

_EVENT_ROUTED = "{!r} is already routed to another {}; give each event one route"


@dataclass(frozen=True, slots=True)
class Routes[Event: AnyEvent, Config, Route]:
    """
    Each event's config and route, set once: an immutable value.

    Typed by the events it routes, the config each is routed with, and the route.
    """

    by_event: Mapping[Event, tuple[Config, Route]] = MappingProxyType({})
    """Each event's config and route."""

    def routed(self, event: Event, config: Config) -> Route | None:
        """
        Return the event's route, or `None` if it has none.

        :raises ValueError: If the event is routed with a different config.
        """
        routed = self.by_event.get(event)
        if routed is None:
            return None
        routed_with, route = routed
        if routed_with != config:
            raise ValueError(_EVENT_ROUTED.format(event.name, type(routed_with).__name__))
        return route

    def adding(self, event: Event, config: Config, route: Route) -> "Routes[Event, Config, Route]":
        """
        Return these routes with the event's route added, or these routes if it has one.

        :raises ValueError: If the event is routed with a different config.
        """
        if self.routed(event, config) is not None:
            return self
        return Routes(MappingProxyType({**self.by_event, event: (config, route)}))


@dataclass(frozen=True, slots=True)
class Outbound[PublishConfig]:
    """
    What an emit on a route needs beyond the config it was routed with.

    Typed by the config each message is published under. An immutable value.
    """

    send: Send[PublishConfig, Envelope]
    """Sends one message."""
    reserved: frozenset[str]
    """The header names an emit on it can't be given or have added."""
    configure: Callable[[Any], PublishConfig]
    """
    Makes the config a payload's message is published under, which middleware sees. A route
    whose every message shares one returns it.
    """


def emit_on[PublishConfig](
    publishing: Publishing[PublishConfig, Envelope],
    envelope_factory: EnvelopeFactory,
    route: Outbound[PublishConfig],
    event: AnyEvent,
    payload: Any,
    /,
    hooks: Hooks[Any, Any] | None = None,
    envelope: Envelope | None = None,
    headers: Mapping[str, object] | None = None,
) -> Coroutine[Any, Any, None]:
    """
    Emit a payload on a route, through the pipeline: middleware, hooks, an envelope, then `send`.

    Makes the payload's publish config when called, and raises if that fails. Then returns the
    pipeline's own coroutine, so nothing else runs until it's awaited. A producer's `async def`
    emit, or an async callable `bind` makes, raises the error when it's awaited.

    :param publishing: The producer's publish middleware.
    :param envelope_factory: Makes the message's envelope, unless `envelope` is given.
    :param route: The event's route.
    :param event: The event.
    :param payload: The payload.
    :param hooks: Hooks run around the emit, inside its envelope.
    :param envelope: The envelope to send the message under, unchanged.
    :param headers: Headers to send the message with.
    :returns: The pipeline's coroutine of the emit.
    :raises Exception: Whatever the route's `configure` raises for the payload.
    """
    return publish_enveloped_async(
        publishing,
        envelope_factory,
        route.send,
        route.reserved,
        event,
        payload,
        route.configure(payload),
        hooks,
        envelope,
        headers,
    )
