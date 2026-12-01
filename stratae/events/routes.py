"""
Each event's one route, as a value, for a routed producer such as an outbox or a publisher.

A routed producer sends each event on the route it was given. {py:class}`Routes` is the
value holding those routes: each event's route, and the config it was routed with. An
event's route is set once. Adding it again with an equal config gives the same routes back,
and a different config is refused. Adding never changes a `Routes`, it makes a new one, so
the producer keeps its current routes in a ref of its own, replaced under its own lock, and
readers read it without one. What a route is, how it's made, which patterns are routed, and
any other index, such as an outbox's route names, are the producer's.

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

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from stratae.events.protocols import AnyEvent

_EVENT_ROUTED = "{!r} is already routed to another {}; give each event one route"


@dataclass(frozen=True, slots=True)
class Routes[Event: AnyEvent, Config, Route]:
    """
    Each event's one route, and the config it was routed with: an immutable value.

    Typed by the events it routes, the config each is routed with, and the route.
    """

    by_event: Mapping[Event, Route] = MappingProxyType({})
    """Each event's route."""
    configs: Mapping[Event, Config] = MappingProxyType({})
    """The config each event was routed with."""

    def routed(self, event: Event, config: Config) -> Route | None:
        """
        Return the event's route, or `None` if it has none.

        :raises ValueError: If the event is routed with a different config.
        """
        route = self.by_event.get(event)
        if route is not None and self.configs[event] != config:
            raise ValueError(_EVENT_ROUTED.format(event.name, type(self.configs[event]).__name__))
        return route

    def adding(self, event: Event, config: Config, route: Route) -> "Routes[Event, Config, Route]":
        """
        Return these routes with the event's route added, or these routes if it has one.

        :raises ValueError: If the event is routed with a different config.
        """
        if self.routed(event, config) is not None:
            return self
        return Routes(
            MappingProxyType({**self.by_event, event: route}),
            MappingProxyType({**self.configs, event: config}),
        )
