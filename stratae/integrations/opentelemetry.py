"""
OpenTelemetry tracing for buses, as bus middleware.

{py:func}`tracing` returns {py:class}`Middleware <stratae.events.middleware.Middleware>` that
traces every emit and handler call. Give it to a publisher, a consumer, an outbox producer
or a direct bus, with the {py:class}`Kind <stratae.kind.Kind>` that bus runs as:
{py:data}`SYNC <stratae.kind.SYNC>` for a
{py:class}`DirectBus <stratae.events.direct.DirectBus>`, and
{py:data}`ASYNC <stratae.kind.ASYNC>` for an
{py:class}`AsyncDirectBus <stratae.events.direct.AsyncDirectBus>`, an outbox producer, or a
RabbitMQ publisher or consumer. A kind that awaits gets async middleware.

Its publish half opens a span around each emit and writes the trace context into the
message's headers, with OpenTelemetry's configured propagators. Its handle half reads that
context from the message being handled, and opens a span around the handler as its child. So
one trace follows an event from the request that emitted it, through the broker, into its
handler. It depends only on `opentelemetry-api`; the application chooses the SDK and exporter.
With no SDK configured, it does nothing.

Spans over a broker follow OpenTelemetry's messaging semantic conventions:

- **Publishing** to RabbitMQ is a `send` span of kind `PRODUCER`. It's the message's
  creation context, which the handler's span is a child of.
- **Writing to an outbox** is a `create` span of kind `PRODUCER`, the creation context. The
  relay publishes the record later, with the context it was written with, so its `send` span
  is of kind `CLIENT`, and links to that context rather than replacing it. The handler's
  span is still the child of the write, in the trace that wrote it.
- **Handling** a message is a `process` span of kind `CONSUMER`. It's the child of the
  message's creation context, not only linked to it. The conventions allow that for a span
  covering a single message, as each handler call does, and it keeps the handling in the
  publisher's trace.

A span's messaging system and destination come from the call's routing config, if it describes
them with a `messaging_destination`: a
{py:class}`Destination <stratae.events.protocols.Destination>`, as
{py:class}`Routed <stratae.events.protocols.Routed>` describes. RabbitMQ's configs do, and an
adapter of your own takes part the same way. This module names no adapter. A config that
doesn't describe itself is still traced, without them.

An emit's operation comes from its config too. A config sends each message, unless it says
otherwise with a `messaging_operation`: an
{py:class}`Operation <stratae.events.protocols.Operation>`, as
{py:class}`Operating <stratae.events.protocols.Operating>` describes. An outbox's config says
it creates a record. Its destination is that of the publisher's config it wraps.

On a direct bus, an emit and each of its handler calls are `INTERNAL` spans, without
messaging attributes. Every span records the event's name, and the ids of the
{py:class}`Envelope <stratae.events.envelope.Envelope>` it runs in, when there's one. Over
a broker, the message id is `messaging.message.id`, and the correlation id
`messaging.message.conversation_id`. A call that raises records the error on its span.

HTTP, database and other spans come from OpenTelemetry's own instrumentation. Stratae's spans
join them through the current context, so a request's handler span is the parent of the
emits it makes.

````{example} Tracing an emit and its handler on a direct bus
```{code-block} python
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from stratae.events import DirectBus, PubSub
from stratae.integrations.opentelemetry import tracing
from stratae.kind import SYNC

class OrderPlaced:
    def __init__(self, item: str) -> None:
        self.item = item

exporter = InMemorySpanExporter()
provider = TracerProvider()
provider.add_span_processor(SimpleSpanProcessor(exporter))

order_placed = PubSub(OrderPlaced)
bus = DirectBus(middleware=tracing(SYNC, provider))
place_order = bus.bind(order_placed, factory=OrderPlaced)
bus.handle(order_placed, lambda order: None)

place_order(item="lamp")

spans = {span.context.span_id: span for span in exporter.get_finished_spans()}
for span in spans.values():
    parent = spans[span.parent.span_id].name if span.parent else "none"
    print(f"{span.name}: {span.kind.name}, parent {parent}")
```
```{output}
handle OrderPlaced: INTERNAL, parent emit OrderPlaced
emit OrderPlaced: INTERNAL, parent none
```
````
"""

from __future__ import annotations

from types import TracebackType
from typing import Any

from opentelemetry import context, propagate, trace
from opentelemetry.context import Context
from opentelemetry.trace import Link, Span, SpanKind, Status, StatusCode, Tracer, TracerProvider
from opentelemetry.util.types import AttributeValue

from stratae.events.envelope import Envelope
from stratae.events.middleware import HandleCall, Middleware, PublishCall
from stratae.events.protocols import Destination, Operation, destination_of, operation_of
from stratae.kind import Kind
from stratae.middleware import Next

_PROCESS = Operation("process", "process")


def _name(destination: Destination | None, event: str) -> str:
    """Return what a messaging span is named after: its destination, or else its event."""
    return destination.name or event if destination is not None else event


def _envelope_attributes(messaging: bool) -> dict[str, AttributeValue]:
    """Return the current envelope's ids as span attributes, if there's an envelope."""
    envelope = Envelope.current()
    if envelope is None:
        return {}
    attributes: dict[str, AttributeValue]
    if messaging:
        attributes = {
            "messaging.message.id": str(envelope.message_id),
            "messaging.message.conversation_id": str(envelope.correlation_id),
        }
    else:
        attributes = {
            "stratae.envelope.message_id": str(envelope.message_id),
            "stratae.envelope.correlation_id": str(envelope.correlation_id),
        }
    if envelope.causation_id is not None:
        attributes["stratae.envelope.causation_id"] = str(envelope.causation_id)
    return attributes


def _internal_attributes(event: str) -> dict[str, AttributeValue]:
    """Return an in-process span's attributes."""
    return {"stratae.event": event} | _envelope_attributes(messaging=False)


def _messaging_attributes(
    event: str, destination: Destination | None, operation: Operation
) -> dict[str, AttributeValue]:
    """Return a messaging span's attributes, per the messaging semantic conventions."""
    attributes: dict[str, AttributeValue] = {
        "stratae.event": event,
        "messaging.operation.name": operation.name,
        "messaging.operation.type": operation.type,
    }
    if destination is not None:
        attributes["messaging.system"] = destination.system
        if destination.name:
            attributes["messaging.destination.name"] = destination.name
        if destination.anonymous:
            attributes["messaging.destination.anonymous"] = True
        attributes.update(destination.attributes)
    return attributes | _envelope_attributes(messaging=True)


def _type_name(error: BaseException) -> str:
    """Return an error's fully qualified type name, as `error.type` takes it."""
    kind = type(error)
    if kind.__module__ == "builtins":
        return kind.__qualname__
    return f"{kind.__module__}.{kind.__qualname__}"


class _Traced:
    """A span around one call, current while the call runs."""

    __slots__ = (
        "_attributes",
        "_inject",
        "_kind",
        "_links",
        "_name",
        "_parent",
        "_span",
        "_token",
        "_tracer",
    )

    def __init__(
        self,
        tracer: Tracer,
        name: str,
        kind: SpanKind,
        attributes: dict[str, AttributeValue],
        *,
        parent: Context | None = None,
        links: tuple[Link, ...] = (),
        inject: dict[str, str] | None = None,
    ) -> None:
        """
        Describe the span to open.

        :param parent: The context to open it in; the current one if `None`.
        :param links: Links to other spans' contexts.
        :param inject: Headers to write the span's context into once it's open.
        """
        self._tracer = tracer
        self._name = name
        self._kind = kind
        self._attributes = attributes
        self._parent = parent
        self._links = links
        self._inject = inject

    def __enter__(self) -> Span:
        """Open the span, make it current, and write its context into the headers."""
        self._span = self._tracer.start_span(
            self._name,
            context=self._parent,
            kind=self._kind,
            attributes=self._attributes,
            links=self._links,
        )
        self._token = context.attach(trace.set_span_in_context(self._span, self._parent))
        if self._inject is not None:
            propagate.inject(self._inject)
        return self._span

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Record the call's error, if any, end the span, and restore the context."""
        try:
            if error is not None:
                self._span.set_attribute("error.type", _type_name(error))
                self._span.record_exception(error)
                self._span.set_status(Status(StatusCode.ERROR, str(error)))
            self._span.end()
        finally:
            context.detach(self._token)


class _PublishSpans:
    """Opens a span around each emit."""

    __slots__ = ("_tracer",)

    def __init__(self, tracer: Tracer) -> None:
        self._tracer = tracer

    def _span(self, call: PublishCall) -> tuple[_Traced, dict[str, str] | None]:
        """Return the span for an emit, and the headers its context is written into, if any."""
        event = call.event.name
        carrier: dict[str, str] = {}
        if call.config is None:
            attributes = _internal_attributes(event)
            traced = _Traced(
                self._tracer, f"emit {event}", SpanKind.INTERNAL, attributes, inject=carrier
            )
            return traced, carrier
        destination, operation = destination_of(call.config), operation_of(call.config)
        attributes = _messaging_attributes(event, destination, operation)
        name = f"{operation.name} {_name(destination, event)}"
        created = trace.get_current_span(propagate.extract(call.headers)).get_span_context()
        if created.is_valid:
            # Created earlier, as a relay's record was: link to its creation, and keep it.
            links = (Link(created),)
            return _Traced(self._tracer, name, SpanKind.CLIENT, attributes, links=links), None
        traced = _Traced(self._tracer, name, SpanKind.PRODUCER, attributes, inject=carrier)
        return traced, carrier


class _Publish(_PublishSpans):
    """Sync publish middleware opening a span around each emit."""

    __slots__ = ()

    def __call__(self, call: PublishCall, next: Next[PublishCall, Any]) -> Any:
        """Run the emit inside its span, sending the span's context in its headers."""
        traced, carrier = self._span(call)
        with traced:
            return next(call if carrier is None else call.with_headers(carrier))


class _AsyncPublish(_PublishSpans):
    """Async publish middleware opening a span around each emit."""

    __slots__ = ()

    async def __call__(self, call: PublishCall, next: Next[PublishCall, Any]) -> Any:
        """Await the emit inside its span, sending the span's context in its headers."""
        traced, carrier = self._span(call)
        with traced:
            return await next(call if carrier is None else call.with_headers(carrier))


class _HandleSpans:
    """Opens a span around each handler call."""

    __slots__ = ("_tracer",)

    def __init__(self, tracer: Tracer) -> None:
        self._tracer = tracer

    def _span(self, call: HandleCall) -> _Traced:
        """Return the span for a handler call, a child of the message's creation context."""
        event = call.event.name
        # The message's creation context, over the current one: the current span if none.
        parent = propagate.extract(call.headers, context=context.get_current())
        if call.config is None:
            attributes = _internal_attributes(event)
            return _Traced(
                self._tracer, f"handle {event}", SpanKind.INTERNAL, attributes, parent=parent
            )
        destination = destination_of(call.config)
        attributes = _messaging_attributes(event, destination, _PROCESS)
        name = f"{_PROCESS.name} {_name(destination, event)}"
        return _Traced(self._tracer, name, SpanKind.CONSUMER, attributes, parent=parent)


class _Handle(_HandleSpans):
    """Sync handle middleware opening a span around each handler call."""

    __slots__ = ()

    def __call__(self, call: HandleCall, next: Next[HandleCall, Any]) -> Any:
        """Run the handler call inside its span."""
        with self._span(call):
            return next(call)


class _AsyncHandle(_HandleSpans):
    """Async handle middleware opening a span around each handler call."""

    __slots__ = ()

    async def __call__(self, call: HandleCall, next: Next[HandleCall, Any]) -> Any:
        """Await the handler call inside its span."""
        with self._span(call):
            return await next(call)


def tracing(kind: Kind, /, tracer_provider: TracerProvider | None = None) -> Middleware:
    """
    Return middleware tracing every emit and handler call on a bus.

    :param kind: The bus's {py:class}`Kind <stratae.kind.Kind>`. One that awaits gets async
        middleware.
    :param tracer_provider: The provider to get the tracer from; the global one if `None`.
    :returns: {py:class}`Middleware <stratae.events.middleware.Middleware>` with a `publish`
        and a `handle` half, so it can be given to a publisher, a consumer, or both.
    """
    tracer = trace.get_tracer(__name__, tracer_provider=tracer_provider)
    if kind.awaits:
        return Middleware(publish=(_AsyncPublish(tracer),), handle=(_AsyncHandle(tracer),))
    return Middleware(publish=(_Publish(tracer),), handle=(_Handle(tracer),))
