"""
Messaging: indirection by event.

An event names what happened or what is needed, and whatever is attached to it runs as its
pattern says. {py:mod}`stratae.messaging.event` holds the patterns: {py:class}`PubSub
<stratae.messaging.event.PubSub>`, where every attached function runs, and {py:class}`Request
<stratae.messaging.event.Request>`, where one responder answers. Each meets {py:class}`Pattern
<stratae.messaging.event.Pattern>`. The errors raised here derive from {py:exc}`MessagingError
<stratae.messaging.errors.MessagingError>`.

{py:class}`EnvelopeFactory <stratae.messaging.envelope.EnvelopeFactory>` makes each message's
{py:class}`Envelope <stratae.messaging.envelope.Envelope>`: its identity in a chain.

{py:class}`Events <stratae.messaging.observer.Events>` attaches functions to events, and runs
them synchronously when an event is emitted. {py:class}`AsyncEvents
<stratae.messaging.observer.AsyncEvents>` does the same in async code, awaiting them.
"""

from stratae.messaging.envelope import Envelope, EnvelopeFactory
from stratae.messaging.event import (
    DeliveryMode,
    Event,
    Immediate,
    PubSub,
    Request,
    Signal,
    Transactional,
    pubsub,
    request,
)
from stratae.messaging.observer import AsyncEvents, Events

__all__ = [
    "AsyncEvents",
    "DeliveryMode",
    "Envelope",
    "EnvelopeFactory",
    "Event",
    "Events",
    "Immediate",
    "PubSub",
    "Request",
    "Signal",
    "Transactional",
    "pubsub",
    "request",
]
