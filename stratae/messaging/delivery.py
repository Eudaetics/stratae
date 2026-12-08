"""Receivers as deliveries: a pure step that prepares what to send, then the send."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol


class Delivery[In, Operation, Result](Protocol):
    """A receiver: what every delivery value meets."""

    def prepare(self, received: In, /) -> Operation:
        """Work out what to send, without effects, refusing by raising."""
        ...

    def send(self, operation: Operation, /) -> Result:
        """Send what was prepared."""
        ...


type AnyDelivery = Delivery[Any, Any, Any]
"""A delivery of any kind."""


@dataclass(frozen=True, slots=True)
class Local[Payload, Result]:
    """A function in this process, given the payload."""

    fn: Callable[[Payload], Result]
    """The function sent to."""

    def prepare(self, received: Payload, /) -> Payload:
        """Return the payload as it was given."""
        return received

    def send(self, operation: Payload, /) -> Result:
        """Call the function with the payload."""
        return self.fn(operation)
