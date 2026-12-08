"""Envelopes: each message's identity in a chain."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID, uuid4


@dataclass(frozen=True, slots=True)
class Envelope:
    """One message's identity in a chain."""

    message_id: UUID
    """The message's own id."""
    correlation_id: UUID
    """The id of the chain it belongs to."""
    causation_id: UUID | None
    """The id of the message that caused it, or `None` for a root."""
    timestamp: datetime
    """When it was made."""


def _now() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class EnvelopeFactory:
    """Makes envelopes, with ids from `new_id` and times from `now`."""

    new_id: Callable[[], UUID] = uuid4
    """Makes each new id: `uuid4` by default, or `uuid7` for ids in the order they were made."""
    now: Callable[[], datetime] = _now
    """Stamps each new envelope: the current time in UTC by default."""

    def root(self, correlation_id: UUID | None = None, /) -> Envelope:
        """Start a chain, or join the one whose id is given."""
        message_id = self.new_id()
        chain = message_id if correlation_id is None else correlation_id
        return Envelope(message_id, chain, None, self.now())

    def child(self, parent: Envelope, /) -> Envelope:
        """Make the next envelope in a parent's chain."""
        return Envelope(self.new_id(), parent.correlation_id, parent.message_id, self.now())

    def opening(self, cause: Envelope | None, /) -> Envelope:
        """Make a child of the cause, or a root when there's none."""
        return self.root() if cause is None else self.child(cause)
