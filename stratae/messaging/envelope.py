"""
Envelopes: each message's identity in a chain.

An {py:class}`Envelope` holds a message's own id, the id of the chain it belongs to, the id of
the message that caused it, and when it was made. Its ids are `UUID`s. A chain starts with a
root envelope, which no message caused. Its own id names the chain, unless it joins one already
named. Each envelope made in reply to another is its child: it joins its parent's chain and
names its parent as its cause.

An {py:class}`EnvelopeFactory` makes envelopes. It takes the function that makes ids, such as
`uuid.uuid4`, which is the default, or `uuid.uuid7` for ids that sort in the order they were
made. It also takes the clock that stamps them. A test fixes both.

````{example} A chain of three
```{code-block} python
from datetime import UTC, datetime
from uuid import UUID

from stratae.messaging import EnvelopeFactory

ids = iter(range(1, 10))
factory = EnvelopeFactory(
    new_id=lambda: UUID(int=next(ids)),
    now=lambda: datetime(2026, 12, 6, tzinfo=UTC),
)

placed = factory.root()
shipped = factory.child(placed)
billed = factory.opening(shipped)

for envelope in (placed, shipped, billed):
    print(envelope.message_id.int, envelope.correlation_id.int, envelope.causation_id)
```
```{output}
1 1 None
2 1 00000000-0000-0000-0000-000000000001
3 1 00000000-0000-0000-0000-000000000002
```
````
"""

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
        """
        Start a chain, or join the one whose id is given.

        :param correlation_id: The chain to join, such as one a request brought, or `None` for
            a new chain.
        :returns: An envelope with a new message id and no cause. Its message id is its
            correlation id unless one is given.
        """
        message_id = self.new_id()
        chain = message_id if correlation_id is None else correlation_id
        return Envelope(message_id, chain, None, self.now())

    def child(self, parent: Envelope, /) -> Envelope:
        """
        Make the next envelope in a parent's chain.

        :param parent: The envelope of the message that caused this one.
        :returns: An envelope with a new message id in the parent's chain, caused by the parent.
        """
        return Envelope(self.new_id(), parent.correlation_id, parent.message_id, self.now())

    def opening(self, cause: Envelope | None, /) -> Envelope:
        """
        Make a child of the cause, or a root when there's none.

        :param cause: The envelope of the message that caused this one, or `None`.
        :returns: The new envelope.
        """
        return self.root() if cause is None else self.child(cause)
