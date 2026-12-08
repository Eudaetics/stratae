"""Events as values: what an operation is called, what it takes, and how its results combine."""

from dataclasses import dataclass
from types import NoneType
from typing import Any, Protocol, overload


class DeliveryMode(Protocol):
    """How an event's messages are delivered: what a delivery mode value meets."""

    @property
    def label(self) -> str:
        """How the mode reads, such as in a printed route."""
        ...


@dataclass(frozen=True, slots=True)
class Immediate:
    """Delivered at once, when emitted."""

    @property
    def label(self) -> str:
        """How the mode reads: `immediate`."""
        return "immediate"


@dataclass(frozen=True, slots=True)
class Transactional:
    """Delivered only after the emitter's transaction commits, and never if it rolls back."""

    @property
    def label(self) -> str:
        """How the mode reads: `transactional`."""
        return "transactional"


class Pattern[Emits, Result](Protocol):
    """How the results of an event's attached functions combine: what a pattern value meets."""

    @property
    def emits(self) -> type[Emits]:
        """What emitting an event of this pattern returns."""
        ...

    @property
    def answers(self) -> bool:
        """Whether one receiver's result is what emitting returns."""
        ...

    @property
    def local_only(self) -> bool:
        """Whether only functions in this process can handle it, so it can't be routed."""
        ...

    @property
    def mode(self) -> DeliveryMode:
        """How its events are delivered."""
        ...

    def returned(self, result: Result, /) -> None:
        """Take what an attached function returns."""
        ...


@dataclass(frozen=True, slots=True, init=False)
class PubSub[Mode: DeliveryMode = Immediate]:
    """Every attached function runs, returning nothing, and emitting returns nothing."""

    mode: Mode
    """How its events are delivered: {py:class}`Immediate` if none is given."""

    def __init__(self, mode: Mode = Immediate()) -> None:
        """Make a pub/sub pattern."""
        object.__setattr__(self, "mode", mode)

    @property
    def emits(self) -> type[None]:
        """What emitting returns: nothing."""
        return NoneType

    @property
    def answers(self) -> bool:
        """Whether a receiver answers: no."""
        return False

    @property
    def local_only(self) -> bool:
        """Whether it can only be handled in this process: no."""
        return False

    def returned(self, result: None, /) -> None:
        """Take what an attached function returns: nothing."""


@dataclass(frozen=True, slots=True, init=False)
class Request[Reply = None]:
    """Exactly one attached function, the responder, runs, and emitting returns its reply."""

    reply: type[Reply]
    """What the responder returns, which emitting returns: `NoneType` if none is given."""

    def __init__(self, reply: type[Reply] | None = None) -> None:
        """Make a request."""
        object.__setattr__(self, "reply", NoneType if reply is None else reply)

    @property
    def emits(self) -> type[Reply]:
        """What emitting returns: the reply."""
        return self.reply

    @property
    def answers(self) -> bool:
        """Whether a receiver answers: yes, the responder."""
        return True

    @property
    def local_only(self) -> bool:
        """Whether it can only be handled in this process: no."""
        return False

    @property
    def mode(self) -> Immediate:
        """How its events are delivered: at once, as its caller waits for the reply."""
        return Immediate()

    def returned(self, result: Reply, /) -> None:
        """Take what the responder returns: the reply."""


class Named(Protocol):
    """An event of any kind: what events and signals of every pattern meet."""

    @property
    def name(self) -> str:
        """The event's name, which errors report."""
        ...

    @property
    def pattern(self) -> Pattern[Any, Any]:
        """How its attached functions' results combine."""
        ...


@dataclass(frozen=True, slots=True, init=False, repr=False)
class Event[Payload, Pat: Pattern[Any, Any]]:
    """An operation taking a payload: its name, its payload type, and its pattern."""

    name: str
    """The event's name, which transports identify it by."""
    payload: type[Payload]
    """The type of its payload."""
    pattern: Pat
    """How its attached functions' results combine."""

    def __init__(self, name: str, payload: type[Payload], pattern: Pat) -> None:
        """Make an event."""
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "payload", payload)
        object.__setattr__(self, "pattern", pattern)

    def takes(self, payload: Payload, /) -> None:
        """Take a payload of this event."""

    def __repr__(self) -> str:
        """Show the event as the parts it was made from."""
        return f"Event({self.name!r}, {self.payload.__name__}, {self.pattern!r})"


@dataclass(frozen=True, slots=True, init=False, repr=False)
class Signal[Pat: Pattern[Any, Any]]:
    """An operation taking nothing: its name and its pattern."""

    name: str
    """The signal's name, which transports identify it by."""
    pattern: Pat
    """How its attached functions' results combine."""

    def __init__(self, name: str, pattern: Pat) -> None:
        """Make a signal."""
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "pattern", pattern)

    def __repr__(self) -> str:
        """Show the signal as the parts it was made from."""
        return f"Signal({self.name!r}, {self.pattern!r})"


@overload
def pubsub[Mode: DeliveryMode = Immediate](
    *, name: str, mode: Mode = Immediate()
) -> Signal[PubSub[Mode]]: ...
@overload
def pubsub[Payload, Mode: DeliveryMode = Immediate](
    payload: type[Payload], /, *, name: str | None = None, mode: Mode = Immediate()
) -> Event[Payload, PubSub[Mode]]: ...
def pubsub[Payload, Mode: DeliveryMode = Immediate](
    payload: type[Payload] | None = None,
    /,
    *,
    name: str | None = None,
    mode: Mode = Immediate(),
) -> Event[Payload, PubSub[Mode]] | Signal[PubSub[Mode]]:
    """Make a pub/sub event, or a pub/sub signal if the payload is left out."""
    return _made(payload, name, PubSub(mode))


@overload
def request[Reply = None](
    *, name: str, reply: type[Reply] | None = None
) -> Signal[Request[Reply]]: ...
@overload
def request[Payload, Reply = None](
    payload: type[Payload], /, *, name: str | None = None, reply: type[Reply] | None = None
) -> Event[Payload, Request[Reply]]: ...
def request[Payload, Reply = None](
    payload: type[Payload] | None = None,
    /,
    *,
    name: str | None = None,
    reply: type[Reply] | None = None,
) -> Event[Payload, Request[Reply]] | Signal[Request[Reply]]:
    """Make a request event, or a request signal if the payload is left out."""
    return _made(payload, name, Request(reply))


_NAME_REQUIRED = "a signal has no payload to be named after; give it a name="


def _made[Payload, Pat: Pattern[Any, Any]](
    payload: type[Payload] | None, name: str | None, pattern: Pat
) -> Event[Payload, Pat] | Signal[Pat]:
    """Make an event of the payload, or a signal if there's none, refusing an unnamed signal."""
    if payload is not None:
        return Event(name or payload.__name__, payload, pattern)
    if name is None:
        raise TypeError(_NAME_REQUIRED)
    return Signal(name, pattern)
