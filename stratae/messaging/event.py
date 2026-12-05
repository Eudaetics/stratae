"""
Patterns: how the results of an event's attached functions combine.

A pattern says what emitting an event returns, and what each attached function may return.
It also says whether one receiver answers, and whether the event can only be handled in this
process. {py:class}`PubSub` runs every attached function and returns nothing. {py:class}`Request`
runs its one responder and returns the reply. A request made without a reply is a command,
whose reply is `None`.

Each pattern meets {py:class}`Pattern`. A pattern is a frozen value, so two built from the same
parts are equal and hash alike. A new pattern is a frozen class of its own that meets
{py:class}`Pattern`.

````{example} Patterns as values
```{code-block} python
from types import NoneType

from stratae.messaging.event import PubSub, Request

class Order:
    pass

price = Request(reply=Order)
archive = Request()

print(price.emits is Order, price.answers)
print(archive.emits is NoneType, archive == Request(reply=NoneType))
print(PubSub().emits is NoneType, PubSub().answers, PubSub() == PubSub())
```
```{output}
True True
True True
True False True
```
````
"""

from dataclasses import dataclass
from types import NoneType
from typing import Protocol, overload


class Pattern[Emits, Result](Protocol):
    """
    How the results of an event's attached functions combine: what a pattern value meets.

    Typed by what emitting returns, and by what each attached function returns.
    """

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

    def returned(self, result: Result, /) -> None:
        """Take what an attached function returns. Only a type checker reads it."""
        ...


@dataclass(frozen=True, slots=True)
class PubSub:
    """Every attached function runs, returning nothing, and emitting returns nothing."""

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
        """Take what an attached function returns: nothing. Only a type checker reads it."""


@dataclass(frozen=True, slots=True, init=False)
class Request[Reply]:
    """Exactly one attached function, the responder, runs, and emitting returns its reply."""

    reply: type[Reply]
    """What the responder returns, which emitting returns: `NoneType` for a command."""

    @overload
    def __init__(self: "Request[None]") -> None: ...
    @overload
    def __init__(self, reply: type[Reply]) -> None: ...
    def __init__(self, reply: type[Reply] | None = None) -> None:
        """
        Make a request, or a command if the reply is left out.

        :param reply: What the responder returns. Leave it out for a command, which replies
            `None`.
        """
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

    def returned(self, result: Reply, /) -> None:
        """Take what the responder returns: the reply. Only a type checker reads it."""
