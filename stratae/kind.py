"""
Whether a bus, binding or decorator runs calls synchronously or asynchronously, as facts.

A {py:class}`Kind` holds facts about how something runs calls, starting with whether it awaits
them. {py:data}`SYNC` doesn't await, and {py:data}`ASYNC` does. Each package that runs calls
picks what differs between the two by rules from those facts, once, when a bus is built.
So a new operation is a new rule, with no change to `Kind`. A kind of your own is defined by
its facts, and every package treats it accordingly.

````{example} Choosing by a kind's facts
```{code-block} python
from stratae.kind import ASYNC, SYNC, Kind

def runs(kind: Kind) -> str:
    return "awaited" if kind.awaits else "called"

print(runs(SYNC))
print(runs(ASYNC))
```
```{output}
called
awaited
```
````
"""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Kind:
    """Facts about how a bus, binding or decorator runs calls, which each package's rules read."""

    awaits: bool
    """
    Whether it awaits what it runs. One that awaits runs async handlers and hooks, and takes
    only an `async def` as middleware. One that doesn't refuses them, and takes only a sync
    function returning a value.
    """


SYNC = Kind(awaits=False)
"""Runs sync handlers, hooks and middleware only, and binds sync calls."""

ASYNC = Kind(awaits=True)
"""Runs sync and async handlers and hooks, awaits its middleware, and binds async calls."""
