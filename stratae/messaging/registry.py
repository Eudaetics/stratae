"""
The dispatch table: each event's calls, as a map of keys to calls.

Messaging is function polymorphism, dispatched on an event instead of a type. A
{py:class}`Registry` maps each event to its calls, the keys and calls registered for it in
order. A dispatcher runs those calls and combines their results, as the event's pattern says.

Registering and unregistering build the event's next map and put it in place under a lock, so
two threads writing the same event never lose each other's calls. A map is never changed once
it's in place, and it's read-only, so a read takes no lock and can iterate what it gets while
others write.

A registry holds any {py:class}`Named <stratae.messaging.event.Named>` event, so events and
signals of every pattern share one. Its owner chooses the key and call types when it builds it.

````{example} Registering and unregistering
```{code-block} python
from stratae.messaging.event import pubsub
from stratae.messaging.registry import Registry

saved = pubsub(name="saved")
registry = Registry[str, str]()
registry.register(saved, "log", "write a log line")
registry.register(saved, "audit", "record an audit entry")

print(dict(registry.calls(saved)))
registry.unregister(saved, "log")
print(dict(registry.calls(saved)))
print(registry.events() == (saved,), len(registry))
```
```{output}
{'log': 'write a log line', 'audit': 'record an audit entry'}
{'audit': 'record an audit entry'}
True 1
```
````

````{example} A key registered twice
```{code-block} python
from stratae.messaging.errors import DuplicateError
from stratae.messaging.event import pubsub
from stratae.messaging.registry import Registry

saved = pubsub(name="saved")
registry = Registry[str, str]()
registry.register(saved, "log", "write a log line")

try:
    registry.register(saved, "log", "write another")
except DuplicateError as error:
    print(error)
```
```{output}
'log' is already registered for 'saved'
```
````
"""

import threading
from collections.abc import Hashable, Mapping
from types import MappingProxyType

from stratae.messaging.errors import DuplicateError
from stratae.messaging.event import Named


class Registry[Key: Hashable, Call]:
    """
    Each event's calls, as a read-only map of keys to calls in the order they were registered.

    Reading an event's calls takes no lock. Registering and unregistering do, so two threads
    writing the same event never lose each other's calls.
    """

    __slots__ = ("_empty", "_lock", "_table")

    def __init__(self) -> None:
        """Make a registry with nothing registered."""
        self._lock = threading.Lock()
        self._table: dict[Named, Mapping[Key, Call]] = {}
        self._empty: Mapping[Key, Call] = MappingProxyType({})

    def calls(self, event: Named) -> Mapping[Key, Call]:
        """
        Return the event's calls, which are empty if nothing is registered for it.

        :param event: The event.
        :returns: Each key and its call, in the order they were registered, as a read-only map.
        """
        return self._table.get(event, self._empty)

    def events(self) -> tuple[Named, ...]:
        """
        Return every event with at least one call.

        :returns: The events, in the order each was first registered since it last had none.
        """
        with self._lock:
            return tuple(self._table)

    def register(self, event: Named, key: Key, call: Call) -> None:
        """
        Register the call for the event under the key, after its other calls.

        :param event: The event.
        :param key: What the call is registered under, unique for the event.
        :param call: The call.
        :raises DuplicateError: If the key is already registered for the event.
        """
        with self._lock:
            calls = self._table.get(event, self._empty)
            if key in calls:
                raise DuplicateError(_DUPLICATE.format(key, event.name))
            self._table[event] = MappingProxyType({**calls, key: call})

    def unregister(self, event: Named, key: Key) -> None:
        """
        Unregister the key from the event, doing nothing if it isn't registered.

        An event left with no calls is dropped, so the registry doesn't grow.

        :param event: The event.
        :param key: The key to unregister.
        """
        with self._lock:
            calls = self._table.get(event, self._empty)
            if key not in calls:
                return
            rest = {k: call for k, call in calls.items() if k != key}
            if rest:
                self._table[event] = MappingProxyType(rest)
            else:
                del self._table[event]

    def __len__(self) -> int:
        """How many events have calls."""
        return len(self._table)


_DUPLICATE = "{!r} is already registered for {!r}"
