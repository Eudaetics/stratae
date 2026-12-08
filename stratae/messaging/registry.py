"""The dispatch table: each event's calls, as a map of keys to calls."""

import threading
from collections.abc import Hashable, Mapping
from types import MappingProxyType

from stratae.messaging.errors import DuplicateError
from stratae.messaging.event import Named


class Registry[Key: Hashable, Call]:
    """Each event's calls, as a read-only map of keys to calls in the order they were registered."""

    __slots__ = ("_empty", "_lock", "_table")

    def __init__(self) -> None:
        """Make a registry with nothing registered."""
        self._lock = threading.Lock()
        self._table: dict[Named, Mapping[Key, Call]] = {}
        self._empty: Mapping[Key, Call] = MappingProxyType({})

    def calls(self, event: Named) -> Mapping[Key, Call]:
        """Return the event's calls, which are empty if nothing is registered for it."""
        return self._table.get(event, self._empty)

    def events(self) -> tuple[Named, ...]:
        """Return every event with at least one call."""
        with self._lock:
            return tuple(self._table)

    def register(self, event: Named, key: Key, call: Call) -> None:
        """Register the call for the event under the key, after its other calls."""
        with self._lock:
            calls = self._table.get(event, self._empty)
            if key in calls:
                raise DuplicateError(_DUPLICATE.format(key, event.name))
            self._table[event] = MappingProxyType({**calls, key: call})

    def unregister(self, event: Named, key: Key) -> None:
        """Unregister the key from the event, doing nothing if it isn't registered."""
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
