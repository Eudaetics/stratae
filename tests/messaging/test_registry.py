"""
Unit tests for the registry.

This test suite verifies the following behaviors:

- A registry keeps each event's calls in registration order, and unregistering keeps the
  order of the rest.
- A registry gives an event's calls, or an empty map if nothing is registered.
- An event's calls are read-only, and a map a reader holds never changes, even as others
  write.
- A key registered twice for one event is refused, and the same key on another event is taken.
- DuplicateError is a MessagingError and a ValueError.
- Unregistering a missing key, or from an event with no calls, does nothing.
- A registry lists each event with calls, its length counts them, and unregistering an
  event's last key drops it.
- Registering, unregistering and reading take their arguments by keyword as well as position.
- A reader running beside a writer never sees a half-made state.
- Writers registering for one event at once never lose each other's calls.
"""

import threading

import pytest

from stratae.messaging.errors import DuplicateError, MessagingError
from stratae.messaging.event import pubsub, request
from stratae.messaging.registry import Registry


class _Saved:
    """An empty payload."""


class _Deleted:
    """Another empty payload."""


_SAVED = pubsub(_Saved, name="saved")
_DELETED = pubsub(_Deleted, name="deleted")


def test_calls_keep_registration_order() -> None:
    """
    A registry should keep an event's calls in the order they were registered.

    Given: A registry with three keys registered for one event
    When: The middle one is unregistered
    Then: The calls were in registration order, and the rest keep theirs
    """
    # Arrange
    registry = Registry[str, int]()
    registry.register(_SAVED, "a", 1)
    registry.register(_SAVED, "b", 2)
    registry.register(_SAVED, "c", 3)
    before = dict(registry.calls(_SAVED))

    # Act
    registry.unregister(_SAVED, "b")

    # Assert
    assert list(before.items()) == [("a", 1), ("b", 2), ("c", 3)]
    assert list(registry.calls(_SAVED).items()) == [("a", 1), ("c", 3)]


def test_a_registry_gives_each_events_calls() -> None:
    """
    A registry should give each event its own calls, and an empty map for an event without.

    Given: A registry with a key registered for one event
    When: Its calls and another event's are read
    Then: The first has its call, and the other is empty
    """
    # Arrange
    registry = Registry[str, str]()
    registry.register(_SAVED, "log", "write a log line")

    # Act / Assert
    assert registry.calls(_SAVED) == {"log": "write a log line"}
    assert registry.calls(_DELETED) == {}


def test_calls_are_read_only() -> None:
    """
    An event's calls, and the empty map of an event without, should refuse writes.

    Given: A registry with a key registered for saved
    When: The calls of saved and of deleted are written to
    Then: Each raises TypeError, and nothing changes
    """
    # Arrange
    registry = Registry[str, str]()
    registry.register(_SAVED, "log", "write a log line")
    saved = registry.calls(_SAVED)
    deleted = registry.calls(_DELETED)

    # Act / Assert
    with pytest.raises(TypeError, match="does not support item assignment"):
        saved["audit"] = "record an audit entry"  # pyright: ignore[reportIndexIssue]
    with pytest.raises(TypeError, match="does not support item assignment"):
        deleted["log"] = "write a log line"  # pyright: ignore[reportIndexIssue]
    assert registry.calls(_SAVED) == {"log": "write a log line"}
    assert registry.calls(_DELETED) == {}


def test_registering_a_key_twice_is_refused() -> None:
    """
    A key registered twice for one event should be refused, and taken on another event.

    Given: A registry with "log" registered for saved
    When: "log" is registered for saved again, and for deleted
    Then: The first raises DuplicateError with its message, and the second is taken
    """
    # Arrange
    registry = Registry[str, str]()
    registry.register(_SAVED, "log", "write a log line")

    # Act / Assert
    with pytest.raises(DuplicateError, match=r"^'log' is already registered for 'saved'$"):
        registry.register(_SAVED, "log", "write another")
    registry.register(_DELETED, "log", "write a log line")
    assert registry.calls(_SAVED) == {"log": "write a log line"}
    assert registry.calls(_DELETED) == {"log": "write a log line"}


def test_duplicate_error_is_a_messaging_error_and_a_value_error() -> None:
    """
    DuplicateError should be caught as a MessagingError and as a ValueError.

    Given: A DuplicateError
    When: It's raised twice
    Then: Catching MessagingError catches it, and so does catching ValueError
    """
    # Act / Assert
    with pytest.raises(MessagingError, match="boom"):
        raise DuplicateError("boom")
    with pytest.raises(ValueError, match="boom"):
        raise DuplicateError("boom")


def test_unregistering_a_missing_key_does_nothing() -> None:
    """
    Unregistering a missing key, or from an event with no calls, should do nothing.

    Given: A registry with one key registered for saved
    When: Another key is unregistered from saved, and a key from deleted
    Then: Saved keeps its calls, and deleted still has none
    """
    # Arrange
    registry = Registry[str, str]()
    registry.register(_SAVED, "log", "write a log line")

    # Act
    registry.unregister(_SAVED, "audit")
    registry.unregister(_DELETED, "log")

    # Assert
    assert registry.calls(_SAVED) == {"log": "write a log line"}
    assert registry.calls(_DELETED) == {}
    assert registry.events() == (_SAVED,)


def test_an_event_with_no_calls_leaves_events() -> None:
    """
    Unregistering an event's last key should drop the event, so the registry doesn't grow.

    Given: A registry with two keys on saved and one on deleted
    When: Each key is unregistered
    Then: Saved stays listed until its last key goes, and then nothing is listed or counted
    """
    # Arrange
    registry = Registry[str, str]()
    registry.register(_SAVED, "log", "write a log line")
    registry.register(_SAVED, "audit", "record an audit entry")
    registry.register(_DELETED, "log", "write a log line")

    # Act
    registry.unregister(_SAVED, "log")
    after_one = (registry.events(), len(registry))
    registry.unregister(_SAVED, "audit")
    after_saved = (registry.events(), len(registry))
    registry.unregister(_DELETED, "log")

    # Assert
    assert after_one == ((_SAVED, _DELETED), 2)
    assert after_saved == ((_DELETED,), 1)
    assert (registry.events(), len(registry)) == ((), 0)


def test_a_held_map_never_changes() -> None:
    """
    A map a reader holds should never change when others register or unregister.

    Given: The calls of saved, read with one key registered
    When: Another key is registered, and then the first unregistered
    Then: The map read first still holds only the first key
    """
    # Arrange
    registry = Registry[str, str]()
    registry.register(_SAVED, "log", "write a log line")
    held = registry.calls(_SAVED)

    # Act
    registry.register(_SAVED, "audit", "record an audit entry")
    registry.unregister(_SAVED, "log")

    # Assert
    assert held == {"log": "write a log line"}


def test_events_of_any_pattern_share_a_registry() -> None:
    """
    One registry should hold events of every pattern.

    Given: A pub/sub event and a request event
    When: A key is registered for each
    Then: Each has its own calls, and both are listed
    """
    # Arrange
    registry = Registry[str, str]()
    priced = request(int, reply=str)

    # Act
    registry.register(_SAVED, "log", "write a log line")
    registry.register(priced, "price", "look up a price")

    # Assert
    assert registry.calls(priced) == {"price": "look up a price"}
    assert registry.calls(_SAVED) == {"log": "write a log line"}
    assert registry.events() == (_SAVED, priced)


def test_arguments_can_be_given_by_keyword() -> None:
    """
    Registering, unregistering and reading should take their arguments by keyword.

    Given: A registry
    When: A key is registered, read and unregistered, each by keyword
    Then: Each acts as it does by position
    """
    # Arrange
    registry = Registry[str, str]()

    # Act
    registry.register(event=_SAVED, key="log", call="write a log line")
    registered = dict(registry.calls(event=_SAVED))
    registry.unregister(event=_SAVED, key="log")

    # Assert
    assert registered == {"log": "write a log line"}
    assert registry.calls(event=_SAVED) == {}


def test_readers_never_see_half_made_state() -> None:
    """
    A reader iterating beside a writer should only see complete maps.

    Given: A writer registering keys 0 to 499 in order, then unregistering them in order
    When: A reader iterates the calls throughout
    Then: No iteration fails, and each is a run of consecutive keys, each with its own call
    """
    # Arrange
    registry = Registry[int, int]()
    count = 500
    done = threading.Event()
    torn: list[list[tuple[int, int]]] = []
    failures: list[RuntimeError] = []

    def write() -> None:
        for key in range(count):
            registry.register(_SAVED, key, key)
        for key in range(count):
            registry.unregister(_SAVED, key)
        done.set()

    def read() -> None:
        while not done.is_set():
            try:
                pairs = list(registry.calls(_SAVED).items())
            except RuntimeError as error:
                failures.append(error)
                continue
            keys = [key for key, _ in pairs]
            run = list(range(keys[0], keys[0] + len(keys))) if keys else []
            if keys != run or any(key != call for key, call in pairs):
                torn.append(pairs)

    writer = threading.Thread(target=write)
    reader = threading.Thread(target=read)

    # Act
    reader.start()
    writer.start()
    writer.join()
    reader.join()

    # Assert
    assert failures == []
    assert torn == []
    assert registry.calls(_SAVED) == {}


def test_concurrent_writers_lose_nothing() -> None:
    """
    Threads registering for one event at once should keep every call.

    Given: Eight writers, each registering 1,000 keys of its own for one event
    When: They run at once
    Then: The event has all 8,000 keys
    """
    # Arrange
    registry = Registry[int, int]()
    writers = 8
    each = 1_000

    def write(start: int) -> None:
        for key in range(start, start + each):
            registry.register(_SAVED, key, key)

    threads = [threading.Thread(target=write, args=(n * each,)) for n in range(writers)]

    # Act
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    # Assert
    assert sorted(registry.calls(_SAVED)) == list(range(writers * each))
