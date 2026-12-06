"""
Unit tests for the registry.

This test suite verifies the following behaviors:

- A registry keeps each event's handlers in registration order, and unregistering keeps the
  order of the rest.
- A registry gives an event's handlers, or empty ones if nothing is registered.
- A key registered twice for one event is refused, and the same key on another event is taken.
- Unregistering a missing key, or from an event with no handlers, does nothing.
- A registry's length counts the events with handlers, and unregistering an event's last key
  drops it.
- A map a reader holds never changes, even as others write.
- A reader running beside a writer never sees a half-made state.
- Writers registering for one event at once never lose each other's handlers.
"""

import threading

import pytest

from stratae.messaging.errors import DuplicateError, MessagingError
from stratae.messaging.event import pubsub, request
from stratae.messaging.registry import Registry

_SAVED = pubsub(name="saved")
_DELETED = pubsub(name="deleted")


def test_handlers_keep_registration_order() -> None:
    """
    A registry should keep an event's handlers in the order they were registered.

    Given: A registry with three keys registered for one event
    When: The middle one is unregistered
    Then: The handlers were in registration order, and the rest keep theirs
    """
    # Arrange
    registry = Registry[str, int]()
    registry.register(_SAVED, "a", 1)
    registry.register(_SAVED, "b", 2)
    registry.register(_SAVED, "c", 3)
    before = dict(registry.handlers(_SAVED))

    # Act
    registry.unregister(_SAVED, "b")

    # Assert
    assert list(before.items()) == [("a", 1), ("b", 2), ("c", 3)]
    assert list(registry.handlers(_SAVED).items()) == [("a", 1), ("c", 3)]


def test_a_registry_gives_each_events_handlers() -> None:
    """
    A registry should give each event its own handlers, and empty ones for an event without.

    Given: A registry with a key registered for one event
    When: Its handlers and another event's are read
    Then: The first has its call, and the other is empty
    """
    # Arrange
    registry = Registry[str, str]()
    registry.register(_SAVED, "log", "write a log line")

    # Act / Assert
    assert registry.handlers(_SAVED) == {"log": "write a log line"}
    assert registry.handlers(_DELETED) == {}


def test_a_key_registered_twice_is_refused() -> None:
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
    assert registry.handlers(_SAVED) == {"log": "write a log line"}
    assert registry.handlers(_DELETED) == {"log": "write a log line"}


def test_duplicate_error_is_a_messaging_error() -> None:
    """
    DuplicateError should be caught as a MessagingError.

    Given: A DuplicateError
    When: It's raised
    Then: Catching MessagingError catches it
    """
    # Act / Assert
    with pytest.raises(MessagingError, match="boom"):
        raise DuplicateError("boom")


def test_unregistering_what_isnt_registered_does_nothing() -> None:
    """
    Unregistering a missing key, or from an event with no handlers, should do nothing.

    Given: A registry with one key registered for saved
    When: Another key is unregistered from saved, and a key from deleted
    Then: Saved keeps its handlers, and deleted still has none
    """
    # Arrange
    registry = Registry[str, str]()
    registry.register(_SAVED, "log", "write a log line")

    # Act
    registry.unregister(_SAVED, "audit")
    registry.unregister(_DELETED, "log")

    # Assert
    assert registry.handlers(_SAVED) == {"log": "write a log line"}
    assert registry.handlers(_DELETED) == {}
    assert len(registry) == 1


def test_unregistering_the_last_key_drops_the_event() -> None:
    """
    Unregistering an event's last key should drop the event, so the registry doesn't grow.

    Given: A registry with two keys on saved and one on deleted
    When: Each key is unregistered
    Then: Saved stays until its last key goes, and then nothing is held
    """
    # Arrange
    registry = Registry[str, str]()
    registry.register(_SAVED, "log", "write a log line")
    registry.register(_SAVED, "audit", "record an audit entry")
    registry.register(_DELETED, "log", "write a log line")

    # Act
    registry.unregister(_SAVED, "log")
    after_one = len(registry)
    registry.unregister(_SAVED, "audit")
    registry.unregister(_DELETED, "log")

    # Assert
    assert after_one == 2
    assert len(registry) == 0


def test_a_held_map_never_changes() -> None:
    """
    A map a reader holds should never change when others register or unregister.

    Given: The handlers of saved, read with one key registered
    When: Another key is registered, and then the first unregistered
    Then: The map read first still holds only the first key
    """
    # Arrange
    registry = Registry[str, str]()
    registry.register(_SAVED, "log", "write a log line")
    held = registry.handlers(_SAVED)

    # Act
    registry.register(_SAVED, "audit", "record an audit entry")
    registry.unregister(_SAVED, "log")

    # Assert
    assert held == {"log": "write a log line"}


def test_events_and_signals_of_any_pattern_share_a_registry() -> None:
    """
    One registry should hold events and signals of every pattern.

    Given: A pub/sub signal and a request event
    When: A key is registered for each
    Then: Each has its own handlers
    """
    # Arrange
    registry = Registry[str, str]()
    priced = request(int, reply=str)

    # Act
    registry.register(_SAVED, "log", "write a log line")
    registry.register(priced, "price", "look up a price")

    # Assert
    assert registry.handlers(priced) == {"price": "look up a price"}
    assert registry.handlers(_SAVED) == {"log": "write a log line"}


def test_a_reader_never_sees_a_half_made_state() -> None:
    """
    A reader iterating beside a writer should only see complete maps.

    Given: A writer registering keys 0 to 499 in order, then unregistering them in order
    When: A reader iterates the handlers throughout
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
                pairs = list(registry.handlers(_SAVED).items())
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
    assert registry.handlers(_SAVED) == {}


def test_writers_never_lose_each_others_handlers() -> None:
    """
    Threads registering for one event at once should keep every handler.

    Given: Four writers, each registering 200 keys of its own for one event
    When: They run at once
    Then: The event has all 800 keys
    """
    # Arrange
    registry = Registry[int, int]()
    writers = 4
    each = 200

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
    assert sorted(registry.handlers(_SAVED)) == list(range(writers * each))
