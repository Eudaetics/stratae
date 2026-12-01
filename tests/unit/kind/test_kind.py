"""
Unit tests for Kind, SYNC and ASYNC.

This test suite verifies the following behaviors:

- SYNC doesn't await, and ASYNC does.
- A Kind holds the fact awaits and nothing else, and it's immutable.
- Kinds with the same facts are equal.
- stratae.kind imports nothing from Stratae's other modules.
- stratae.events gives the same Kind, SYNC and ASYNC.
"""

import ast
import dataclasses
from pathlib import Path

import pytest

import stratae.events
import stratae.kind
from stratae.kind import ASYNC, SYNC, Kind


def test_sync_and_async_kinds():
    """
    SYNC shouldn't await, and ASYNC should.

    Given: SYNC and ASYNC
    When: Whether each awaits is read
    Then: SYNC doesn't, and ASYNC does
    """
    # Assert
    assert SYNC.awaits is False
    assert ASYNC.awaits is True


def test_kind_holds_only_facts_and_is_immutable():
    """
    A Kind should hold its facts alone, and be immutable.

    Given: The Kind class and SYNC
    When: Its fields are listed, and one is assigned
    Then: awaits is its only field, and assigning it raises FrozenInstanceError
    """
    # Act / Assert
    assert [f.name for f in dataclasses.fields(Kind)] == ["awaits"]
    with pytest.raises(dataclasses.FrozenInstanceError):
        SYNC.awaits = True  # pyright: ignore[reportAttributeAccessIssue]


def test_kinds_with_the_same_facts_are_equal():
    """
    A kind defined by its facts should equal the built-in kind with the same facts.

    Given: Kinds built with awaits true and false
    When: They're compared with ASYNC and SYNC
    Then: Each equals the one with the same facts
    """
    # Assert
    assert Kind(awaits=True) == ASYNC
    assert Kind(awaits=False) == SYNC


def test_kind_module_imports_nothing_from_stratae():
    """
    stratae.kind should import nothing from Stratae's other modules.

    Given: The source of stratae.kind
    When: Its imports are read
    Then: None of them is from stratae
    """
    # Arrange
    tree = ast.parse(Path(stratae.kind.__file__).read_text())

    # Act
    imported = {
        node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
    } | {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }

    # Assert
    assert not {name for name in imported if name.split(".")[0] == "stratae"}


def test_events_gives_the_same_kinds():
    """
    stratae.events should give the same Kind, SYNC and ASYNC as stratae.kind.

    Given: stratae.events and stratae.kind
    When: Kind, SYNC and ASYNC are read from each
    Then: They're the same objects
    """
    # Assert
    assert stratae.events.Kind is Kind
    assert stratae.events.SYNC is SYNC
    assert stratae.events.ASYNC is ASYNC
