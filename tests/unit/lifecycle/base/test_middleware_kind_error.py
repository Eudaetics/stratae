"""
Unit tests for MiddlewareKindError.

This test suite verifies the following behaviors:

- It's a LifecycleConfigurationError and a TypeError.
- It survives pickle and copy with its middleware, kind and message.
"""

import copy
import pickle
from collections.abc import Callable

import pytest

from stratae.lifecycle.exceptions import LifecycleConfigurationError, MiddlewareKindError


def _pickled[E: BaseException](error: E) -> E:
    """Pickle the error and load it back."""
    return pickle.loads(pickle.dumps(error))  # noqa: S301


def _refused() -> None:
    """Stand in for a middleware that isn't a generator function."""


@pytest.mark.parametrize("base", [LifecycleConfigurationError, TypeError])
def test_is_caught_as(base: type[Exception]) -> None:
    """
    MiddlewareKindError should be caught as a configuration error or a type error.

    Given: A MiddlewareKindError
    When: It's raised
    Then: A handler for the base catches it
    """
    with pytest.raises(base):
        raise MiddlewareKindError(_refused, "a generator function")


@pytest.mark.parametrize("rebuild", [_pickled, copy.copy], ids=["pickle", "copy"])
def test_survives_pickle_and_copy(
    rebuild: Callable[[MiddlewareKindError], MiddlewareKindError],
) -> None:
    """
    MiddlewareKindError should come back with the same middleware, kind and message.

    Given: A MiddlewareKindError refusing a module-level function
    When: It's pickled and unpickled, or copied
    Then: It comes back with the same middleware, kind and message
    """
    # Arrange
    error = MiddlewareKindError(_refused, "a generator function")

    # Act
    again = rebuild(error)

    # Assert
    assert isinstance(again, MiddlewareKindError)
    assert again.middleware is _refused
    assert again.wanted == "a generator function"
    assert str(again) == str(error)
