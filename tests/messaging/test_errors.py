"""
Unit tests for the messaging errors.

This test suite verifies the following behaviors:

- MessagingError is an Exception carrying its message.
"""

import pytest

from stratae.messaging.errors import MessagingError


def test_messaging_error_is_an_exception() -> None:
    """
    MessagingError should be caught as an Exception, with its message.

    Given: A MessagingError with a message
    When: It's raised
    Then: Catching Exception catches it, with the message
    """
    # Act / Assert
    with pytest.raises(Exception, match="boom"):
        raise MessagingError("boom")
