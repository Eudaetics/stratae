"""
Unit tests for transactions.

This test suite verifies the following behaviors:

- release calls each release once, in order.
- release calls every release even when some fail, then raises every failure as one
  ExceptionGroup.
- async_release awaits each release once, in order.
- async_release awaits every release even when some fail, then raises every failure as one
  ExceptionGroup.
- A transaction ending without error releases what it held, in the order held.
- An async transaction awaits sync and awaited releases in one order.
- A transaction ending in an error drops what it held, and the error propagates.
- A release runs after its transaction has closed.
- A nested transaction ending without error hands its releases to the outer one, which
  releases them when it ends, in the order they reached it.
- A nested transaction ending in an error drops its releases, and the outer one still
  releases its own.
- A sync transaction nested in an async one hands its releases up, and so does a nested
  async transaction.
- An async transaction can't be opened inside a sync one.
- A hold on a transaction that has ended is refused, whether it ended without error or
  raised, by either kind of hold on an async transaction.
- The open transaction is the innermost, and the outer one is open again once the inner
  block exits.
- With no transaction open, open_transaction gives None.
- require_async gives back None or an async transaction, and refuses a sync one.
"""

import asyncio
from collections.abc import Awaitable, Callable

import pytest

from stratae.messaging.transactions import (
    AsyncTransaction,
    async_release,
    async_transaction,
    open_transaction,
    release,
    require_async,
    transaction,
)

_RELEASE_FAILED = "releasing sends held until the transaction ended failed (2 sub-exceptions)"
_ENDED = r"^the transaction has ended, so it can't hold anything more$"
_SYNC_REFUSAL = (
    r"^the transaction is sync, so it can't await what's held in it; "
    r"open it with async_transaction\(\)$"
)


class _Failed(Exception):
    """Raised inside a transaction's block to end it in an error."""


def _hold_then_fail(called: list[str], name: str, /) -> None:
    """Open a transaction, hold a release that appends the name, then raise."""
    with transaction() as opened:
        opened.after_commit(lambda: called.append(name))
        raise _Failed


def _raises(error: Exception, /) -> Callable[[], None]:
    """Return a release that raises the error."""

    def raising() -> None:
        raise error

    return raising


def test_release_calls_each_in_order() -> None:
    """
    Calling release should call each release once, in order.

    Given: Three releases
    When: release is called with them
    Then: Each was called once, in order
    """
    # Arrange
    called: list[int] = []
    held = [lambda number=number: called.append(number) for number in (1, 2, 3)]

    # Act
    release(held)

    # Assert
    assert called == [1, 2, 3]


def test_release_calls_every_release_then_raises_every_failure() -> None:
    """
    Calling release should call every release, then raise every failure together.

    Given: A failing release, a passing one, then another failing one
    When: release is called with them
    Then: The passing one ran, and one ExceptionGroup holds both failures in order
    """
    # Arrange
    called: list[int] = []
    first, second = ValueError("first"), KeyError("second")

    # Act
    with pytest.raises(ExceptionGroup) as caught:
        release([_raises(first), lambda: called.append(1), _raises(second)])

    # Assert
    assert called == [1]
    assert str(caught.value) == _RELEASE_FAILED
    assert caught.value.exceptions == (first, second)


async def test_async_release_awaits_each_in_order() -> None:
    """
    async_release should await each release once, in order.

    Given: Three awaited releases
    When: async_release is awaited with them
    Then: Each ran once, in order
    """
    # Arrange
    called: list[int] = []

    def appends(number: int, /) -> Callable[[], Awaitable[None]]:
        async def awaited() -> None:
            await asyncio.sleep(0)
            called.append(number)

        return awaited

    # Act
    await async_release([appends(1), appends(2), appends(3)])

    # Assert
    assert called == [1, 2, 3]


async def test_async_release_awaits_every_release_then_raises_every_failure() -> None:
    """
    async_release should await every release, then raise every failure together.

    Given: A failing awaited release, a passing one, then another failing one
    When: async_release is awaited with them
    Then: The passing one ran, and one ExceptionGroup holds both failures in order
    """
    # Arrange
    called: list[int] = []
    first, second = ValueError("first"), KeyError("second")

    def failing(error: Exception, /) -> Callable[[], Awaitable[None]]:
        async def awaited() -> None:
            await asyncio.sleep(0)
            raise error

        return awaited

    async def passing() -> None:
        await asyncio.sleep(0)
        called.append(1)

    # Act
    with pytest.raises(ExceptionGroup) as caught:
        await async_release([failing(first), passing, failing(second)])

    # Assert
    assert called == [1]
    assert str(caught.value) == _RELEASE_FAILED
    assert caught.value.exceptions == (first, second)


def test_a_transaction_ending_without_error_releases_what_it_held() -> None:
    """
    A transaction ending without error should release what it held, in the order held.

    Given: A transaction holding three releases
    When: Its block ends without error
    Then: Each was called once, in the order held
    """
    # Arrange
    called: list[int] = []

    # Act
    with transaction() as opened:
        for number in (1, 2, 3):
            opened.after_commit(lambda number=number: called.append(number))

    # Assert
    assert called == [1, 2, 3]


async def test_an_async_transaction_runs_sync_and_awaited_releases_in_one_order() -> None:
    """
    An async transaction should run sync and awaited releases in the order they were held.

    Given: An async transaction holding a sync release, an awaited one, then another sync one
    When: Its block ends without error
    Then: Each ran once, in the order held
    """
    # Arrange
    called: list[str] = []

    async def awaited() -> None:
        await asyncio.sleep(0)
        called.append("awaited")

    # Act
    async with async_transaction() as opened:
        opened.after_commit(lambda: called.append("first"))
        opened.async_after_commit(awaited)
        opened.after_commit(lambda: called.append("last"))

    # Assert
    assert called == ["first", "awaited", "last"]


def test_a_transaction_ending_in_an_error_drops_what_it_held() -> None:
    """
    A transaction ending in an error should drop what it held, and let the error through.

    Given: A transaction holding a release
    When: Its block raises
    Then: The error propagated, and the release wasn't called
    """
    # Arrange
    called: list[str] = []

    # Act
    with pytest.raises(_Failed):
        _hold_then_fail(called, "held")

    # Assert
    assert called == []


def test_a_release_runs_after_its_transaction_closed() -> None:
    """
    A release should run once its transaction has closed.

    Given: A transaction holding a release that reads the open transaction
    When: Its block ends without error
    Then: No transaction was open while the release ran
    """
    # Arrange
    seen: list[object] = []

    # Act
    with transaction() as opened:
        opened.after_commit(lambda: seen.append(open_transaction()))

    # Assert
    assert seen == [None]


def test_a_nested_transaction_hands_its_releases_to_the_outer_one() -> None:
    """
    A nested transaction should hand its releases to the outer one, to run when it ends.

    Given: A transaction holding a release, one inside it holding another, then a third held outside
    When: The inner block ends, then the outer one
    Then: Nothing ran when the inner ended; the outer ran all three in the order they reached it
    """
    # Arrange
    called: list[str] = []

    # Act
    with transaction() as outer:
        outer.after_commit(lambda: called.append("before"))
        with transaction() as inner:
            inner.after_commit(lambda: called.append("inner"))
        handed = list(called)
        outer.after_commit(lambda: called.append("after"))

    # Assert
    assert handed == []
    assert called == ["before", "inner", "after"]


def test_a_nested_transaction_ending_in_an_error_drops_its_releases() -> None:
    """
    A nested transaction ending in an error should drop its releases, not the outer one's.

    Given: A transaction holding a release, and one inside it holding another
    When: The inner block raises, the error is caught, and the outer block ends
    Then: Only the outer release ran
    """
    # Arrange
    called: list[str] = []

    # Act
    with transaction() as outer:
        outer.after_commit(lambda: called.append("outer"))
        with pytest.raises(_Failed):
            _hold_then_fail(called, "inner")

    # Assert
    assert called == ["outer"]


async def test_a_sync_transaction_nested_in_an_async_one_hands_its_releases_up() -> None:
    """
    A sync transaction inside an async one should hand its releases up, to be awaited.

    Given: An async transaction, and a sync one inside it holding a release
    When: The inner block ends, then the outer one
    Then: The release ran once, when the outer ended
    """
    # Arrange
    called: list[str] = []

    # Act
    async with async_transaction():
        with transaction() as inner:
            inner.after_commit(lambda: called.append("inner"))
        handed = list(called)

    # Assert
    assert (handed, called) == ([], ["inner"])


async def test_a_nested_async_transaction_hands_its_releases_up() -> None:
    """
    An async transaction inside another should hand its awaited releases up.

    Given: An async transaction, and an async one inside it holding an awaited release
    When: The inner block ends, then the outer one
    Then: The release ran once, when the outer ended
    """
    # Arrange
    called: list[str] = []

    async def awaited() -> None:
        await asyncio.sleep(0)
        called.append("inner")

    # Act
    async with async_transaction():
        async with async_transaction() as inner:
            inner.async_after_commit(awaited)
        handed = list(called)

    # Assert
    assert (handed, called) == ([], ["inner"])


async def test_an_async_transaction_inside_a_sync_one_is_refused() -> None:
    """
    An async transaction shouldn't open inside a sync one, which couldn't await what it hands up.

    Given: A sync transaction open
    When: An async transaction is opened inside it
    Then: A RuntimeError says to open the outer one as async
    """
    # Act / Assert
    with transaction(), pytest.raises(TypeError, match=_SYNC_REFUSAL):
        async with async_transaction():
            pass


def test_a_hold_on_an_ended_transaction_is_refused() -> None:
    """
    A transaction that has ended should refuse a hold.

    Given: A transaction whose block has ended without error
    When: A release is held on it
    Then: A RuntimeError says it has ended
    """
    # Arrange
    with transaction() as opened:
        pass

    # Act / Assert
    with pytest.raises(RuntimeError, match=_ENDED):
        opened.after_commit(lambda: None)


def test_a_hold_on_a_transaction_ended_by_an_error_is_refused() -> None:
    """
    A transaction whose block raised should refuse a hold.

    Given: A transaction whose block has raised
    When: A release is held on it
    Then: A RuntimeError says it has ended
    """
    # Arrange
    with pytest.raises(_Failed), transaction() as opened:
        raise _Failed

    # Act / Assert
    with pytest.raises(RuntimeError, match=_ENDED):
        opened.after_commit(lambda: None)


async def _awaited() -> None:
    """Do nothing, awaited."""
    await asyncio.sleep(0)


def _hold_sync(opened: AsyncTransaction, /) -> None:
    """Hold a sync release on the transaction."""
    opened.after_commit(lambda: None)


def _hold_awaited(opened: AsyncTransaction, /) -> None:
    """Hold an awaited release on the transaction."""
    opened.async_after_commit(_awaited)


@pytest.mark.parametrize(
    "hold", [_hold_sync, _hold_awaited], ids=["after_commit", "async_after_commit"]
)
async def test_a_hold_on_an_ended_async_transaction_is_refused(
    hold: Callable[[AsyncTransaction], None],
) -> None:
    """
    An async transaction that has ended should refuse a hold of either kind.

    Given: An async transaction whose block has ended without error
    When: A release is held on it
    Then: A RuntimeError says it has ended
    """
    # Arrange
    async with async_transaction() as opened:
        pass

    # Act / Assert
    with pytest.raises(RuntimeError, match=_ENDED):
        hold(opened)


async def test_the_open_transaction_is_the_innermost() -> None:
    """
    The open transaction should be the innermost, and the outer one once the inner block exits.

    Given: A sync transaction opened inside an async one
    When: The open transaction is read inside the inner block, then after it
    Then: It's the inner transaction, then the outer one
    """
    # Act
    async with async_transaction() as outer:
        with transaction() as inner:
            inside = open_transaction()
        after = open_transaction()

    # Assert
    assert (inside, after) == (inner, outer)


def test_no_open_transaction_is_none() -> None:
    """
    With no transaction open, the open transaction should be None.

    Given: No transaction open
    When: open_transaction is called
    Then: It gives None
    """
    # Act / Assert
    assert open_transaction() is None


def test_require_async_gives_back_none() -> None:
    """
    require_async should give back None.

    Given: No transaction
    When: require_async is called with None
    Then: It gives None
    """
    # Act / Assert
    assert require_async(None) is None


async def test_require_async_gives_back_an_async_transaction() -> None:
    """
    require_async should give back an async transaction.

    Given: An async transaction
    When: require_async is called with it
    Then: It gives the same transaction
    """
    # Arrange
    async with async_transaction() as opened:
        # Act
        given = require_async(opened)

    # Assert
    assert given is opened


def test_require_async_refuses_a_sync_transaction() -> None:
    """
    require_async should refuse a sync transaction.

    Given: A sync transaction
    When: require_async is called with it
    Then: A TypeError says to open an async transaction
    """
    # Arrange
    with transaction() as opened, pytest.raises(TypeError, match=_SYNC_REFUSAL):
        # Act / Assert
        require_async(opened)
