"""Transactions: where emits made inside one are held until it ends without error."""

from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar

from stratae.callables import awaitable


class Transaction:
    """Holds releases until it ends."""

    __slots__ = ("_ended", "_held")

    def __init__(self) -> None:
        """Make an open transaction holding nothing."""
        self._held: list[Callable[[], object]] = []
        self._ended = False

    def after_commit(self, release: Callable[[], object], /) -> None:
        """Hold the release until the transaction commits, refusing it once it has ended."""
        if self._ended:
            raise RuntimeError(_ENDED)
        self._held.append(release)

    def end(self) -> None:
        """End the transaction, so it holds nothing more."""
        self._ended = True

    def held(self) -> Sequence[Callable[[], object]]:
        """Return what's held, in the order held."""
        return self._held


class AsyncTransaction:
    """Holds sync and awaited releases until it ends."""

    __slots__ = ("_ended", "_held")

    def __init__(self) -> None:
        """Make an open transaction holding nothing."""
        self._held: list[Callable[[], Awaitable[object]]] = []
        self._ended = False

    def after_commit(self, release: Callable[[], object], /) -> None:
        """Hold the release until the transaction commits, refusing it once it has ended."""
        if self._ended:
            raise RuntimeError(_ENDED)
        self._held.append(awaitable(release))

    def async_after_commit(self, release: Callable[[], Awaitable[object]], /) -> None:
        """Hold the release, to be awaited when the transaction commits, refusing it once ended."""
        if self._ended:
            raise RuntimeError(_ENDED)
        self._held.append(release)

    def end(self) -> None:
        """End the transaction, so it holds nothing more."""
        self._ended = True

    def held(self) -> Sequence[Callable[[], Awaitable[object]]]:
        """Return what's held, in the order held."""
        return self._held


def release(held: Sequence[Callable[[], object]], /) -> None:
    """Call each release in order, then raise every failure together."""
    failures: list[Exception] = []
    for each in held:
        try:
            each()
        except Exception as error:
            failures.append(error)
    if failures:
        raise ExceptionGroup(_RELEASE_FAILED, failures)


async def async_release(held: Sequence[Callable[[], Awaitable[object]]], /) -> None:
    """Await each release in order, then raise every failure together."""
    failures: list[Exception] = []
    for each in held:
        try:
            await each()
        except Exception as error:
            failures.append(error)
    if failures:
        raise ExceptionGroup(_RELEASE_FAILED, failures)


_open: ContextVar[Transaction | AsyncTransaction | None] = ContextVar(
    "stratae.messaging.transaction", default=None
)


@contextmanager
def _opened[Opened: Transaction | AsyncTransaction](opened: Opened, /) -> Generator[Opened]:
    """Make the transaction the open one for the block, and end it when the block exits."""
    token = _open.set(opened)
    try:
        yield opened
    finally:
        _open.reset(token)
        opened.end()


def _commit(
    outer: Transaction | AsyncTransaction | None, held: Sequence[Callable[[], object]], /
) -> None:
    """Hand what's held to the outer transaction, or release it if there's none."""
    if outer is None:
        release(held)
    else:
        for each in held:
            outer.after_commit(each)


async def _async_commit(
    outer: AsyncTransaction | None, held: Sequence[Callable[[], Awaitable[object]]], /
) -> None:
    """Hand what's held to the outer transaction, or await it if there's none."""
    if outer is None:
        await async_release(held)
    else:
        for each in held:
            outer.async_after_commit(each)


@contextmanager
def transaction() -> Generator[Transaction]:
    """
    Open a transaction for the block.

    When the block ends without error, its releases go to the outer transaction, or are
    released if there's none. When it raises, they're dropped.
    """
    outer = _open.get()
    with _opened(Transaction()) as opened:
        yield opened
    _commit(outer, opened.held())


@asynccontextmanager
async def async_transaction() -> AsyncGenerator[AsyncTransaction]:
    """
    Open an async transaction for the block, refusing one inside a sync transaction.

    When the block ends without error, its releases go to the outer transaction, or are
    awaited if there's none. When it raises, they're dropped.
    """
    outer = require_async(_open.get())
    with _opened(AsyncTransaction()) as opened:
        yield opened
    await _async_commit(outer, opened.held())


def open_transaction() -> Transaction | AsyncTransaction | None:
    """Return the open transaction, or `None` if none is open."""
    return _open.get()


def require_async(opened: Transaction | AsyncTransaction | None, /) -> AsyncTransaction | None:
    """Return the transaction if it's async or `None`, refusing a sync one."""
    if isinstance(opened, Transaction):
        raise TypeError(_SYNC_TRANSACTION)
    return opened


_ENDED = "the transaction has ended, so it can't hold anything more"
_RELEASE_FAILED = "releasing sends held until the transaction ended failed"
_SYNC_TRANSACTION = (
    "the transaction is sync, so it can't await what's held in it; open it with async_transaction()"
)
