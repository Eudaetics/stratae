"""
Run collections of zero-argument checks, raising or gathering their failures.

A check is a zero-argument callable that returns `None` to pass and raises to fail. An async
check resolves to `None` the same way. A check that returns anything else is refused with
{py:exc}`CheckResultError`, since a check written as a predicate, such as
`lambda: user.is_admin`, would otherwise always pass. {py:func}`that` makes a check from a
predicate, given the error to raise when it's false.

{py:func}`check` runs sync checks, {py:func}`check_async` runs sync or async ones, and
{py:func}`require` runs them before a decorated function. {py:func}`any_of` and
{py:func}`all_of` nest groups. The `mode` keyword controls failure handling:

* `"all"` (default): raise the first failure.
* `"gather"`: run every check, then raise all failures as a {py:exc}`CheckFailures` group.
* `"any"`: pass on the first success; raise all failures if none succeed.


````{example} Using require to check authorization
```{code-block} python
from types import SimpleNamespace
from stratae.checks import all_of, require

user = SimpleNamespace(id=7, is_admin=False)
resource = SimpleNamespace(id=101, owner_id=7, archived=True)

def is_admin():
    assert user.is_admin, "not an admin"

def is_owner():
    assert resource.owner_id == user.id, "not the owner"

def not_archived():
    assert not resource.archived, "resource is archived"

@require(is_admin, all_of(is_owner, not_archived), mode="any")
def delete_resource(resource_id: int):
    print(f"Deleting resource: {resource_id}")

try:
    delete_resource(resource.id)
except ExceptionGroup as exc:
    print("Access denied:", exc.exceptions[-1])
```
```{output}
Access denied: resource is archived
```
````
"""

from collections.abc import Awaitable, Callable, Sequence
from functools import wraps
from inspect import isawaitable
from types import CoroutineType
from typing import Literal, Self, overload

from stratae.callables import AsyncFn, SyncFn, is_async_callable

type CheckMode = Literal["all", "gather", "any"]

type _Check = Callable[[], Awaitable[None] | None]
"""A check: returns `None` to pass, or on async paths an awaitable resolving to it."""


class CheckFailures(ExceptionGroup[Exception]):
    """Raised with every failure, in "gather" mode, or "any" mode when no check passes."""

    def __new__(cls, label: str, failures: Sequence[Exception]) -> Self:
        """
        Group the failures of the checks a function ran.

        :param label: The function that ran the checks.
        :param failures: The checks' failures.
        """
        return super().__new__(cls, f"Failures in {label}", failures)

    def __init__(self, label: str, failures: Sequence[Exception]) -> None:
        """Group the failures of the checks a function ran."""
        super().__init__(f"Failures in {label}", failures)


class CheckResultError(TypeError):
    """
    Raised when a check returns, or resolves to, something other than `None`.

    A check passes by returning `None` and fails by raising, so a returned value is ignored.
    A check returning `False` would pass, so any value is refused instead. The message points
    to {py:func}`that`, which makes a check from a predicate.
    """

    def __init__(self, fn: Callable[[], object], result: object) -> None:
        """
        Name the check and what it returned.

        :param fn: The check.
        :param result: What it returned, or resolved to.
        """
        super().__init__(
            f"{fn!r} returned {result!r}; a check returns None to pass and raises to fail. "
            "To check a predicate, wrap it: that(predicate, error)"
        )


class AwaitableCheckError(TypeError):
    """Raised when {py:func}`check` runs a check that returns an awaitable."""

    def __init__(self, fn: Callable[[], object]) -> None:
        """:param fn: The check."""
        super().__init__(f"{fn!r} returned an awaitable; use check_async() instead.")


class AsyncCheckOnSyncError(TypeError):
    """Raised when {py:func}`require` is given async checks for a sync function."""

    def __init__(self, fn: Callable[..., object], count: int) -> None:
        """
        Describe the sync function and its async checks.

        :param fn: The sync function.
        :param count: How many of its checks are async.
        """
        super().__init__(
            f"require() got {count} async check(s) but {fn!r} is sync; "
            "an async check cannot run from inside a sync function"
        )


class NoChecksError(TypeError):
    """Raised when {py:func}`any_of` or {py:func}`all_of` is given no checks to combine."""

    def __init__(self, name: str) -> None:
        """:param name: The function given no checks."""
        super().__init__(
            f"{name}() was given no checks, so what it makes would always pass. "
            "If that's intended, pass allow_empty=True"
        )


def check(*checks: _Check, mode: CheckMode = "all") -> None:
    """
    Run sync checks in order.

    :param checks: Zero-argument sync callables returning `None` to pass, raising to fail.
    :param mode: `"all"`, `"gather"`, or `"any"`; see the module docs.
    :raises Exception: The first failure, in "all" mode.
    :raises AwaitableCheckError: If a check returns an awaitable; use {py:func}`check_async`.
    :raises CheckResultError: If a check returns anything else but `None`, whatever the mode.
    :raises CheckFailures: All failures, in "gather" mode, or "any" mode if every check fails.
    """
    exceptions: list[Exception] = []
    for fn in checks:
        try:
            result = fn()
        except Exception as exc:
            if mode == "all":
                raise
            exceptions.append(exc)
            continue
        if result is not None:
            if isawaitable(result):
                getattr(result, "close", lambda: None)()
                raise AwaitableCheckError(fn)
            raise CheckResultError(fn, result)
        if mode == "any":
            return
    if exceptions:
        raise CheckFailures("check", exceptions)


async def check_async(*checks: _Check, mode: CheckMode = "all") -> None:
    """
    Run sync or async checks in order, awaiting the async ones.

    :param checks: Zero-argument callables returning `None` to pass, or an awaitable resolving
        to it, and raising to fail.
    :param mode: `"all"`, `"gather"`, or `"any"`; see the module docs.
    :raises Exception: The first failure, in "all" mode.
    :raises CheckResultError: If a check returns, or resolves to, anything else but `None`,
        whatever the mode.
    :raises CheckFailures: All failures, in "gather" mode, or "any" mode if every check fails.
    """
    exceptions: list[Exception] = []
    for fn in checks:
        try:
            result: object = fn()
            if result is not None and (isinstance(result, CoroutineType) or isawaitable(result)):
                result = await result
        except Exception as exc:
            if mode == "all":
                raise
            exceptions.append(exc)
            continue
        if result is not None:
            raise CheckResultError(fn, result)
        if mode == "any":
            return
    if exceptions:
        raise CheckFailures("check_async", exceptions)


def _combined(checks: tuple[_Check, ...], mode: CheckMode) -> _Check:
    """Combine checks into one running them in `mode`, async if any of them is."""
    if any(is_async_callable(fn) for fn in checks):

        async def combined_async() -> None:
            await check_async(*checks, mode=mode)

        return combined_async

    def combined() -> None:
        check(*checks, mode=mode)

    return combined


def any_of(*checks: _Check, allow_empty: bool = False) -> _Check:
    """
    Combine checks into one that passes if any of them does.

    The result is async if any check is async, and then needs {py:func}`check_async`.

    :param checks: Zero-argument callables to try in order.
    :param allow_empty: Whether to accept no checks, making a check that always passes.
    :returns: A check raising {py:exc}`CheckFailures` with all failures if none pass.
    :raises NoChecksError: If given no checks, unless `allow_empty` is set.
    """
    if not checks and not allow_empty:
        raise NoChecksError("any_of")
    return _combined(checks, "any")


def all_of(*checks: _Check, allow_empty: bool = False) -> _Check:
    """
    Combine checks into one that passes only if all of them do.

    The result is async if any check is async, and then needs {py:func}`check_async`.

    :param checks: Zero-argument callables to run in order.
    :param allow_empty: Whether to accept no checks, making a check that always passes.
    :returns: A check raising the first failure.
    :raises NoChecksError: If given no checks, unless `allow_empty` is set.
    """
    if not checks and not allow_empty:
        raise NoChecksError("all_of")
    return _combined(checks, "all")


@overload
def that[**E](
    predicate: Callable[[], Awaitable[bool]],
    error: Callable[E, Exception],
    *args: E.args,
    **kwargs: E.kwargs,
) -> Callable[[], Awaitable[None]]: ...
@overload
def that[**E](
    predicate: Callable[[], bool],
    error: Callable[E, Exception],
    *args: E.args,
    **kwargs: E.kwargs,
) -> Callable[[], None]: ...
def that[**E](
    predicate: Callable[[], bool] | Callable[[], Awaitable[bool]],
    error: Callable[E, Exception],
    *args: E.args,
    **kwargs: E.kwargs,
) -> _Check:
    """
    Make a check from a predicate, raising a new error whenever it's false.

    The result is async if the predicate is, and then needs {py:func}`check_async`.

    :param E: Parameter specification of `error`.
    :param predicate: A zero-argument callable returning `True` to pass.
    :param error: An exception class, or a callable building the exception to raise.
    :param args: Positional arguments for `error`.
    :param kwargs: Keyword arguments for `error`.
    :returns: A check calling `error(*args, **kwargs)` and raising the result on a false
        predicate.
    """
    if is_async_callable(predicate):

        async def holds_async() -> None:
            if not await predicate():
                raise error(*args, **kwargs)

        return holds_async

    def holds() -> None:
        if not predicate():
            raise error(*args, **kwargs)

    return holds


def _wrap_async[**P, Result](
    fn: Callable[P, Awaitable[Result]],
    checks: tuple[_Check, ...],
    mode: CheckMode,
) -> Callable[P, Awaitable[Result]]:
    """
    Wrap `fn` to run the checks first, as {py:func}`check_async` would.

    The wrapper runs a copy of `check_async`'s loop instead of awaiting it, which would cost a
    coroutine on every call. A change to how `check_async` runs checks belongs in both.
    """

    @wraps(fn)
    async def wrapper(*args: P.args, **kwargs: P.kwargs) -> Result:
        exceptions: list[Exception] = []
        for guard in checks:
            try:
                result: object = guard()
                if result is not None and (
                    isinstance(result, CoroutineType) or isawaitable(result)
                ):
                    result = await result
            except Exception as exc:
                if mode == "all":
                    raise
                exceptions.append(exc)
                continue
            if result is not None:
                raise CheckResultError(guard, result)
            if mode == "any":
                break
        else:
            if exceptions:
                raise CheckFailures("check_async", exceptions)
        return await fn(*args, **kwargs)

    return wrapper


def _wrap_sync[**P, Result](
    fn: Callable[P, Result], checks: tuple[_Check, ...], mode: CheckMode
) -> Callable[P, Result]:
    async_checks = [guard for guard in checks if is_async_callable(guard)]
    if async_checks:
        raise AsyncCheckOnSyncError(fn, len(async_checks))

    @wraps(fn)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> Result:
        check(*checks, mode=mode)
        return fn(*args, **kwargs)

    return wrapper


def require[**P, Result](
    *checks: _Check, mode: CheckMode = "all"
) -> Callable[[Callable[P, Result]], Callable[P, Result]]:
    """
    Run checks before the decorated function.

    A sync function accepts only sync checks. An async function accepts both. With no
    checks, the function is returned unchanged.

    :param P: Parameter specification of the decorated function.
    :param Result: Return type of the decorated function.
    :param checks: Zero-argument callables to run before the function.
    :param mode: `"all"`, `"gather"`, or `"any"`; see the module docs. The function is only
        called if the checks pass.
    :returns: A decorator preserving the function's signature.
    :raises AsyncCheckOnSyncError: At decoration, if a sync function is given an async check.
    """

    @overload
    def decorator(fn: Callable[P, Awaitable[Result]]) -> Callable[P, Awaitable[Result]]: ...
    @overload
    def decorator(fn: Callable[P, Result]) -> Callable[P, Result]: ...
    def decorator(
        fn: SyncFn[P, Result] | AsyncFn[P, Result],
    ) -> Callable[P, Awaitable[Result] | Result]:
        if not checks:
            return fn
        if is_async_callable(fn):
            return _wrap_async(fn, checks, mode)
        return _wrap_sync(fn, checks, mode)

    return decorator
