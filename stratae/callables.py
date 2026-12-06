"""
Inspecting callables.

{py:func}`is_async_callable` tells whether calling something gives a coroutine. Stratae uses
it wherever it treats sync and async callables differently: checks, dependencies, cached
functions, event handlers, hooks and bindings. Libraries built on Stratae can use it to make
the same choices the same way.

{py:func}`awaitable` makes either kind a callable that's awaited. It returns an async callable
as it is. It wraps a sync one in an `async def` that returns its result, keeping its name,
docstring and signature.

{py:func}`call_result` tells what calling something gives: a value, a coroutine, a generator or an
async generator, as a {py:class}`Gives`. It looks through the same shapes as
`is_async_callable`. It also marks a callable whose decorator hides a function that gives
something else, since that callable may still give it.

{py:func}`unwrap_partial` gives the callable behind any `functools.partial` objects. That's
the callable `is_async_callable` inspects, and the one to check for its kind, such as whether
it's a function.

{py:func}`checked_callables` checks a tuple of callables Stratae is given, such as hooks or
middleware. It refuses a lone callable or a string with {py:exc}`NotATupleError`, and an item
that isn't callable with {py:exc}`NotCallableError`. Both are `TypeError`s.

{py:class}`SyncFn` and {py:class}`AsyncFn` type a callable that takes either kind, by what
its call gives: its result, or an awaitable of it. A parameter typed as their union is
narrowed by `is_async_callable` both ways: to `AsyncFn` when it's true, and to `SyncFn` when
it's false. That's Stratae's rule, not a fact about the type. A plain function whose decorator
hides a coroutine function is read as async, since it may give that coroutine. A sync caller
refuses it. An async caller awaits what it returns. Read as sync, its coroutine would be dropped
unawaited. Any other callable that isn't a coroutine function is run as sync, even one that
returns an awaitable.

````{example} Telling sync and async callables apart
```{code-block} python
from functools import partial
from stratae.callables import is_async_callable

class Client:
    async def __call__(self) -> str:
        return "sent"

async def send(to: str) -> str:
    return f"sent to {to}"

print(is_async_callable(send))
print(is_async_callable(partial(send, "ops")))
print(is_async_callable(Client()))
print(is_async_callable(Client))
```
```{output}
True
True
True
False
```
````

The last is false because calling `Client` builds an instance; it doesn't give a coroutine.
"""

from collections.abc import Awaitable, Callable, Iterable
from enum import Enum
from functools import partial, wraps
from inspect import isasyncgenfunction, iscoroutinefunction, isgeneratorfunction, unwrap
from typing import NamedTuple, Protocol, TypeIs


class SyncFn[**P, Result](Protocol):
    """A callable whose call gives its result."""

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Result:
        """Call it, giving its result."""
        ...


class AsyncFn[**P, Result](Protocol):
    """A callable whose call gives an awaitable of its result."""

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Awaitable[Result]:
        """Call it, giving an awaitable of its result."""
        ...


def unwrap_partial[Result](fn: Callable[..., Result]) -> Callable[..., Result]:
    """
    Return the callable a `functools.partial` calls, through any number of them.

    Anything that isn't a `functools.partial` is returned as it is.

    :param fn: The callable to unwrap.
    :returns: The callable behind every `functools.partial` around it.
    """
    target = fn
    while isinstance(target, partial):
        target = target.func
    return target


def is_async_callable[**P, Result](
    fn: SyncFn[P, Result] | AsyncFn[P, Result],
) -> TypeIs[AsyncFn[P, Result]]:
    """
    Tell whether calling `fn` gives a coroutine.

    True for async functions and methods, objects whose class defines `async def __call__`,
    functions marked with `inspect.markcoroutinefunction`, plain functions whose decorator
    hides any of these, as {py:func}`call_result` reads them, and `functools.partial` objects
    of any of these. False for everything else, including classes, since calling a class builds
    an instance, and async generator functions, since calling one gives an async generator.

    Narrows `fn` to {py:class}`AsyncFn` when true, and to {py:class}`SyncFn` when false.

    :param fn: The callable to inspect.
    :returns: Whether calling `fn` gives a coroutine.
    """
    return call_result(fn).gives is Gives.COROUTINE


def awaitable[**P, Result](fn: SyncFn[P, Result] | AsyncFn[P, Result], /) -> AsyncFn[P, Result]:
    """
    Return `fn` as a callable that's awaited.

    An async callable, as {py:func}`is_async_callable` reads it, is returned as it is. Wrapping one
    whose decorator hides a coroutine function would return its coroutine unawaited.

    :param fn: A sync or async callable.
    :returns: `fn` itself if it's async, else an `async def` wrapping it.
    """
    if is_async_callable(fn):
        return fn

    @wraps(fn)
    async def call(*args: P.args, **kwargs: P.kwargs) -> Result:  # noqa: RUF029
        return fn(*args, **kwargs)

    return call


class Gives(Enum):
    """What calling a callable gives."""

    VALUE = "a value"
    COROUTINE = "a coroutine"
    GENERATOR = "a generator"
    ASYNC_GENERATOR = "an async generator"

    @property
    def awaits(self) -> bool:
        """Whether what's given needs an event loop: it's awaited, or iterated with `async for`."""
        return self is Gives.COROUTINE or self is Gives.ASYNC_GENERATOR


class CallResult(NamedTuple):
    """What calling a callable gives, as {py:func}`call_result` tells it."""

    gives: Gives
    """What calling it gives."""
    hidden: bool
    """Whether that's only what a function its decorator hides gives. The decorator may have
    changed it, so each result has to be checked."""


def _gives(target: object) -> Gives:
    """
    Return what calling `target` gives, read from it or from its class's `__call__`.

    Python looks `__call__` up on the type, so a class's own `__call__` is its metaclass's. A
    coroutine function is checked for first, so `inspect.markcoroutinefunction` overrides what
    the function's code says.
    """
    for candidate in (target, type(target).__call__):
        if iscoroutinefunction(candidate):
            return Gives.COROUTINE
        if isasyncgenfunction(candidate):
            return Gives.ASYNC_GENERATOR
        if isgeneratorfunction(candidate):
            return Gives.GENERATOR
    return Gives.VALUE


def call_result(fn: Callable[..., object]) -> CallResult:
    """
    Tell what calling `fn` gives.

    Reads `fn` the way {py:func}`is_async_callable` does: through `functools.partial` objects,
    and from the `__call__` of an object's class. A callable that gives a value, but whose
    decorator hides a function giving something else, is marked `hidden`, with what the hidden
    function gives. The decorator is found through `__wrapped__`, which `functools.wraps` sets.

    :param fn: The callable to inspect.
    :returns: What calling `fn` gives, and whether that's hidden behind a decorator.
    """
    target = unwrap_partial(fn)
    gives = _gives(target)
    if gives is not Gives.VALUE:
        return CallResult(gives, hidden=False)
    inner = unwrap(target)
    hidden = Gives.VALUE if inner is target else _gives(inner)
    return CallResult(hidden, hidden=hidden is not Gives.VALUE)


class NotATupleError(TypeError):
    """Raised when a single callable or a string is given in place of a tuple of callables."""

    value: object
    """What was given in place of the tuple."""

    def __init__(self, value: object) -> None:
        """
        Keep what was given, as the error's only argument.

        :param value: What was given in place of the tuple.
        """
        super().__init__(value)
        self.value = value

    def __str__(self) -> str:
        """Name what was given."""
        return f"expected a tuple of callables, not {self.value!r}"


class NotCallableError(TypeError):
    """Raised when a tuple of callables holds something that isn't callable."""

    item: object
    """The item that isn't callable."""

    def __init__(self, item: object) -> None:
        """
        Keep the item, as the error's only argument.

        :param item: The item that isn't callable.
        """
        super().__init__(item)
        self.item = item

    def __str__(self) -> str:
        """Name the item."""
        return f"{self.item!r} isn't callable"


def checked_callables[T](items: Iterable[T], /) -> tuple[T, ...]:
    """
    Return the callables given as a tuple, refusing a single callable, a string, or a non-callable.

    :param items: The callables as given, in any iterable.
    :raises TypeError: If it's a single callable or a string, or an item isn't callable.
    """
    # A string would otherwise be split into its characters.
    if callable(items) or isinstance(items, str):
        raise NotATupleError(items)
    checked = tuple(items)
    for item in checked:
        if not callable(item):
            raise NotCallableError(item)
    return checked
