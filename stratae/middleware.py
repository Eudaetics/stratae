"""
Middleware around a call: functions taking the call and `next`, composed into a chain.

A middleware wraps a call, as web frameworks' middleware wraps a request. It's a function
taking the call and `next`, the rest of the chain: the next middleware, or else the call itself.
It usually passes the call on and returns what comes back: `def middleware(call, next): return
next(call)`. A sync bus runs sync functions. An async bus or app runs `async def`s, which
await `next`: `async def middleware(call, next): return await next(call)`. So a timeout is
`async with asyncio.timeout(5): return await next(call)`. A middleware of the wrong kind is
refused with {py:exc}`MiddlewareKindError` when the bus or app is built, rather than on each
call.

A middleware decides what happens to the call. It can raise before `next` to refuse it, return
without calling `next` to skip it, call `next` again to retry, return a different reply, or catch
the call's error and return in its place. What a call is, and what each of those means for it,
is for whatever runs the chain to say. {py:mod}`stratae.events.middleware` says it for a bus's
emits and handler calls.

{py:func}`chain` composes middleware around the innermost call once, when what runs it is built.
Each call then runs the chain with the call's value, and with what the innermost call needs for
it, which no middleware sees.

A scope's activation isn't a call: its body is a `with` block, not a function `next` could run.
So a scope's middleware is a generator function instead, as
{py:mod}`stratae.lifecycle.scope` describes.
"""

from collections.abc import Callable

from stratae.callables import Gives, call_result
from stratae.kind import Kind

type Next[Call, Result] = Callable[[Call], Result]
"""The rest of the chain, as a middleware is given it: the next middleware, or else the call."""

type Finish[Call, Run, Result] = Callable[[Call, Run], Result]
"""
The innermost call of a chain: given the call value the last middleware passed on, and what
the chain was run with for this call, such as an emit's message and how to send it.
"""

type Layer[Call, Result] = Callable[[Call, Next[Call, Result]], Result]
"""One middleware: given the call and `next`, returning what the chain returns."""


class MiddlewareKindError(TypeError):
    """Raised when a bus, scope or app is given middleware of a kind it can't run."""

    middleware: object
    """The middleware refused, as it was given."""
    wanted: str
    """The kind it had to be, such as "an async def"."""

    def __init__(self, middleware: object, wanted: str) -> None:
        """
        Keep the middleware and the kind it had to be, as the error's arguments.

        :param middleware: The middleware refused.
        :param wanted: The kind it had to be, such as "an async def".
        """
        super().__init__(middleware, wanted)
        self.middleware = middleware
        self.wanted = wanted

    def __str__(self) -> str:
        """Name the middleware and the kind it had to be."""
        return f"middleware must be {self.wanted}, not {self.middleware!r}"


def refuse_kind(middleware: tuple[Callable[..., object], ...], kind: Kind, /) -> None:
    """
    Refuse a middleware of the wrong kind for what runs it.

    A kind that awaits takes only an `async def`, and one that doesn't only a function
    returning a value. So a generator function, or a `contextlib` context manager, is refused by
    either.

    :param middleware: The middleware.
    :param kind: The {py:class}`Kind <stratae.kind.Kind>` of what runs it.
    :raises MiddlewareKindError: If a middleware is of the wrong kind.
    """
    wanted = Gives.COROUTINE if kind.awaits else Gives.VALUE
    for item in middleware:
        if call_result(item).gives is not wanted:
            takes = "an async def" if kind.awaits else "a sync function returning a value"
            raise MiddlewareKindError(item, takes)


def chain[Call, Run, Result](
    middleware: tuple[Layer[Call, Result], ...], finish: Finish[Call, Run, Result]
) -> Finish[Call, Run, Result]:
    """
    Compose middleware around `finish`, outermost first, sync or async alike.

    The chain is built once, and run per call with that call's value and context.

    :param middleware: The middleware, outermost first.
    :param finish: The innermost call.
    :returns: The composed chain, taking the call value and the context to finish it with.
    """
    inner = finish
    for item in reversed(middleware):
        inner = _step(item, inner)
    return inner


def _step[Call, Run, Result](
    item: Layer[Call, Result], inner: Finish[Call, Run, Result]
) -> Finish[Call, Run, Result]:
    """Return `inner` with `item` run around it."""
    return lambda call, context: item(call, lambda passed: inner(passed, context))
