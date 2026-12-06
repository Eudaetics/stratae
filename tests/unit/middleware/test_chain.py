"""
Tests for composing middleware around a call.

This test suite verifies the following behaviors:

chain:
- Runs middleware outermost first, each passing the call on to the next, and returns what the
  outermost returns.
- The innermost call gets the call value the last middleware passed on, and the context the
  chain was run with, which no middleware sees.
- A middleware can refuse the call by raising before next, skip it by returning without next,
  retry it by calling next again, and replace its reply or catch its error.
- An error a middleware raises after next replaces the call's reply.
- With async middleware, each awaits next, and asyncio.timeout turns a slow call into
  TimeoutError.
- With no middleware, the chain is the innermost call.

refuse_kind:
- A kind that doesn't await refuses an async def middleware, and one that awaits anything but
  one. The error keeps the middleware and the kind it had to be, and its message names both.
- MiddlewareKindError survives pickle and copy with its middleware, kind and message.
"""

import asyncio
import copy
import pickle
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from stratae.kind import ASYNC, SYNC, Kind
from stratae.middleware import MiddlewareKindError, chain, refuse_kind

type _Middleware = Callable[[Any, Callable[[Any], Any]], Any]


def _finish(call: Any, context: Any) -> tuple[Any, Any]:
    return call, context


def _tagging(tag: str, log: list[str]) -> _Middleware:
    def middleware(call: Any, next: Callable[[Any], Any]) -> Any:
        log.append(f"{tag} in")
        reply = next(f"{call}+{tag}")
        log.append(f"{tag} out")
        return reply

    return middleware


def test_runs_outermost_first_passing_the_call_on():
    """
    A chain should run its middleware outermost first, each passing the call on.

    Given: Two middleware, each adding a tag to the call before passing it on
    When: The chain runs a call with a context
    Then: They run outer, inner, inner out, outer out, and the innermost call gets the call
        with both tags and the context
    """
    log: list[str] = []
    chained = chain((_tagging("a", log), _tagging("b", log)), _finish)

    reply = chained("call", "context")

    assert log == ["a in", "b in", "b out", "a out"]
    assert reply == ("call+a+b", "context")


def test_no_middleware_is_the_innermost_call():
    """
    A chain of no middleware should be the innermost call itself.

    Given: No middleware
    When: The chain is built
    Then: It's the innermost call
    """
    assert chain((), _finish) is _finish


def test_middleware_decides_the_call():
    """
    A middleware should be able to refuse, skip, retry, or replace the call's reply.

    Given: Middleware that refuses, skips, retries and replaces the reply
    When: Each wraps a call that fails once, then succeeds
    Then: Refusing raises its error, skipping returns its own reply without the call,
        retrying returns the second attempt, and replacing returns the new reply
    """
    attempts: list[int] = []

    def flaky(call: Any, context: Any) -> str:
        attempts.append(1)
        if len(attempts) % 2:
            raise ConnectionError("blip")
        return "ok"

    def refuse(call: Any, next: Callable[[Any], Any]) -> Any:
        raise PermissionError("no")

    def skip(call: Any, next: Callable[[Any], Any]) -> Any:
        return "cached"

    def retry(call: Any, next: Callable[[Any], Any]) -> Any:
        try:
            return next(call)
        except ConnectionError:
            return next(call)

    def shout(call: Any, next: Callable[[Any], Any]) -> Any:
        return next(call).upper()

    with pytest.raises(PermissionError):
        chain((refuse,), flaky)("call", None)
    assert chain((skip,), flaky)("call", None) == "cached"
    assert attempts == []
    assert chain((shout, retry), flaky)("call", None) == "OK"
    assert len(attempts) == 2


def test_error_after_next_replaces_the_reply():
    """
    An error a middleware raises after next should replace the call's reply.

    Given: A middleware that raises after next returns
    When: The chain runs
    Then: Its error is raised, and the outer middleware sees it
    """
    seen: list[BaseException] = []

    def outer(call: Any, next: Callable[[Any], Any]) -> Any:
        try:
            return next(call)
        except LookupError as error:
            seen.append(error)
            raise

    def failing(call: Any, next: Callable[[Any], Any]) -> Any:
        next(call)
        raise LookupError("after")

    with pytest.raises(LookupError, match="after"):
        chain((outer, failing), _finish)("call", None)
    assert len(seen) == 1


async def test_async_middleware_awaits_next():
    """
    Async middleware should await next, and see the awaited reply.

    Given: An async middleware recording the reply, around an async call
    When: The chain is awaited
    Then: It returns the call's reply, which the middleware saw
    """
    seen: list[Any] = []

    async def finish(call: Any, context: Any) -> str:
        await asyncio.sleep(0)
        return f"{call} done"

    async def record(call: Any, next: Callable[[Any], Awaitable[Any]]) -> Any:
        reply = await next(call)
        seen.append(reply)
        return reply

    assert await chain((record,), finish)("call", None) == "call done"
    assert seen == ["call done"]


async def test_timeout_middleware_turns_a_slow_call_into_timeout_error():
    """
    asyncio.timeout should work as a middleware.

    Given: A middleware giving each call a short timeout
    When: A slow call and a fast one run through it
    Then: The slow one raises TimeoutError, and the fast one replies
    """

    async def timeout(call: Any, next: Callable[[Any], Awaitable[Any]]) -> Any:
        async with asyncio.timeout(0.01):
            return await next(call)

    async def finish(call: float, context: Any) -> str:
        await asyncio.sleep(call)
        return "done"

    chained = chain((timeout,), finish)

    with pytest.raises(TimeoutError):
        await chained(1.0, None)
    assert await chained(0, None) == "done"


def _pickled[E: BaseException](error: E) -> E:
    """Pickle the error and load it back."""
    return pickle.loads(pickle.dumps(error))  # noqa: S301


def _sync(call: Any, next: Callable[[Any], Any]) -> Any:
    return next(call)


async def _async(call: Any, next: Callable[[Any], Awaitable[Any]]) -> Any:
    return await next(call)


@pytest.mark.parametrize(
    ("kind", "middleware", "wanted"),
    [(SYNC, _async, "a sync function returning a value"), (ASYNC, _sync, "an async def")],
    ids=["sync", "async"],
)
def test_refuse_kind(kind: Kind, middleware: Any, wanted: str):
    """
    Middleware of the wrong kind should be refused, keeping it and the kind it had to be.

    Given: A kind that doesn't await and an async def middleware, or one that does and a sync one
    When: The middleware is checked
    Then: The right kind passes, and MiddlewareKindError keeps the wrong one and the kind it
        had to be, naming both
    """
    right = _async if kind.awaits else _sync
    refuse_kind((right,), kind)

    with pytest.raises(MiddlewareKindError) as caught:
        refuse_kind((right, middleware), kind)

    assert caught.value.middleware is middleware
    assert caught.value.wanted == wanted
    assert str(caught.value) == f"middleware must be {wanted}, not {middleware!r}"


@pytest.mark.parametrize(
    "rebuild",
    [_pickled, copy.copy],
    ids=["pickle", "copy"],
)
def test_middleware_kind_error_survives_pickle_and_copy(
    rebuild: Callable[[MiddlewareKindError], MiddlewareKindError],
):
    """
    MiddlewareKindError should come back with the same middleware, kind and message.

    Given: A MiddlewareKindError refusing a module-level function
    When: It's pickled and unpickled, or copied
    Then: It comes back with the same middleware, kind and message
    """
    # Arrange
    error = MiddlewareKindError(_sync, "an async def")

    # Act
    again = rebuild(error)

    # Assert
    assert isinstance(again, MiddlewareKindError)
    assert again.middleware is _sync
    assert again.wanted == "an async def"
    assert str(again) == str(error)
