# Tutorials

```{toctree}
:maxdepth: 1
:hidden:
getting-started
context
checks
database
integrations/index
```

New to Stratae? See [Getting Started](getting-started) for installation and examples, then the additional tutorials for each module to see more in-depth documentation.
## The core

[Dependency Injection](../apidocs/stratae.depends/stratae.depends) and [Lifecycle](../apidocs/stratae.lifecycle/stratae.lifecycle) are the core elements and are fully independent. Read whichever one matches the problem you have.

### Dependency Injection

[Dependency Injection](../apidocs/stratae.depends/stratae.depends) wires a function's parameters to provider callables, resolved at call time. Mark a parameter with `Annotated[T, Depends(provider)]` and decorate the function with `@inject`. Callers never see or pass that parameter; it's resolved automatically.

````{example} Injecting a tax rate provider
```{code-block} python
from typing import Annotated
from stratae.depends import Depends, inject

def get_tax_rate() -> float:
    return 0.08

@inject
def total_with_tax(
    subtotal: float, tax_rate: Annotated[float, Depends(get_tax_rate)]
) -> float:
    return subtotal + subtotal * tax_rate

print(total_with_tax(100.0))
```
```{output}
108.0
```
````

### Lifecycle

[Lifecycle](../apidocs/stratae.lifecycle/stratae.lifecycle) scopes caching and cleanup to a unit of work, such as a request, a background job, or an application run. `.cache` registers a function to run once and be reused for the life of an active scope. Wrap a generator in `resource` to also clean it up automatically: the code after `yield` runs when the scope exits, not when the function returns.

````{example} Caching and cleaning up a batch within a scope
```{code-block} python
from stratae.lifecycle import Scope

batch = Scope("batch")

@batch.cache()
def get_batch():
    print("opening batch")
    items: list[str] = []
    try:
        yield items
    finally:
        print(f"processed {len(items)} items: {items}")

with batch:
    get_batch().append("order-1")
    get_batch().append("order-2")
```
```{output}
opening batch
processed 2 items: ['order-1', 'order-2']
```
````

## Utilities

Standalone, no dependency on the core two or on each other:

- [Context](context.md) carries per-task state through a call stack without passing it explicitly. It's often used as a Dependency Injection provider itself, e.g. injecting the current user or tenant from a context-backed value.
- [Checks](checks.md) runs a set of preconditions and raises if they don't hold. It's a natural fit for a Dependency Injection provider that exists only for its side effect (raising), not a return value. However, checks are useful well beyond that.

## Recipes

- [A database session per scope](database.md) gives each request or message its own transaction. It commits before the response or the ack, and rolls back on any failure. It needs nothing but Lifecycle resources.

## Integrations

[Integrations](integrations/index) bridges the core modules to specific third-party tools:

- [FastAPI](../apidocs/stratae.integrations/stratae.integrations.fastapi) — `scoped_route` builds an `APIRoute` subclass that activates an `AsyncScope` around each request.
- [Starlette](../apidocs/stratae.integrations/stratae.integrations.starlette) — the same `scoped_route` pattern, built on Starlette's `Route`.

## Looking for something specific?

::::{accordion}

:::{dropdown} I want to improve testability.
Use [Dependency Injection](../apidocs/stratae.depends/stratae.depends) and `override` to swap in a mock for the duration of a `with` block, without restructuring the function it's injected into.
:::

:::{dropdown} I need authorization guards on business logic or an HTTP endpoint.
Use [Checks](checks.md)'s `require` decorator, or a check as a Dependency Injection provider, to guard any callable with permission checks that raise before it runs.
:::

:::{dropdown} I need a database transaction per request or message.
Follow [A database session per scope](database.md). A Lifecycle resource commits when its scope closes cleanly and rolls back otherwise. The commit lands before the response or the ack.
:::

:::{dropdown} I need a connection to close automatically, even on error.
Use [Lifecycle](../apidocs/stratae.lifecycle/stratae.lifecycle)'s `resource` to wrap a generator so the cleanup code after `yield` runs when the scope exits, regardless of how it ended.
:::

:::{dropdown} I need a different implementation depending on the user, tenant, environment, or feature flag.
Use a Dependency Injection provider that returns the correct implementation, or use [Context](context.md) as a shortcut to set it explicitly. Either way, the routing logic lives in one place instead of scattered through business logic.
:::

::::
