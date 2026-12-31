# Getting Started


Stratae is made of two primary independent modules, [Dependency Injection](../apidocs/stratae.depends/stratae.depends) and [Lifecycle](../apidocs/stratae.lifecycle/stratae.lifecycle), plus [Checks](checks.md) and [Context](context.md) utilities.

## Install

::::{tab-set}

:::{tab-item} uv
```bash
uv add stratae
```
:::

:::{tab-item} pip
```bash
pip install stratae
```
:::

::::

## Example

The example below builds a small script that stores and lists users in a sqlite database, introducing Lifecycle and then Dependency Injection.

### Lifecycle

First, set up a connection that commits when the job succeeds and rolls back automatically when it doesn't.

````{example} Committing on success, rolling back on error
```{code-block} python
import sqlite3
from stratae.lifecycle import Scope

job = Scope("job")

@job.cache()
def get_connection():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
```
````

`Scope("job")` declares a named unit of work. "job" is just a name picked for this example. You can choose anything appropriate to your requirements. Here, it's one activation of the whole script. The scope itself is what starts and stops it, later on, in a `with job:` block.

`@job.cache()` ties `get_connection` to that scope. Call it once inside a `job` activation and it runs. Call it again inside the same activation and it returns the same connection instead of opening a new one.

`get_connection` is a generator function, so the scope treats it as a resource. It runs the function up to its `yield`, and caches the value yielded, so callers get the connection, not a generator. The code after the `yield` runs when the scope ends. Cleanup doesn't have to be called by hand. If the scope ends cleanly, that's a commit. If something raised instead, that's a rollback. Either way, the connection closes.

````{example} A failing job rolls back instead of committing
```{code-block} python
try:
    with job:
        conn = get_connection()
        conn.execute("INSERT INTO users (name) VALUES (?)", ("Alice",))
        raise RuntimeError("something failed before the job finished")
except RuntimeError as e:
    print(f"job failed, rolled back: {e}")
```
```{output}
job failed, rolled back: something failed before the job finished
```
````

The insert never gets committed. `get_connection`'s `except` clause rolls back instead, then closes the connection.

### Injection

Next, set up dependencies so functions don't have to create their own resources.

````{example} Injecting a cursor into functions that use it
```{code-block} python
from typing import Annotated
from stratae.depends import Depends, inject

@inject
def get_cursor(
    conn: Annotated[sqlite3.Connection, Depends(get_connection)]
) -> sqlite3.Cursor:
    return conn.cursor()

type Cursor = Annotated[sqlite3.Cursor, Depends(get_cursor)]

@inject
def add_user(name: str, cursor: Cursor) -> None:
    cursor.execute("INSERT INTO users (name) VALUES (?)", (name,))

@inject
def list_users(cursor: Cursor) -> list[tuple[int, str]]:
    return cursor.execute("SELECT id, name FROM users").fetchall()

with job:
    add_user("Alice")
    add_user("Bob")
    print(list_users())
```
```{output}
[(1, 'Alice'), (2, 'Bob')]
```
````

`Depends(provider)` marks a parameter as injected. `Annotated[T, Depends(provider)]` says what type it resolves to and which provider produces it. `@inject` is what wires it up at call time.

`get_cursor` is a provider itself. It depends on `get_connection`, and hands back a fresh cursor from that connection. `type Cursor = Annotated[sqlite3.Cursor, Depends(get_cursor)]` names that dependency once. Using that type means `add_user` and `list_users` can just write `cursor: Cursor` instead of repeating the full `Annotated[...]` each time. Changing the dependency within that type also updates every place using `Cursor` automatically.

`add_user` and `list_users` depend on `get_cursor` the same way. Neither one takes a connection as a parameter, or calls `get_connection` directly. They only ever see a `sqlite3.Cursor`.

## Conclusion

With Lifecycle and Injection in place, extending this script is a matter of adding, not editing: a new function can use the same cursor by declaring a `cursor: Cursor` parameter, and a new provider can replace `get_connection` without touching `add_user` or `list_users`.
