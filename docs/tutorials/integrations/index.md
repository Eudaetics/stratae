# Integrations

`stratae.integrations` bridges the core modules to specific third-party tools. Each integration is a small, focused module. Nothing here changes how the core modules behave on their own.

- **[FastAPI](../../apidocs/stratae.integrations/stratae.integrations.fastapi)** — `scoped_route` builds an `APIRoute` subclass that activates an `AsyncScope` around each request. `scoped_websocket` does the same for a WebSocket connection, as a dependency.
- **[Starlette](../../apidocs/stratae.integrations/stratae.integrations.starlette)** — `scoped_route` builds a `Route` subclass that activates an `AsyncScope` around each request. `scoped_websocket_route` does the same for `WebSocketRoute`.

Databases need no integration: [A database session per scope](../database.md) shows the recipe, and how it lines up with `scoped_route`.

Full reference: {doc}`stratae.integrations API reference <../../apidocs/stratae.integrations/stratae.integrations>`.
