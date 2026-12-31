# Integrations

`stratae.integrations` bridges the core modules to specific third-party tools. Each integration is a small, focused module. Nothing here changes how the core modules behave on their own.

- **[ASGI](../../apidocs/stratae.integrations/stratae.integrations.asgi)** — `EnvelopeMiddleware` runs each HTTP request and WebSocket connection inside its own `Envelope`. Events emitted while handling it share its correlation id, and a caller's correlation id header is adopted and echoed back.

Databases need no integration: [A database session per scope](../database.md) shows the recipe, and how it lines up with `scoped_route`.

Full reference: {doc}`stratae.integrations API reference <../../apidocs/stratae.integrations/stratae.integrations>`.
