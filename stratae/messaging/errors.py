"""The errors stratae.messaging raises, each deriving from one base."""


class MessagingError(Exception):
    """The base of every error stratae.messaging raises."""


class DuplicateError(MessagingError, ValueError):
    """A key registered for an event it's already registered for."""
