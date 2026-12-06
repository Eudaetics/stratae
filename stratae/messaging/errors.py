"""The errors stratae.messaging raises, each deriving from one base."""


class MessagingError(Exception):
    """The base of every error stratae.messaging raises."""


class DuplicateError(MessagingError, ValueError):
    """A key registered for an event it's already registered for."""


class NoResponderError(MessagingError, LookupError):
    """A request emitted with no responder attached."""


class MultipleRespondersError(MessagingError, LookupError):
    """A request emitted with more than one responder attached."""
