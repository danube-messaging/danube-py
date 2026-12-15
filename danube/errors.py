class DanubeError(Exception):
    """Base exception for Danube client errors."""


class UnrecoverableError(DanubeError):
    """An error that cannot be resolved by retrying."""


class LookupError(DanubeError):
    """Topic lookup failed."""


class SchemaError(DanubeError, ValueError):
    """A schema reference or registration is invalid (never retried).

    Also a ``ValueError``, so code written for earlier versions keeps working.
    """
