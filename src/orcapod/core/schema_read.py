"""Prevent new computation while inspecting declared output schemas."""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

_declared_only = ContextVar("declared_schema_only", default=False)


class SchemaWorkRequired(Exception):
    """The requested schema needs work beyond reading its declaration."""


@contextmanager
def declared_schema_only() -> Iterator[None]:
    """Read declared schemas and cached dependencies without producing new results."""
    token = _declared_only.set(True)
    try:
        yield
    finally:
        _declared_only.reset(token)


def require_schema_work_allowed() -> None:
    """Raise when a declared-schema read tries to perform additional work."""
    if is_declared_schema_only():
        raise SchemaWorkRequired


def is_declared_schema_only() -> bool:
    """Whether the caller can use existing Python schemas only."""
    return _declared_only.get()
