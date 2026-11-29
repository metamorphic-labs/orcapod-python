"""Distinguish new type declarations from already established schemas."""

from __future__ import annotations

from collections.abc import Callable
from contextvars import ContextVar
from typing import ParamSpec, TypeVar

_checking_declarations: ContextVar[bool] = ContextVar(
    "_checking_declarations", default=True
)
_P = ParamSpec("_P")
_T = TypeVar("_T")


def checking_declarations() -> bool:
    """Return whether a constructor is receiving a new declaration."""
    return _checking_declarations.get()


def build_from_existing(
    build: Callable[_P, _T], *args: _P.args, **kwargs: _P.kwargs
) -> _T:
    """Build an object from schemas that are saved, derived or already checked."""
    token = _checking_declarations.set(False)
    try:
        return build(*args, **kwargs)
    finally:
        _checking_declarations.reset(token)
