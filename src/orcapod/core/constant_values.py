"""Constant values: the one rule for what ``AddTags`` and ``Constant`` accept (ITL-2213).

A constant value's exact Python type is its column's declared type, mapped to Arrow by
the data context's type converter: ``bool`` to ``bool``, ``int`` to ``int64``, ``float``
to ``double``, ``str`` to ``large_string``, ``bytes`` to ``large_binary``. So no type is
inferred from data, and a value of any other type is refused.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from types import MappingProxyType

from orcapod.types.float_values import (
    non_finite_float_config,
    non_finite_float_from_config,
)

ConstantValue = bool | int | float | str | bytes
"""A constant value: its exact Python type is the column's declared type."""

CONSTANT_VALUE_TYPES: Mapping[str, type] = MappingProxyType(
    {
        "bool": bool,
        "int": int,
        "float": float,
        "str": str,
        "bytes": bytes,
    }
)
"""The accepted value types by their saved-config token (the type's name)."""

_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


def checked_constant_value(
    value: object, *, allow_non_finite: bool = False
) -> ConstantValue:
    """Return ``value`` if it can be a constant value.

    The value's exact type must be ``bool``, ``int``, ``float``, ``str`` or ``bytes``.
    A subclass of one of them (other than ``bool``, which is its own type) is refused,
    as are ``None`` (no type) and every other type. The caller names the column in the
    error and adds its own rule.

    Args:
        value: The value.
        allow_non_finite: Accept a NaN or infinite ``float`` (``Constant`` does;
            ``AddTags`` does not).

    Returns:
        The value.

    Raises:
        TypeError: When the value's type is not accepted.
        ValueError: When an ``int`` is outside the ``int64`` range, or a ``float`` is
            NaN or infinite and ``allow_non_finite`` is not given.
    """
    if type(value) not in CONSTANT_VALUE_TYPES.values():
        raise TypeError(f"a value of type {type(value).__name__!r} is not accepted")
    if type(value) is int and not _INT64_MIN <= value <= _INT64_MAX:
        raise ValueError(f"the int value {value} is outside the int64 range")
    if type(value) is float and not allow_non_finite and not math.isfinite(value):
        raise ValueError(f"the float value {value} is not accepted")
    return value  # pyright: ignore[reportReturnType]  # checked above


def saved_constant_value(token: str, saved: object) -> ConstantValue:
    """Rebuild a constant value from its saved type token and saved value.

    A ``bytes`` value is saved as hex text; every other value as itself.

    Args:
        token: The saved type token (a key of ``CONSTANT_VALUE_TYPES``).
        saved: The saved value.

    Returns:
        The value, of the type the token names.

    Raises:
        ValueError: When the token names no accepted type, or saved hex text is not
            hex.
        TypeError: When a saved ``bytes`` value is not text.
    """
    if token not in CONSTANT_VALUE_TYPES:
        raise ValueError(f"unknown saved value type {token!r}")
    if token == "bytes":
        if not isinstance(saved, str):
            raise TypeError(
                f"a saved bytes value is hex text, got {type(saved).__name__}"
            )
        return bytes.fromhex(saved)
    return CONSTANT_VALUE_TYPES[token](saved)


def exact_saved_constant_value(token: str, saved: object) -> ConstantValue:
    """Rebuild a constant value from its saved type token, converting nothing.

    The saved value, as JSON decodes it, must already be of the form the token names:
    a ``bool`` a JSON boolean, an ``int`` a JSON integer (not a boolean), a ``float`` a
    JSON number with a fraction or exponent (a Python ``float``) or, for a NaN or
    infinite float, exactly ``{"float": "nan" | "inf" | "-inf"}`` (``saved_form``), a
    ``str`` a string and a ``bytes`` value hex text. Anything else is refused, never
    coerced.

    Args:
        token: The saved type token (a key of ``CONSTANT_VALUE_TYPES``).
        saved: The saved value.

    Returns:
        The value, of the type the token names.

    Raises:
        ValueError: When the token names no accepted type, saved hex text is not
            hex, or a saved float is a bare NaN or infinity (only the tagged form
            is valid).
        TypeError: When the saved value is not of the form the token names.
    """
    if token not in CONSTANT_VALUE_TYPES:
        raise ValueError(f"unknown saved value type {token!r}")
    if token == "float" and type(saved) is dict:
        tagged = non_finite_float_from_config(saved)
        if tagged is not None:
            return tagged
    expected = str if token == "bytes" else CONSTANT_VALUE_TYPES[token]
    if type(saved) is not expected:
        form = "hex text" if token == "bytes" else f"a {expected.__name__}"
        raise TypeError(
            f"a saved {token} value must be {form}, got {type(saved).__name__} "
            f"{saved!r}"
        )
    if token == "bytes":
        return bytes.fromhex(saved)  # pyright: ignore[reportArgumentType]  # checked above
    if token == "float" and not math.isfinite(saved):  # pyright: ignore[reportArgumentType]  # a float, checked above
        # A bare non-finite number (``1e999`` or ``NaN`` in the JSON text) is not
        # the saved form: only the tagged form is.
        raise ValueError(
            f"a saved NaN or infinite float must be saved as "
            f'{{"float": "nan" | "inf" | "-inf"}}, got the bare number {saved!r}'
        )
    return saved  # pyright: ignore[reportReturnType]  # checked above


def saved_form(value: ConstantValue) -> object:
    """The saved (JSON) form of a constant value.

    A ``bytes`` value as hex text; a NaN or infinite float as
    ``{"float": "nan" | "inf" | "-inf"}``, the form ``Condition`` saves
    (``float_values.non_finite_float_config``; a NaN's payload is not kept); every
    other value as itself (``-0.0`` stays ``-0.0``).
    """
    if isinstance(value, bytes):
        return value.hex()
    if type(value) is float and not math.isfinite(value):
        return non_finite_float_config(value)
    return value
