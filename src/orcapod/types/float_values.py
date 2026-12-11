"""How a saved config holds a NaN or infinite float: the one form ``Condition`` and
``Constant`` share (ITL-2213).

JSON has no number for a NaN or an infinity, so a saved value holds one as
``{"float": "nan" | "inf" | "-inf"}`` (``non_finite_float_config``, read back by
``non_finite_float_from_config``).
"""

from __future__ import annotations

import math

FLOAT_CONFIG_KEY = "float"
"""The key of a NaN or infinite float's saved form."""

_NON_FINITE_TEXTS = ("nan", "inf", "-inf")


def non_finite_float_config(value: float) -> dict[str, str]:
    """Return the saved form of a NaN or infinite float.

    Args:
        value: A NaN or infinite float (a NaN's payload is not kept).

    Returns:
        ``{"float": "nan" | "inf" | "-inf"}``.
    """
    if math.isfinite(value):
        raise ValueError(f"{value!r} is finite: it is saved as a JSON number")
    return {
        FLOAT_CONFIG_KEY: "nan" if value != value else ("inf" if value > 0 else "-inf")
    }


def non_finite_float_from_config(saved: object) -> float | None:
    """Return the float a saved ``{"float": "nan" | "inf" | "-inf"}`` form names.

    Args:
        saved: A saved value.

    Returns:
        The float, or ``None`` when ``saved`` is not exactly that form (one key,
        ``"float"``, and one of the three texts).
    """
    if isinstance(saved, dict) and len(saved) == 1:  # pyright: ignore[reportUnknownArgumentType]
        ((key, text),) = saved.items()  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
        if key == FLOAT_CONFIG_KEY and text in _NON_FINITE_TEXTS:
            return float(text)  # pyright: ignore[reportUnknownArgumentType]
    return None
