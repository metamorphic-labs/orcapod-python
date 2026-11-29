"""Multiplicity-preserving argument groups for commutative operators."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import Generic, TypeVar

_T_co = TypeVar("_T_co", covariant=True)


@dataclass(frozen=True, slots=True, eq=False)
class SymmetricGroup(Generic[_T_co]):
    """A list of interchangeable occurrences, with repeats preserved."""

    members: tuple[_T_co, ...]

    def __eq__(self, other: object) -> bool:
        """Compare argument multiplicities without comparing their positions."""
        if not isinstance(other, SymmetricGroup):
            return NotImplemented
        return Counter(self.members) == Counter(other.members)

    def __hash__(self) -> int:
        """Keep groups hashable for nested declarations."""
        return hash(frozenset(Counter(self.members).items()))
