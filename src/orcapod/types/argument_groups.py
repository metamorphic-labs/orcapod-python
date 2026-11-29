"""Multiplicity-preserving argument groups for commutative operators."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Generic, TypeVar

from orcapod.types import ContentHash

_T_co = TypeVar("_T_co", covariant=True)


@dataclass(frozen=True, slots=True)
class SymmetricGroup(Generic[_T_co]):
    """A list of interchangeable occurrences, with repeats preserved."""

    members: tuple[_T_co, ...]


def pipeline_order(hashes: Sequence[ContentHash]) -> list[int]:
    """Order input positions by pipeline digest, keeping every occurrence.

    Equal hashes leave positions provisional. Each identity chain sorts its
    own values within a tie. A Join row instead permutes whole operand bundles.
    """
    return sorted(range(len(hashes)), key=lambda index: hashes[index].to_hex())
