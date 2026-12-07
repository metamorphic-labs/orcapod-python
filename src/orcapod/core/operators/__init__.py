from typing import cast

from .add_tags import AddTags
from .batch import Batch
from .column_selection import (
    DropColumns,
    DropDataColumns,
    DropTagColumns,
    SelectColumns,
    SelectDataColumns,
    SelectTagColumns,
)
from .drop_nulls import DropNulls
from .explode import Explode
from .filter import Filter
from .filters import PolarsFilter
from .group_by import GroupBy
from .index import Index
from .join import Join
from .mappers import MapColumns, MapData, MapTags
from .merge_join import MergeJoin
from .pick import Pick
from .provisional import PROVISIONAL_OPERATORS
from .rejoin import Rejoin
from .semijoin import SemiJoin
from .tag_by import TagBy

__all__ = [
    "Join",
    "Rejoin",
    "MergeJoin",
    "SemiJoin",
    "MapTags",
    "MapData",
    "MapColumns",
    "Batch",
    "Explode",
    "GroupBy",
    "SelectTagColumns",
    "SelectDataColumns",
    "DropTagColumns",
    "DropDataColumns",
    "SelectColumns",
    "DropColumns",
    "PolarsFilter",
    "Filter",
    "DropNulls",
    "AddTags",
    "Pick",
    "Index",
    "TagBy",
    "PROVISIONAL_OPERATORS",
]

# Snapshot the library's operator classes independently of the mutable save registry.
BUILTIN_OPERATOR_TYPES = frozenset(
    value
    for name in __all__
    if isinstance(value := cast(object, globals()[name]), type)
)
