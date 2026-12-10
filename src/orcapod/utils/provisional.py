"""Warnings for provisional features and tracking of provisional identities (ITL-1266).

A feature whose identity is not frozen with the current data context can be a
provisional operator (``core/operators/provisional.py``), a provisional source
(``core/sources/provisional.py``) or a provisional pod (``core/provisional_pods.py``). Its hashes
may change in a later release, so the golden values that depend on it are kept outside
the frozen golden files.
Each such feature calls ``note_provisional_use`` with its name whenever it is used,
before its once-per-process warning; ``recording_provisional_uses`` collects those names
for a block of code. The golden hash tool runs each golden case inside one, so a case that
uses a provisional feature it does not declare is refused. Recording changes no warning:
the warnings keep their own once-per-process bookkeeping.
"""

from __future__ import annotations

import threading
import warnings
from collections.abc import Iterator
from contextlib import contextmanager

from orcapod.errors import ProvisionalHashWarning
from orcapod.utils.warning_utils import outside_orcapod_stacklevel

_lock = threading.RLock()
_recorders: list[set[str]] = []
_issued: set[str] = set()
# Names whose warning is being issued; read and written under ``_lock`` only.
_issuing: set[str] = set()


def note_provisional_use(name: str) -> None:
    """Record that the provisional feature ``name`` was used.

    Every block recording at the time (``recording_provisional_uses``) receives the name,
    whichever thread used the feature.

    Args:
        name: The feature's name, e.g. ``PolarsFilter``.
    """
    with _lock:
        for recorder in _recorders:
            recorder.add(name)


@contextmanager
def recording_provisional_uses() -> Iterator[set[str]]:
    """Collect the names of the provisional features used inside the block.

    Blocks may nest; each receives every name noted while it is open.

    Yields:
        The set of names noted so far; it keeps growing until the block exits.
    """
    recorder: set[str] = set()
    with _lock:
        _recorders.append(recorder)
    try:
        yield recorder
    finally:
        with _lock:
            # By identity: two recorders holding the same names are equal sets.
            index = next(i for i, r in enumerate(_recorders) if r is recorder)
            del _recorders[index]


def provisional_class_name(cls: type) -> str | None:
    """The provisional class ``cls`` is, or derives from.

    Args:
        cls: A class that may set ``PROVISIONAL = True`` (an operator, source or pod).

    Returns:
        The name of the nearest class in ``cls``'s method resolution order that sets
        ``PROVISIONAL = True`` itself, or ``None`` when ``cls`` is not provisional.
    """
    if not getattr(cls, "PROVISIONAL", False):
        return None
    for klass in cls.__mro__:
        if klass.__dict__.get("PROVISIONAL") is True:
            return klass.__name__
    return None


def warn_provisional_use(
    name: str, message: str, *, record_identity: bool = True
) -> None:
    """Warn once per feature per process and optionally record identity use.

    With ``record_identity``, the use is noted every time (``note_provisional_use``).
    ``ProvisionalHashWarning`` is issued the first time ``name`` is used in the process.
    While ``warnings.warn`` runs, ``name`` is marked as being issued, under the lock:
    a use made by a warning handler (``warnings.showwarning``) on the same thread
    during that call does not warn again, while a use on another thread waits for the
    call to end. ``name`` is recorded as issued only when ``warnings.warn`` returns, so
    under an error filter every use raises, and a use waiting on another thread warns
    when the first call raised. It is attributed to the first frame outside Orcapod, the code that
    used the feature.

    Args:
        name: The feature's name, e.g. ``PolarsFilter`` or ``PollingSource``.
        message: The warning text.
        record_identity: Whether golden cases must declare this provisional identity.
            Pass false for provisional APIs that do not change the hash freeze.
    """
    if record_identity:
        note_provisional_use(name)
    if name in _issued:
        return
    with _lock:
        # Being issued is seen only under the lock, which the issuing thread holds:
        # so only by a warning handler that uses the feature again on that thread
        # (the lock is reentrant), which neither warns again nor recurses. Another
        # thread waits for the lock and sees the outcome: issued, or not (it raised).
        if name in _issued or name in _issuing:
            return
        _issuing.add(name)
        try:
            warnings.warn(
                message, ProvisionalHashWarning, stacklevel=outside_orcapod_stacklevel()
            )
            _issued.add(name)
        finally:
            _issuing.discard(name)


def reset_provisional_use_warnings() -> None:
    """Forget which provisional features have warned, so each warns again.

    A test hook: a test that checks a warning starts as a new process would.
    """
    with _lock:
        _issued.clear()
