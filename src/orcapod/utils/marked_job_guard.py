"""Every public entry point of a job and its nodes refuses once the job is marked.

Developer decision INTERRUPT-B (ITL-2210): an operation that changes a job (a bind,
a compile, a setter, a template import, a recording) and is interrupted leaves the
job marked, and a marked job is unusable: it is rebuilt. A job node is reached by
many public methods (runs, reads, stored-record reads, setters, attachments,
stream conveniences); checking each by hand missed some. So the check is applied
to a class as a whole, by ``refuse_public_members``: every public method and every
property setter of the class, its inherited ones included, first asks the guard,
except the members the class lists as pure inspection (they read no data and
change nothing). A public member added later refuses until it is classified.
"""

from __future__ import annotations

import functools
import inspect
import sys
from collections.abc import Callable
from types import FrameType
from typing import Any, Protocol


class MarkableJobProtocol(Protocol):
    """A job whose interrupted operations mark it unusable (ITL-2210).

    The job nodes reach their owning job through this protocol, so a node module
    imports no pipeline module to refuse a use of a marked job. It is defined
    here, in a module that imports nothing of Orcapod: the package
    ``orcapod.protocols`` imports the side-effect module, which mixes in the
    node guard.
    """

    def _refuse_use_if_interrupted(self, action: str) -> None:
        """Refuse ``action`` on the job's nodes once an interruption marked the job.

        Args:
            action: What is refused, as the message says it ("read a node of").

        Raises:
            RuntimeError: If the job is marked, unless the calling thread is running
                one of the job's operations that has not been interrupted.
        """
        ...


# Set on a guarded function, so a subclass does not wrap an inherited one again.
_GUARDED = "__orcapod_refuses_when_marked__"


def is_guarded(member: object) -> bool:
    """Whether ``member`` (a function or a property setter) asks the guard first.

    Args:
        member: A class attribute or a property's setter.

    Returns:
        Whether it was wrapped by ``refuse_public_members``.
    """
    return bool(getattr(member, _GUARDED, False))


def _guarded(
    function: Callable[..., Any],
    action: str,
    guard: Callable[[Any, str], None],
    call: Callable[..., Any] | None = None,
) -> Callable[..., Any]:
    """``function``, asking ``guard`` with ``action`` before it does anything.

    Args:
        function: The member's function, whose name and signature the wrapper
            takes.
        action: What a refusal names.
        guard: Called with the instance and ``action``; raises to refuse.
        call: What the wrapper calls once the guard passed, with the instance
            and the arguments; ``function`` when not given.

    Returns:
        The wrapper. Every wrapper shares one code object (``_GUARD_CODE``).
    """
    target = function if call is None else call

    @functools.wraps(function)
    def guarded(self: Any, /, *args: Any, **kwargs: Any) -> Any:
        guard(self, action)
        return target(self, *args, **kwargs)

    setattr(guarded, _GUARDED, True)
    mark_coroutine = getattr(inspect, "markcoroutinefunction", None)
    if mark_coroutine is not None and inspect.iscoroutinefunction(function):
        guarded = mark_coroutine(guarded)
    return guarded


def _inherited(cls: type, name: str) -> Any:
    """The attribute ``name`` of the first class after ``cls`` in its MRO that has it."""
    for klass in cls.__mro__[1:]:
        if name in vars(klass):
            return vars(klass)[name]
    raise AttributeError(name)


def _call_inherited(cls: type, name: str) -> Callable[..., Any]:
    """Call ``name`` as inherited by ``cls``, looked up at each call.

    A wrapper of an inherited method calls the base class's attribute as it is
    when called, so a later change of the base's method (a test's patch) is seen,
    as without the wrapper.
    """

    def call(self: Any, /, *args: Any, **kwargs: Any) -> Any:
        return _inherited(cls, name).__get__(self, type(self))(*args, **kwargs)

    return call


def _get_inherited(cls: type, name: str) -> Callable[[Any], Any]:
    """Read the property ``name`` as inherited by ``cls``, looked up at each read."""

    def get(self: Any) -> Any:
        return _inherited(cls, name).__get__(self, type(self))

    return get


def _set_inherited(cls: type, name: str) -> Callable[[Any, Any], None]:
    """Assign the property ``name`` as inherited by ``cls``, looked up at each call."""

    def set_(self: Any, value: Any) -> None:
        _inherited(cls, name).__set__(self, value)

    return set_


def _guard_code() -> Any:
    """The code object every guard wrapper shares."""
    return _guarded(lambda self: None, "", lambda node, action: None).__code__  # pyright: ignore[reportFunctionMemberAccess]  # the wrapper is a function


_GUARD_CODE = _guard_code()


def caller_frame(depth: int) -> FrameType:
    """``sys._getframe(depth)`` as the calling function sees it, past guard wrappers.

    A method that takes its caller's frame (to show a warning at the user's line)
    is called through its guard wrapper; the wrappers between are skipped. The
    frame is taken with ``sys._getframe``, so an audit hook sees the frame
    returned, as for a direct call.

    Args:
        depth: The depth the caller would pass to ``sys._getframe``.

    Returns:
        That frame, counting no guard wrapper.

    Raises:
        ValueError: If the stack is not that deep.
    """
    frame: FrameType | None = sys._getframe(1)  # pyright: ignore[reportPrivateUsage]  # the calling function, as the warnings module does
    level = counted = 0
    while counted < depth:
        frame = frame.f_back if frame is not None else None
        if frame is None:
            raise ValueError("call stack is not deep enough")
        level += 1
        if frame.f_code is not _GUARD_CODE:
            counted += 1
    return sys._getframe(level + 1)  # pyright: ignore[reportPrivateUsage]  # the frame found, taken as a direct call would


def refuse_public_members(
    cls: type,
    *,
    inspection: frozenset[str],
    action_of: Callable[[str], str],
    setter_action_of: Callable[[str], str],
    guard: Callable[[Any, str], None],
) -> None:
    """Make every public method and property setter of ``cls`` ask ``guard`` first.

    Inherited members are wrapped on ``cls`` itself, so a base class shared with
    streams outside any job is unchanged; such a wrapper calls the base's member
    as it is when called. A member already wrapped (inherited from a guarded
    class) is left as it is. A property getter reads an attribute and is not
    guarded; its setter is. A class or static method uses no instance, so it
    reaches no job and is not wrapped.

    Args:
        cls: The class to guard.
        inspection: The public members that read no data and change nothing,
            left unwrapped.
        action_of: The action a refused method's message names, by method name.
        setter_action_of: The action a refused property setter's message names,
            by property name.
        guard: Called with the instance and the action before the member runs;
            raises to refuse.

    Raises:
        TypeError: If a public callable member is neither a function, a property,
            a class or static method nor listed in ``inspection``: it must be
            classified.
    """
    for name in dir(cls):
        if name.startswith("_") or name in inspection:
            continue
        member = inspect.getattr_static(cls, name)
        own = name in vars(cls)
        if isinstance(member, (type, classmethod, staticmethod)):
            # A class held as data (a job's node classes), or a class or static
            # method, which does not use an instance and so reaches no job.
            continue
        if isinstance(member, property):
            if member.fset is None or is_guarded(member.fset):
                continue
            setter = _guarded(
                member.fset,
                setter_action_of(name),
                guard,
                None if own else _set_inherited(cls, name),
            )
            getter = member.fget if own else _get_inherited(cls, name)
            setattr(cls, name, property(getter, setter, member.fdel, member.__doc__))
        elif inspect.isfunction(member):
            if not is_guarded(member):
                call = None if own else _call_inherited(cls, name)
                setattr(cls, name, _guarded(member, action_of(name), guard, call))
        elif callable(member) or hasattr(type(member), "__get__"):
            raise TypeError(
                f"{cls.__name__}.{name} is neither a method nor a property: list it "
                "among the class's inspection members, or make it one (ITL-2210)."
            )
