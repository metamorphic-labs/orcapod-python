"""The output channel of Arrow record batches (ITL-1347).

``OutputChannel`` implements ``RecordBatchOutput``
(``orcapod.protocols.core_protocols.streams``): the producer side of a
node's async output. Each consumer reads through its own ``InputChannel``
(``open_reader``, ``orcapod.core.streams.record_batch_input``), which is the fan-out. The
stream is primary and owns the description (keys, schemas, data context, pipeline hash); a
channel refers to its stream and restates nothing. Once closed, an output channel gives its
rows back as a stream (``OutputChannel.result``). A stream is made from record batches by
one function, ``stream_from_batches`` of ``orcapod.core.operators.static_output_pod``; a
channel is opened on a complete stream by ``stream.open_channel()``.
"""

from __future__ import annotations

import asyncio
from collections import deque
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa
import pyarrow.compute as pc

from orcapod.channels import ChannelClosed
from orcapod.core.output_bindings import (
    capture_output_bindings,
    require_current_bindings,
)
from orcapod.core.operators.static_output_pod import (
    BatchStreams,
    declared_token_types,
    settle_token_types,
)
from orcapod.core.streams.base import row_built_names
from orcapod.core.streams.record_batch_input import InputChannel
from orcapod.errors import UpstreamFailedError
from orcapod.system_constants import constants
from orcapod.utils import arrow_utils, schema_utils

if TYPE_CHECKING:
    from orcapod.protocols.core_protocols import StreamProtocol

BATCH_BUFFER_SIZE = 8
"""How many Arrow record batches an input channel queues before its producer waits."""


class _OutputFeed:
    """One reader of an output channel, with its own position."""

    def __init__(self, output: OutputChannel) -> None:
        """Make a reader of ``output`` at the start of what it sends.

        Args:
            output: The output channel read.
        """
        self._output = output
        self.open = True
        # With retained batches: this reader's position among them. Without: the
        # batches sent and not yet read by this reader.
        self.position = 0
        self.queue: deque[pa.RecordBatch] = deque()

    async def next(self) -> pa.RecordBatch | None:
        """Return this reader's next record batch, or ``None`` at the end.

        Waits while nothing is there for it. A failed output raises at once, with
        batches still unread. Without ``retain``, taking a batch frees room in this
        reader's queue and wakes a producer waiting for it.

        Raises:
            UpstreamFailedError: If the output failed.
        """
        output = self._output
        while self.open:
            if output._error is not None:  # pyright: ignore[reportPrivateUsage]
                raise output._upstream_failed()  # pyright: ignore[reportPrivateUsage]
            require_current_bindings(output._bindings)  # pyright: ignore[reportPrivateUsage]
            if output._retain:  # pyright: ignore[reportPrivateUsage]
                if self.position < len(output._batches):  # pyright: ignore[reportPrivateUsage]
                    self.position += 1
                    return output._batches[self.position - 1]  # pyright: ignore[reportPrivateUsage]
            elif self.queue:
                batch = self.queue.popleft()
                output._notify()  # pyright: ignore[reportPrivateUsage]  # room for the producer
                return batch
            if output._end_published:  # pyright: ignore[reportPrivateUsage]
                return None
            await output._changed.wait()  # pyright: ignore[reportPrivateUsage]
        return None

    @property
    def opened_on(self) -> StreamProtocol | None:
        """``None``: a reader of an output reads what its producer sends."""
        return None

    def close(self) -> None:
        """Stop reading and unregister from the output.

        The queued batches are dropped and a producer waiting for room in this
        reader's queue is woken: it no longer waits for this reader.
        """
        self.open = False
        self.queue.clear()
        output = self._output
        readers = output._readers  # pyright: ignore[reportPrivateUsage]
        if self in readers:
            readers.remove(self)  # a send no longer walks it
        output._notify()  # pyright: ignore[reportPrivateUsage]  # the producer stops waiting


class OutputChannel:
    """The producer side of a node's async output, in Arrow record batches.

    The Arrow-record-batch form of ``WritableChannel``. Its ``stream`` is the producing
    node, or the stream the output is of: the description of every record batch sent.
    Each consumer reads through its own input channel (``open_reader``), which is the
    fan-out. Once closed, ``result`` gives the output as an ordinary stream.

    Args:
        stream: The describing stream.
        retain: Keep every record batch sent, so that ``result`` can give the output
            stream. Readers then read the kept batches at their own position, a reader
            may be opened at any time, and ``send`` never waits. Without it, ``send``
            waits until every reader has room, so the slowest reader sets the pace,
            and ``result`` raises.
        buffer_size: Without ``retain``, how many record batches each reader queues
            before ``send`` waits.
        hold_end: Hold the end back from the readers after ``close``, until
            ``release_end``: the producer's own work after its last batch (a job
            node's kept output, store, modified time and end hook) can still fail the
            output, so no reader takes it for complete before that work succeeded.
            ``result`` is available from ``close`` on.
    """

    def __init__(
        self,
        stream: StreamProtocol,
        *,
        retain: bool = True,
        buffer_size: int = BATCH_BUFFER_SIZE,
        hold_end: bool = False,
    ) -> None:
        """Make an output channel for ``stream``'s rows (the arguments: see the class).

        Raises:
            ValueError: If ``buffer_size`` is less than 1.
        """
        if buffer_size < 1:
            raise ValueError(f"buffer_size must be at least 1, got {buffer_size}")
        self._stream = stream
        self._bindings = capture_output_bindings(stream)
        self._retain = retain
        self._buffer_size = buffer_size
        self._batches: list[pa.RecordBatch] = []
        self._readers: list[_OutputFeed] = []
        self._sent = 0
        # Sends waiting for a reader's room (``retain=False`` only).
        self._sending = 0
        self._send_lock = asyncio.Lock()
        self._closed = False
        # Whether readers see the end: at ``close``, or at ``release_end`` when held.
        self._hold_end = hold_end
        self._end_published = False
        self._error: BaseException | None = None
        self._result: StreamProtocol | None = None
        # The schema every record batch must have: the description's, or the first
        # batch's when the stream cannot say its Arrow types without rows.
        self._schema: pa.Schema | None = None
        self._schema_known = False
        # Concrete token types, or the types settled by the populated batches.
        self._token_types: dict[str, pa.DataType] = {}
        self._has_declared_tokens = False
        # The stream's data keys (data-tags included), for the token-shape check.
        self._data_keys: tuple[str, ...] = ()
        # The column order of the channel's batches: the first batch with rows'.
        self._order: list[str] | None = None
        self._changed = asyncio.Event()
        # The maker of streams of its batches, shared by every reader.
        self._batch_streams = BatchStreams(stream)

    @property
    def stream(self) -> StreamProtocol:
        """The stream whose rows are written here: the description."""
        return self._stream

    @property
    def sent_rows(self) -> bool:
        """Whether a record batch with rows was sent."""
        return self._sent > 0

    def _notify(self) -> None:
        """Wake everything waiting on this channel: readers and a waiting ``send``."""
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()

    def _upstream_failed(self) -> UpstreamFailedError:
        """The error a reader or a send meets on a failed output, caused by its cause."""
        error = self._error
        assert error is not None
        failure = UpstreamFailedError(
            f"The input from {_named(self._stream)} did not finish: its producer "
            + f"failed with {type(error).__name__}: {error}"
        )
        failure.__cause__ = error
        return failure

    def _raise_if_ended(self) -> None:
        """Raise what a send meets on an ended channel: closed, or failed."""
        if isinstance(self._error, _ClosedDuringSend):
            raise ChannelClosed(str(self._error))
        if self._error is not None:
            raise self._upstream_failed()
        if self._closed:
            raise ChannelClosed("Cannot send to a closed channel")
        require_current_bindings(self._bindings)

    def _check_schema(self, batch: pa.RecordBatch) -> pa.RecordBatch:
        """Check ``batch`` against the channel's description; return it in the
        channel's column order.

        The columns are compared by name, not by position: a result's column order
        may follow its input's arrangement where the description follows another
        (an order-only difference, which no stored table depends on). The first batch
        with rows fixes the channel's column order, and a later batch is put into it,
        so that the batches can be put under one another.

        Raises:
            ValueError: If the batch's columns are not the stream's.
        """
        names = batch.schema.names
        if len(set(names)) != len(names):
            repeated = sorted({name for name in names if names.count(name) > 1})
            raise ValueError(
                f"A record batch sent as {_named(self._stream)} has a column more than "
                + f"once: {repeated}."
            )
        self.read_description()
        schema = self._schema
        if schema is None:
            # No Arrow types in the description: the first batch that passes sets them
            # (they must be in the large variants), but the names are still the
            # stream's, in no guaranteed order (an undeclared description gives names
            # only). A refused batch sets nothing.
            names = batch.schema.names
            if sorted(names) != sorted(row_built_names(names, self._stream.keys())):
                raise ValueError(
                    f"A record batch sent as {_named(self._stream)} does not have that "
                    + f"stream's columns: it has {names}, the stream's keys are "
                    + f"{self._stream.keys()}."
                )
            schema = batch.schema
        mismatch = _schema_mismatch(schema, batch)
        if mismatch is not None:
            raise ValueError(
                f"A record batch sent as {_named(self._stream)} does not have that "
                + f"stream's columns: {mismatch}."
            )
        token_types = settle_token_types(
            batch, self._token_types, check_empty=self._has_declared_tokens
        )
        # The token-shape rule (ITL-1491), as a stream built from a table checks it
        # (ITL-1526): each batch on its own, the first and an empty one included, after
        # the token types are settled, from
        # the columns' types and the token columns' null counts; no value is read.
        sent = pa.Table.from_batches([batch])
        data_columns = [n for n in self._data_keys if n in sent.column_names]
        if found := schema_utils.token_shape_violations(sent, sent, data_columns):
            raise schema_utils.token_shape_error(found)
        self._schema = schema
        self._token_types = token_types
        fields = []
        for field in batch.schema:
            if field.name.startswith(constants.SYSTEM_TAG_PREFIX):
                field = schema.field(field.name)
            elif field.name.startswith(constants.SOURCE_PREFIX):
                field = arrow_utils.source_info_field(field.name, field.type)
            fields.append(field)
        if any(
            field.nullable != sent.nullable
            for field, sent in zip(fields, batch.schema, strict=True)
        ):
            batch = pa.RecordBatch.from_arrays(batch.columns, schema=pa.schema(fields))
        if batch.num_rows:
            if self._order is None:
                self._order = names
            elif names != self._order:
                batch = batch.select(self._order)
        return batch

    def read_description(self) -> None:
        """Read what the channel's stream declares for its batches, once.

        Its Arrow schema and token types, which every batch sent is checked against,
        and the description its readers make streams of their batches with. Done by
        the first send, or before (a job reads every description of its batch region
        in one zero-row derivation, ITL-1347); reads no row.
        """
        if self._schema_known:
            return
        self._schema = _description(self._stream)
        self._token_types = declared_token_types(self._stream, self._schema)
        self._has_declared_tokens = bool(self._token_types)
        self._data_keys = tuple(self._stream.keys()[1])
        self._schema_known = True
        # The readers' streams take the same declared token types.
        self._batch_streams.read_description(dict(self._token_types))

    async def send(self, batch: pa.RecordBatch) -> None:
        """Send one Arrow record batch of the stream's transport columns.

        A batch with no rows is checked and not kept. Without ``retain``, sends are
        taken one at a time, so every reader gets the batches in one order. A send
        waiting for a reader's room when the channel is closed or failed raises at
        once and publishes nothing more.

        Any abort of a send that has reached one reader and not yet all of them (a
        close, a failure, a cancellation, any error) fails the channel: readers never
        complete normally with different inputs. Every reader's next read then raises
        ``UpstreamFailedError``, caused by the abort (a ``ChannelClosed`` for a close).
        A send aborted before it reached any reader leaves the channel as it was.

        Raises:
            ChannelClosed: If the channel is closed.
            UpstreamFailedError: If the channel failed (``fail``); its cause is the
                producer's error.
            ValueError: If the batch's schema is not the stream's.
        """
        self._raise_if_ended()
        batch = self._check_schema(batch)
        if not batch.num_rows:
            return
        self._sent += 1
        if self._retain:
            self._batches.append(batch)
            self._notify()
            return
        # One send at a time, so every reader gets the batches in one order.
        async with self._send_lock:
            self._raise_if_ended()
            self._sending += 1
            delivered = False
            try:
                for reader in list(self._readers):
                    # The slowest reader sets the pace; one that closed is not waited
                    # for.
                    while reader.open and len(reader.queue) >= self._buffer_size:
                        await self._changed.wait()
                        self._raise_if_ended()
                    if reader.open:
                        reader.queue.append(batch)
                        delivered = True
                        # At once, not after the last reader: this reader may be
                        # waiting for the batch while the send waits for another
                        # reader's room.
                        self._notify()
            except BaseException as error:
                # A send that reached a reader and stops before the others (cancelled,
                # or any error) fails the channel, as a close during it does.
                if delivered and self._error is None:
                    self._error = error
                    self._notify()
                raise
            finally:
                self._sending -= 1

    async def close(self) -> None:
        """Complete the output. A second close does nothing; never waits.

        A close that comes while a send is waiting for a reader's room does not
        complete the output: that send may have reached some readers and not others,
        and readers never complete normally with different inputs. The channel fails
        instead: the waiting send raises ``ChannelClosed``, and every reader's next
        read raises ``UpstreamFailedError`` whose cause is a ``ChannelClosed``.

        An output that holds its end (``hold_end``) is complete for its producer
        (no more sends, ``result`` available); its readers see the end at
        ``release_end``.
        """
        if self._closed or self._error is not None:
            return
        if self._sending:
            self._error = _ClosedDuringSend(
                f"The output of {_named(self._stream)} was closed while a record "
                + "batch was being sent to its readers."
            )
        else:
            self._closed = True
            self._end_published = not self._hold_end
        self._notify()

    def release_end(self) -> None:
        """Let the readers see the end of a closed output that holds it (``hold_end``).

        Does nothing on an output that is not closed, failed, or already shows its
        end.
        """
        if self._closed and self._error is None and not self._end_published:
            self._end_published = True
            self._notify()

    def fail(self, error: BaseException) -> None:
        """End the output with the producer's failure or cancellation.

        Every reader's next read raises ``UpstreamFailedError`` (its cause is
        ``error``), never a normal end. The failure is seen at once: record batches a
        reader has not yet read are not delivered first, so no consumer acts on part of
        a failed output. Does nothing on a channel already failed, or closed with its
        end shown to the readers; a closed output that holds its end (``hold_end``)
        fails.

        Args:
            error: The producer's error.
        """
        if not self._end_published and self._error is None:
            self._error = error
            self._notify()

    def open_reader(self) -> InputChannel:
        """Open an input channel for one consumer, with its own position.

        Raises:
            ValueError: Without ``retain``, once a record batch has been sent: the
                reader would miss it.
        """
        if not self._retain and self._sent:
            raise ValueError(
                f"A reader of {_named(self._stream)} must be opened before the first "
                + "record batch is sent: this output channel does not retain what it "
                + "sent (retain=False)."
            )
        feed = _OutputFeed(self)
        if not self._retain:
            self._readers.append(feed)
        return InputChannel(self._stream, feed, batch_streams=self._batch_streams)

    def result(self) -> StreamProtocol:
        """Return the output as a stream, once the channel is closed.

        The concatenation of the record batches sent, in the order sent, with the
        description and identity of ``stream`` (``stream_from_batches``); the same
        object on every call.

        Raises:
            RuntimeError: If the channel is not closed, failed, or does not retain.
        """
        if self._error is not None:
            raise RuntimeError(
                f"The output of {_named(self._stream)} has no result: its producer "
                + f"failed with {type(self._error).__name__}: {self._error}"
            ) from self._error
        if not self._retain:
            raise RuntimeError(
                f"The output of {_named(self._stream)} was not retained "
                + "(retain=False), so it has no result stream."
            )
        if not self._closed:
            raise RuntimeError(
                f"The output of {_named(self._stream)} is not closed yet; its result "
                + "is a stream only once it is complete."
            )
        require_current_bindings(self._bindings)
        if self._result is None:
            # ``stream_from_batches``, with the description its readers read.
            result = self._batch_streams(self._batches, declared_schema=self._schema)
            require_current_bindings(self._bindings)
            self._result = result
        return self._result


def _description(stream: StreamProtocol) -> pa.Schema | None:
    """The Arrow schema the stream declares for its record batches, or ``None``.

    ``stream.arrow_schema()``: never computes, reads or polls a row. ``None`` when its
    types are not declared (``arrow_types_declared`` is false: an unbound slot, a
    source not polled yet, a narrower bind whose rows decide), or when its columns
    are known only from rows (an empty schema): the first batch then sets the types,
    and the names are checked against the stream's keys.

    Args:
        stream: The describing stream.
    """
    if not stream.arrow_types_declared:
        return None
    schema = stream.arrow_schema()
    return schema if len(schema) else None


def _named(stream: Any) -> str:  # pyright: ignore[reportExplicitAny]  # any stream or node
    """How an error names a stream: its label, or what it prints as."""
    label = getattr(stream, "label", None)
    return repr(label) if label else repr(stream)


def _is_token_type(kind: pa.DataType) -> bool:
    """Whether ``kind`` is a source-info token type: ``large_string``, or a list of one.

    The list may be a large list (what ``Batch``, ``GroupBy`` and ``MergeJoin``
    build) or a fixed-size list (a hand-built stream's, kept as declared: ITL-1491).
    """
    if pa.types.is_large_string(kind):
        return True
    if isinstance(kind, (pa.LargeListType, pa.FixedSizeListType)):
        return _is_token_type(kind.value_type)  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
    return False


def _schema_mismatch(declared: pa.Schema, batch: pa.RecordBatch) -> str | None:
    """Say how a record batch's columns differ from a channel's, or ``None``.

    The batch must have the description's columns, compared by name (their order is
    not compared: the channel keeps one order of its own), each with exactly
    the description's type in its large variant (no other representation is taken and
    converted: type strictness), the same nullability (and no null where the
    description's field is not nullable) and the same field metadata. A
    ``null`` type of the description (anywhere in a column's type) is carried as
    ``large_string`` outside system tags, and only null values are taken there.
    System-tag field metadata must match the description. Source-info fields in
    transit are nullable. The channel checks token types separately against the
    concrete stream, or settles them across batches when no type is declared.
    """
    sent = batch.schema
    if sorted(declared.names) != sorted(sent.names):
        return f"it has {sent.names}, the stream has {declared.names}"
    for index, column in enumerate(sent):
        expected = declared.field(column.name)
        system_tag = column.name.startswith(constants.SYSTEM_TAG_PREFIX)
        carried = arrow_utils.normalize_to_large_types(
            expected.type, keep_null=system_tag
        )
        if column.name.startswith(constants.SOURCE_PREFIX):
            if not _is_token_type(column.type):
                return f"column {column.name!r} is {column.type}, not a token type"
            # A row builds the field anew, so the field itself has no metadata; its
            # type is the stream's, the metadata of a list's item field included.
            if column.metadata:
                return f"column {column.name!r} carries field metadata"
            continue
        if column.type != carried:
            return f"column {column.name!r} is {column.type}, the stream's is {carried}"
        if carried != expected.type and not _holds_only_nulls(
            batch.column(index), expected.type
        ):
            return (
                f"column {column.name!r} holds values where the stream's type "
                + f"{expected.type} holds only nulls"
            )
        if not system_tag and expected.nullable != column.nullable:
            flags = {True: "nullable", False: "not nullable"}
            return (
                f"column {column.name!r} is {flags[column.nullable]}, the stream's is "
                + flags[expected.nullable]
            )
        if not expected.nullable and batch.column(index).null_count:
            # The flag says nothing about the values: a field marked non-nullable
            # may still hold nulls, which a reader of the stream never expects.
            return f"column {column.name!r} holds nulls, the stream's is not nullable"
        if inner := _null_under_non_nullable(batch.column(index), carried):
            return (
                f"column {column.name!r} holds a null in {inner}, which the stream's "
                + "type declares not nullable"
            )
        if (expected.metadata or None) != (column.metadata or None) or not (
            column.type.equals(carried, check_metadata=True)
        ):
            if system_tag:
                return f"column {column.name!r} carries field metadata that differs from its stream"
            return (
                f"column {column.name!r} has field metadata {column.metadata} (or in "
                + f"its type {column.type}), the stream's is {expected.metadata}"
            )
    return None


def _null_under_non_nullable(
    array: pa.Array[Any],  # pyright: ignore[reportExplicitAny]  # any column
    kind: pa.DataType,
    path: str = "",
) -> str | None:
    """Where a nested field ``kind`` declares not nullable holds a null, or ``None``.

    Judged on the values the array carries: a struct child under a null struct row,
    and the items of a null list, are not values. Struct children, list items (of
    every list kind), map keys and map items are followed to any depth.

    Args:
        array: A column as sent.
        kind: Its declared type (the column's type, with its nested flags).
        path: The path of ``array`` inside the column, for the answer.

    Returns:
        The path of the first such field (``.a``, ``[]``, ``{key}``, ``{}``), or
        ``None``.
    """
    if isinstance(kind, pa.StructType):
        children = cast("pa.StructArray", array).flatten()  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        valid = pc.is_valid(array)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        for position in range(kind.num_fields):
            field = kind.field(position)
            child = children[position]  # pyright: ignore[reportUnknownVariableType]
            where = f"{path}.{field.name}"
            if (
                not field.nullable
                and pc.any(  # pyright: ignore[reportUnknownMemberType]
                    pc.and_(pc.is_null(child), valid)  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
                ).as_py()
            ):
                return where
            # A child under a null row reads as null in ``flatten``: keep only the
            # rows where the struct is valid before looking deeper.
            if inner := _null_under_non_nullable(
                child.filter(valid), field.type, where
            ):  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
                return inner
        return None
    if isinstance(kind, pa.MapType):
        item = kind.item_field
        keys, values = _map_entries(cast("pa.MapArray[Any, Any]", array))  # pyright: ignore[reportExplicitAny]  # any map
        # A key is never null; what it holds may be (a struct key's children).
        if inner := _null_under_non_nullable(keys, kind.key_type, f"{path}{{key}}"):
            return inner
        where = f"{path}{{}}"
        if not item.nullable and values.null_count:
            return where
        return _null_under_non_nullable(values, item.type, where)
    if isinstance(kind, (pa.ListType, pa.LargeListType, pa.FixedSizeListType)):
        item = kind.value_field
        values = pc.list_flatten(array)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        where = f"{path}[]"
        if not item.nullable and values.null_count:  # pyright: ignore[reportUnknownMemberType]
            return where
        return _null_under_non_nullable(values, item.type, where)  # pyright: ignore[reportUnknownArgumentType]
    return None


def _map_entries(array: pa.MapArray) -> tuple[pa.Array[Any], pa.Array[Any]]:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument]  # any map
    """The keys and the items of ``array``'s maps: of its valid rows, in its slice.

    Read from the map's offsets, never by casting the entries (a cast refuses the
    very nulls under a non-nullable field that are looked for).

    Args:
        array: A map column, possibly a slice.

    Returns:
        The keys and the items of the entries of the rows that are not null.
    """
    offsets = array.offsets.to_numpy(zero_copy_only=False)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    valid = array.is_valid().to_numpy(zero_copy_only=False)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    indices = [
        position
        for row, ok in enumerate(valid)  # pyright: ignore[reportUnknownArgumentType, reportUnknownVariableType]
        if ok
        for position in range(int(offsets[row]), int(offsets[row + 1]))  # pyright: ignore[reportUnknownArgumentType]
    ]
    taken = pa.array(indices, pa.int64())
    return array.keys.take(taken), array.items.take(taken)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]


def _without_metadata(kind: pa.DataType) -> pa.DataType:
    """``kind`` with the field metadata of every nested field removed."""
    if isinstance(kind, pa.LargeListType):
        return pa.large_list(_field_without_metadata(kind.value_field))  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
    if isinstance(kind, pa.ListType):
        return pa.list_(_field_without_metadata(kind.value_field))  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
    if isinstance(kind, pa.FixedSizeListType):
        return pa.list_(_field_without_metadata(kind.value_field), kind.list_size)  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
    if isinstance(kind, pa.StructType):
        return pa.struct(
            [_field_without_metadata(kind.field(i)) for i in range(kind.num_fields)]
        )  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
    if isinstance(kind, pa.MapType):
        return pa.map_(  # pyright: ignore[reportCallIssue]  # pyarrow takes fields for the key and item; the stubs say types
            _field_without_metadata(kind.key_field),  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
            _field_without_metadata(kind.item_field),  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
            keys_sorted=kind.keys_sorted,
        )
    return kind


def _field_without_metadata(field: pa.Field[Any]) -> pa.Field[Any]:  # pyright: ignore[reportExplicitAny]  # any field
    """``field`` with no field metadata, at its own level and below."""
    return pa.field(field.name, _without_metadata(field.type), nullable=field.nullable)


def _holds_only_nulls(array: pa.Array[Any], declared: pa.DataType) -> bool:  # pyright: ignore[reportExplicitAny]  # any column
    """Whether ``array``'s values are null wherever ``declared`` has the ``null`` type.

    Judged on the logical values of ``array`` as sent: a slice's own rows only, and
    nothing under a null list or struct (its children's buffers are not read).

    Args:
        array: A column as carried (``null`` as ``large_string``).
        declared: The column's type in the description.
    """
    if pa.types.is_null(declared):
        return array.null_count == len(array)
    if isinstance(
        declared, (pa.ListType, pa.LargeListType, pa.FixedSizeListType, pa.MapType)
    ):
        if isinstance(array.type, pa.MapType):
            # A map's entries as a list of structs, which list_flatten reads.
            entries = pa.struct([array.type.key_field, array.type.item_field])  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownArgumentType]
            array = array.cast(pa.large_list(entries))  # pyright: ignore[reportUnknownMemberType]
        # The values of the non-null lists of the slice, in order.
        values = pc.list_flatten(array)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        if isinstance(declared, pa.MapType):
            keys, items = cast(
                "pa.StructArray", cast(object, values)
            ).flatten()  # list_flatten of entries is a struct array
            return _holds_only_nulls(keys, declared.key_type) and _holds_only_nulls(  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
                items,
                declared.item_type,  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
            )
        return _holds_only_nulls(values, declared.value_type)  # pyright: ignore[reportUnknownArgumentType]
    if isinstance(declared, pa.StructType):
        # Each child with the struct's validity applied, for the slice's rows.
        children = array.flatten()  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
        return all(
            _holds_only_nulls(child, declared.field(i).type)  # pyright: ignore[reportUnknownArgumentType]
            for i, child in enumerate(children)  # pyright: ignore[reportUnknownArgumentType, reportUnknownVariableType]
        )
    return True


class _ClosedDuringSend(ChannelClosed):
    """The failure of an output channel closed while a send was in flight."""
