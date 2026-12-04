import re
from collections import Counter
from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from contextlib import AbstractContextManager
from io import StringIO
from os import linesep
from pathlib import Path
from types import TracebackType
from typing import Any
from typing import Callable
from typing import Generic
from typing import TextIO
from typing import cast

from msgspec.json import Encoder as JSONEncoder
from typing_extensions import Self
from typing_extensions import TypedDict
from typing_extensions import Unpack
from typing_extensions import override

from ._binding import DelimitedData
from ._binding import SubscriptableClassmethod
from ._columns import NO_RENAME
from ._columns import in_column
from ._columns import name_columns
from ._comment import Comment
from ._comment import comment_prefixes_of
from ._counter_columns import CounterFields
from ._data_types import RecordType
from ._data_types import accepts_none
from ._data_types import extra_columns_field
from ._data_types import field_types
from ._data_types import find_codec
from ._data_types import named_extra_columns_type
from ._data_types import type_name
from ._files import StagedFile
from ._files import is_replaceable
from ._files import open_for_writing
from ._native import RecordFormatter
from .codecs import NO_CODECS
from .codecs import Codecs

DEFAULT_COMMENT_PREFIXES: tuple[str, ...] = ("#",)
"""The default prefixes of comment lines a writer writes."""


class WriterOptions(TypedDict, total=False, closed=True):
    """The options of a delimited data writer."""

    header: bool
    """Whether to write the header once, before the first record, or alone if none is written."""

    rename: Mapping[str, str]
    """A new column name for each field, by field name; a field not named here keeps its own."""

    none_field: str
    """The text written for None; with the default `""`, an empty `str | None` reads as None."""

    codecs: Codecs
    """How to write a field into its text, by the field's type."""

    enc_hook: Callable[[Any], Any] | None
    """Encode custom types anywhere in a record, with the semantics of msgspec's `enc_hook`."""

    comment_prefixes: Sequence[str]
    """The prefixes a comment line may start with; the first is added to lines without one."""

    quoting: bool
    """Whether fields are quoted when needed, as in CSV, or never, for formats without quoting."""

    extra_column_names: Sequence[str] | None
    """The columns of a `NamedExtraColumns` field, in header order, which records may leave out."""


LINE_BREAK: re.Pattern[str] = re.compile(r"\r\n|\r|\n")
"""The line breaks a reader splits lines at."""


class DelimitedDataWriter(
    DelimitedData,
    AbstractContextManager["DelimitedDataWriter[RecordType]"],
    Generic[RecordType],
):
    """A writer for writing dataclasses into delimited data."""

    @property
    def record_type(self) -> type[RecordType]:
        """The dataclass this writer was subscripted with, e.g. `MyData` for `TsvWriter[MyData]`."""
        return cast(type[RecordType], self._bound_record_type())

    def __init__(
        self,
        handle: TextIO,
        /,
        *,
        header: bool = False,
        rename: Mapping[str, str] = NO_RENAME,
        none_field: str = "",
        codecs: Codecs = NO_CODECS,
        enc_hook: Callable[[Any], Any] | None = None,
        comment_prefixes: Sequence[str] = DEFAULT_COMMENT_PREFIXES,
        quoting: bool = True,
        extra_column_names: Sequence[str] | None = None,
    ) -> None:
        """Instantiate a new delimited record writer.

        Args:
            handle: a text stream to write delimited data to, opened with `newline=""`.
            header: whether to write the header once, before the first record, or alone when the
                writer is closed without writing a record. Comments written before then come first.
            rename: a new name for the column of each field, by field name; the header is
                written with these names.
            none_field: the text written for None; with the default `""`, an empty `str | None`
                reads as None.
            codecs: how to write a field into its text, by the field's type.
            enc_hook: encode custom types anywhere in a record, like msgspec's `enc_hook`.
            comment_prefixes: the prefixes a comment line may start with; the first is added to
                comment lines written without one.
            quoting: whether fields are quoted when needed, or never; without quoting, text
                holding the delimiter or a line break cannot be written and is refused.
            extra_column_names: the columns of a `NamedExtraColumns` field, in header order. A
                record may leave any of them out, which is written as None, so the field's value
                type must allow None; a record may not hold another column. Without them, the
                columns are those of the first record written, and every record after it must
                hold the same ones.
        """
        record_type = cast(type[RecordType], self._bound_record_type())

        # Initialize and save internal attributes of this class.
        self._handle: TextIO = handle
        self._staged: StagedFile | None = None
        self._atomic: bool = False
        self._comment_prefixes: tuple[str, ...] = comment_prefixes_of(comment_prefixes)
        if not self._comment_prefixes:
            raise ValueError("comment_prefixes must hold at least one prefix!")
        self._writes_header: bool = header
        self._header_pending: bool = header

        # Inspect the record type, and decide once how each field is written into its text.
        field_type_map = field_types(record_type)
        extra_field = extra_columns_field(record_type, field_type_map)
        named_type = (
            None if extra_field is None else named_extra_columns_type(field_type_map[extra_field])
        )
        self._record_name: str = record_type.__name__
        self._named_field: str | None = None if named_type is None else extra_field
        counters = CounterFields(record_type, field_type_map)
        column_of = name_columns(record_type, field_type_map, extra_field, counters, rename)
        layout: list[tuple[str, str]] = [
            (name, column)
            for name in field_type_map
            if name != extra_field
            for column in counters.columns_of(name, column_of)
        ]
        self._header: tuple[str, ...] = tuple(column for _, column in layout)
        declared = _declared_column_names(
            extra_column_names, record_type, extra_field, named_type, layout, codecs
        )
        fields: list[tuple[str, str, str, Any, str]] = []
        for name, field_type in field_type_map.items():
            if name == extra_field:
                continue
            if name in counters:
                fields.append((name, "counts", "", counters.written(name), ""))
                continue
            where = in_column(name, column_of[name])
            unwritable = f"Could not write field '{name}' of type {type_name(field_type)}{where}!"
            fields.append(_out_spec(name, field_type, codecs, none_field, unwritable))
        self._formatter: RecordFormatter = RecordFormatter(
            record_type,
            fields,
            None if named_type is not None else extra_field,
            None
            if extra_field is None or named_type is None
            else (
                _out_spec(
                    extra_field,
                    named_type,
                    codecs,
                    none_field,
                    f"field '{extra_field}' of type {type_name(named_type)}",
                ),
                list(self._header),
                declared,
            ),
            JSONEncoder(enc_hook=enc_hook).encode,
            self.delimiter,
            linesep,
            list(self._comment_prefixes),
            quoting,
            [f"field '{name}'{in_column(name, column)}" for name, column in layout],
        )
        if header and not quoting:
            _ = self._formatter.line([*self._header, *(declared or [])])

    @override
    def __enter__(self) -> Self:
        """Enter this context."""
        _ = super().__enter__()
        return self

    @override
    def __exit__(  # pyright: ignore[reportMissingSuperCall]
        self,
        __exc_type: type[BaseException] | None,
        __exc_value: BaseException | None,
        __traceback: TracebackType | None,
    ) -> bool | None:
        """Exit this context while closing all open resources, or discarding them on an error.

        A writer from `from_path` with `atomic=True` is discarded when the block raises, and any
        other writer is closed, writing its pending header.
        """
        if __exc_type is not None and self._atomic:
            self.discard()
        else:
            self.close()
        return None

    def write(self, record: RecordType) -> None:
        """Write the record to the open file-like object.

        Each field is written as the `none_field` when None, or with the codec for its type. Other
        values are written as-is when a string, or else as JSON, or the string their JSON holds.
        With `header=True`, the header is written first if it has not been written yet.
        """
        line = self._formatter.format(record)
        if self._header_pending:
            self.write_header()
        _ = self._handle.write(line)

    def write_all(self, records: Iterable[RecordType]) -> None:
        """Write every record in order, after the header when `header=True`.

        The header is written as this starts, so it is written even when there are no records. With
        a `NamedExtraColumns` field whose columns were not given in `extra_column_names`, it is
        written with the first record instead, since that record holds those columns.
        """
        if self._header_pending and self._formatter.extra_names() is None:
            records = iter(records)
            first = next(records, None)
            if first is not None:
                self.write(first)
        if self._header_pending:
            self._write_header(self._formatter.extra_names() or [])
        if type(self).write is not DelimitedDataWriter[Any].write:
            for record in records:
                self.write(record)
            return
        self._formatter.write_all(records, self._handle.write)

    def write_header(self) -> None:
        """Write the header line to the open file-like object.

        With `header=True`, the header is written only once, so this writes it now if it has not
        been written yet, and otherwise does nothing. With a `NamedExtraColumns` field, the header
        lists its `extra_column_names`, or else the columns of the first record written, so without
        `extra_column_names` it cannot be written before that record.
        """
        if self._writes_header and not self._header_pending:
            return
        names = self._formatter.extra_names()
        if names is None:
            raise ValueError(
                f"Cannot write the header of {self._record_name} before its first record, which"
                + f" holds the columns of its NamedExtraColumns field '{self._named_field}'!"
                + " Declare them with extra_column_names to write the header first."
            )
        self._write_header(names)

    def _write_header(self, names: list[str]) -> None:
        """Write the header line, naming the columns of a `NamedExtraColumns` field last."""
        line = self._formatter.line([*self._header, *names])
        self._header_pending = False
        _ = self._handle.write(line)

    def write_comment(self, comment: str | Comment) -> None:
        """Write a comment, e.g. one a reader sent to `on_comment`.

        A `Comment` is written as it was read. Each line of a string is written as-is when it
        starts with one of the writer's comment prefixes, or else after the first prefix.
        """
        if isinstance(comment, Comment):
            if LINE_BREAK.search(comment.text):
                raise ValueError(
                    f"A Comment is one line, but this one holds a line break: {comment.text!r}!"
                )
            _ = self._handle.write(f"{comment.text}{linesep}")
            return
        prefix = self._comment_prefixes[0]
        for line in LINE_BREAK.split(comment.rstrip("\r\n")):
            text = line if line.startswith(self._comment_prefixes) else f"{prefix} {line}".rstrip()
            _ = self._handle.write(f"{text}{linesep}")

    def close(self) -> None:
        """Close all opened resources, first writing the header if it is still to be written.

        A file written with `atomic=True` is then moved into place, even after an error, unless
        writing the header fails. Call `discard` instead to leave the path as it was. Closing again
        does nothing. A writer must not be closed or discarded from several threads at once.
        """
        staged, self._staged = self._staged, None
        try:
            if self._header_pending:
                self._write_header(self._formatter.extra_names() or [])
        except BaseException:
            if staged is None:
                self._handle.close()
            else:
                staged.discard()
            raise
        if staged is None:
            self._handle.close()
        else:
            staged.keep()

    def discard(self) -> None:
        """Close all opened resources without writing a pending header, unless already closed.

        A file written with `atomic=True` is removed rather than moved into place, so the path is
        left as it was. Any other file cannot be restored, since a file written in place was
        truncated when opened, and what was written to a pipe or device that `atomic=True` writes
        in place cannot be taken back: it is closed with what has been written to it so far.
        Discarding after `close` does nothing, so a `finally` block may discard a writer that the
        `try` block closes. A writer must not be closed or discarded from several threads at once.
        """
        staged, self._staged = self._staged, None
        self._header_pending = False
        if staged is None:
            self._handle.close()
        else:
            staged.discard()

    @SubscriptableClassmethod
    @classmethod
    def from_path(
        cls, path: Path | str, /, *, atomic: bool = False, **options: Unpack[WriterOptions]
    ) -> Self:
        """Construct a delimited data writer from a file path.

        The file is written as UTF-8, and compressed when its path ends in `.gz`, `.bz2`, or `.xz`.
        The writer is checked before the file is opened, so a refused writer leaves a file alone.

        Args:
            path: the path to the file to write delimited data to.
            atomic: whether to write a temporary file beside the path and move it into place when
                the writer is closed, so the path never holds a partial file. Its name starts with a
                dot, which hides it on POSIX systems only. Leaving a `with` block by an exception,
                or calling `discard`, removes it instead. Pipes and devices, which cannot be
                replaced, are written in place, so either one closes them without a pending header.
            options: the options of the writer, left at the writer's defaults when not given.
        """
        _ = cls(StringIO(), **options)
        path = Path(path).expanduser()
        staged = StagedFile(path) if atomic and is_replaceable(path) else None
        handle = open_for_writing(path) if staged is None else staged.handle
        try:
            writer = cls(handle, **options)
        except BaseException:
            if staged is None:
                handle.close()
            else:
                staged.discard()
            raise
        writer._staged = staged
        writer._atomic = atomic
        return writer


def _declared_column_names(
    extra_column_names: object,
    record_type: type[Any],
    extra_field: str | None,
    named_type: Any | None,
    layout: list[tuple[str, str]],
    codecs: Codecs,
) -> list[str] | None:
    """Check the declared columns of a `NamedExtraColumns` field, if any were declared.

    Raises:
        TypeError: if the columns are not a sequence of strings.
        ValueError: if the record has no `NamedExtraColumns` field, if its value type cannot be
            None, if a column is empty or declared twice, or if another field has the column.
    """
    if extra_column_names is None:
        return None
    record = record_type.__name__
    if extra_field is None or named_type is None:
        raise ValueError(
            f"Cannot declare extra_column_names for {record}, which has no NamedExtraColumns field!"
        )
    if not isinstance(extra_column_names, Sequence) or isinstance(extra_column_names, str):
        raise TypeError(
            f"The extra_column_names of {record} must be a sequence of strings, not"
            + f" {type(extra_column_names).__name__}!"
        )
    columns = list(extra_column_names)
    if not all(isinstance(column, str) for column in columns):
        raise TypeError(
            f"The extra_column_names of {record} must be a sequence of strings, not {columns!r}!"
        )
    names = cast(list[str], columns)
    if "" in names:
        raise ValueError(f"The extra_column_names of {record} hold an empty name!")
    codec = find_codec(named_type, codecs)
    if not accepts_none(named_type) and (codec is None or codec.missing is None):
        raise ValueError(
            f"Cannot declare extra_column_names for {record}, since a column a record leaves out is"
            + f" written as None, which its NamedExtraColumns field '{extra_field}' of type"
            + f" {type_name(named_type)} does not allow!"
        )
    repeated = sorted(name for name, count in Counter(names).items() if count > 1)
    if repeated:
        raise ValueError(f"The extra_column_names of {record} repeat a name: {repeated}!")
    header = {column for _, column in layout}
    taken = [name for name in names if name in header]
    if taken:
        raise ValueError(
            f"The extra_column_names of {record} include columns of other fields: {taken}!"
        )
    return names


def _out_spec(
    name: str, field_type: Any, codecs: Codecs, none_field: str, unwritable: str
) -> tuple[str, str, str, Any, str]:
    """Describe how the native engine writes a value of a type, and how errors name it."""
    codec = find_codec(field_type, codecs)
    none = codec.missing if codec is not None and codec.missing is not None else none_field
    if codec is None:
        return (name, "value", none, None, unwritable)
    return (name, "codec", none, codec.into_text, unwritable)


class CsvWriter(DelimitedDataWriter[RecordType], delimiter=","):
    r"""A writer for writing dataclasses into comma-delimited data.

    Example:
        ```pycon
        >>> from pathlib import Path
        >>> from dataclasses import dataclass
        >>> from tempfile import TemporaryDirectory
        >>>
        >>> @dataclass
        ... class MyData:
        ...     field1: str
        ...     field2: float | None
        >>>
        >>> from typeline import CsvWriter
        >>>
        >>> with TemporaryDirectory() as folder:
        ...     path = Path(folder) / "data.csv"
        ...     with CsvWriter.from_path[MyData](path) as writer:
        ...         writer.write_header()
        ...         writer.write(MyData(field1="my-name", field2=0.2))
        ...     path.read_text()
        'field1,field2\nmy-name,0.2\n'

        ```
    """


class TsvWriter(DelimitedDataWriter[RecordType], delimiter="\t"):
    r"""A writer for writing dataclasses into tab-delimited data.

    Example:
        ```pycon
        >>> from pathlib import Path
        >>> from dataclasses import dataclass
        >>> from tempfile import TemporaryDirectory
        >>>
        >>> @dataclass
        ... class MyData:
        ...     field1: str
        ...     field2: float | None
        >>>
        >>> from typeline import TsvWriter
        >>>
        >>> with TemporaryDirectory() as folder:
        ...     path = Path(folder) / "data.tsv"
        ...     with TsvWriter.from_path[MyData](path) as writer:
        ...         writer.write_header()
        ...         writer.write(MyData(field1="my-name", field2=0.2))
        ...     path.read_text()
        'field1\tfield2\nmy-name\t0.2\n'

        ```
    """
