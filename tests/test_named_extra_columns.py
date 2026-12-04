from dataclasses import dataclass
from dataclasses import field
from enum import StrEnum
from io import StringIO
from math import isnan
from os import linesep
from pathlib import Path
from re import escape

import pytest
from typing_extensions import assert_type

from typeline import CounterColumns
from typeline import ExtraColumns
from typeline import FieldCodec
from typeline import NamedExtraColumns
from typeline import TsvReader
from typeline import TsvWriter
from typeline.codecs import nan
from typeline.codecs import nullable


@dataclass
class Bin:
    """A record with one named field and any number of counts in columns named by a header."""

    size: int
    counts: NamedExtraColumns[int] = field(default_factory=dict)


@dataclass
class Ratios:
    """A record with any number of ratios, which may be missing, in columns named by a header."""

    name: str
    ratios: NamedExtraColumns[float | None] = field(default_factory=dict)


@dataclass
class Notes:
    """A record with any number of notes in columns named by a header."""

    name: str
    notes: NamedExtraColumns[str] = field(default_factory=dict)


@dataclass
class Misplaced:
    """A record whose named extra columns field is not its last field."""

    counts: NamedExtraColumns[int]
    size: int


@dataclass
class Twice:
    """A record with two fields that would each hold the columns no other field takes."""

    size: int
    extra: ExtraColumns
    counts: NamedExtraColumns[int]


def test_reader_keeps_the_other_columns_by_their_names_in_file_order(tmp_path: Path) -> None:
    """Test that the reader keeps columns no field takes, keyed by name, wherever they sit."""
    path = tmp_path / "bins.tsv"
    _ = path.write_text("b.rf\tsize\ta.fr\n12\t187\t4123\n0\t188\t4100\n")

    with TsvReader.from_path[Bin](path) as reader:
        records = list(reader)

    assert records == [Bin(187, {"b.rf": 12, "a.fr": 4123}), Bin(188, {"b.rf": 0, "a.fr": 4100})]
    assert list(records[0].counts) == ["b.rf", "a.fr"]
    _ = assert_type(records[0].counts, dict[str, int])


def test_reader_reads_each_column_as_the_value_type_with_its_codec() -> None:
    """Test that each named extra column is read as the value type, codecs and None included."""
    reader = TsvReader[Ratios](StringIO("name\tx\ty\tz\na\t0.5\t?\t\n"), codecs={float: nan("?")})

    (record,) = list(reader)

    assert record.ratios["x"] == 0.5
    assert isnan(record.ratios["y"] or 0.0)
    assert record.ratios["z"] is None


def test_reader_names_the_field_and_column_when_a_value_cannot_be_read(tmp_path: Path) -> None:
    """Test that a value that cannot be read is named by its field, type, column, and line."""
    path = tmp_path / "bins.tsv"
    _ = path.write_text("size\ta.fr\n187\tmany\n")

    message = (
        r"^Could not read field 'counts' of type int from text 'many' in column 'a\.fr'"
        + rf" on line 2 of '{escape(str(path))}'!"
    )
    with TsvReader.from_path[Bin](path) as reader, pytest.raises(ValueError, match=message):
        _ = list(reader)


def test_reader_without_a_header_refuses_named_extra_columns() -> None:
    """Test that a reader refuses a record with named extra columns when there is no header."""
    message = (
        r"^The NamedExtraColumns field 'counts' of Bin names its columns after a header,"
        + r" so it cannot be read with header=False!$"
    )
    with pytest.raises(ValueError, match=message):
        _ = TsvReader[Bin](StringIO("187\t12\n"), header=False)


def test_reader_refuses_a_row_longer_than_the_header() -> None:
    """Test that a row with a column the header does not name is refused."""
    reader = TsvReader[Bin](StringIO("size\ta.fr\n187\t12\t3\n"))

    with pytest.raises(ValueError, match=r"^Expected 2 columns but found 3 on line 2"):
        _ = list(reader)


def test_writer_names_the_columns_of_the_first_record_in_the_header(tmp_path: Path) -> None:
    """Test that the header names the first record's columns, and each record follows them."""
    path = tmp_path / "bins.tsv"
    records = [Bin(187, {"a.fr": 4123, "b.rf": 12}), Bin(188, {"b.rf": 0, "a.fr": 4100})]

    with TsvWriter.from_path[Bin](path, header=True) as writer:
        for record in records:
            writer.write(record)

    assert path.read_text() == "size\ta.fr\tb.rf\n187\t4123\t12\n188\t4100\t0\n"

    with TsvReader.from_path[Bin](path) as reader:
        assert list(reader) == records


def test_writer_writes_each_value_as_the_value_type_with_its_codec() -> None:
    """Test that each named extra column is written as the value type, codecs and None included."""
    handle = StringIO()
    writer = TsvWriter[Ratios](handle, codecs={float: nan("?")})

    writer.write(Ratios("a", {"x": 0.5, "y": float("nan"), "z": None}))

    assert handle.getvalue() == "a\t0.5\t?\t\n".replace("\n", linesep)


def test_writer_refuses_a_record_whose_columns_differ_from_the_first() -> None:
    """Test that every record must name the same columns as the first record written."""
    writer = TsvWriter[Bin](StringIO())
    writer.write(Bin(187, {"a.fr": 1, "b.rf": 2}))

    message = (
        r"^The NamedExtraColumns field 'counts' of Bin must name the columns"
        + r" \['a\.fr', 'b\.rf'\] of the first record written, but names \['a\.fr', 'c\.tandem'\]!$"
    )
    with pytest.raises(ValueError, match=message):
        writer.write(Bin(188, {"a.fr": 1, "c.tandem": 2}))


def test_writer_takes_the_columns_from_a_record_that_was_written() -> None:
    """Test that a record that could not be written does not choose the columns."""
    handle = StringIO()
    writer = TsvWriter[Bin](handle)

    with pytest.raises(ValueError, match=r"^Could not write field 'counts' of type int"):
        writer.write(Bin(187, {"a.fr": object()}))  # type: ignore[dict-item]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]

    writer.write(Bin(188, {"b.rf": 2}))

    assert handle.getvalue() == "188\t2\n".replace("\n", linesep)


def test_writer_refuses_to_write_the_header_before_the_first_record() -> None:
    """Test that the header cannot be written before a record names the extra columns."""
    writer = TsvWriter[Bin](StringIO())

    message = (
        r"^Cannot write the header of Bin before its first record, which holds the columns"
        + r" of its NamedExtraColumns field 'counts'!"
        + r" Declare them with extra_column_names to write the header first\.$"
    )
    with pytest.raises(ValueError, match=message):
        writer.write_header()


def test_writer_writes_all_records_after_a_header_named_by_the_first() -> None:
    """Test that write_all names the extra columns in the header after the first record."""
    handle = StringIO()
    writer = TsvWriter[Bin](handle, header=True)

    writer.write_all([Bin(187, {"a.fr": 4123}), Bin(188, {"a.fr": 4100})])

    assert handle.getvalue() == "size\ta.fr\n187\t4123\n188\t4100\n".replace("\n", linesep)


@pytest.mark.parametrize("write_all", [True, False])
def test_writer_without_records_writes_a_header_of_the_other_fields(
    tmp_path: Path, write_all: bool
) -> None:
    """Test that a header written without records names only the fields of the record."""
    path = tmp_path / "bins.tsv"

    with TsvWriter.from_path[Bin](path, header=True) as writer:
        if write_all:
            writer.write_all([])

    assert path.read_text() == "size\n"


def test_writer_names_the_field_when_a_value_cannot_be_written_without_quoting() -> None:
    """Test that a named extra column refused without quoting is named by its field."""
    writer = TsvWriter[Notes](StringIO(), quoting=False)

    message = r"^Cannot write field 'notes' of Notes without quoting, because its text holds"
    with pytest.raises(ValueError, match=message):
        writer.write(Notes("a", {"x": "tab\there"}))


def test_named_extra_columns_must_be_the_last_field() -> None:
    """Test that readers and writers refuse a record whose named extra columns are not last."""
    message = (
        r"^The NamedExtraColumns field of Misplaced must be its last field, but 'counts' is not!$"
    )
    with pytest.raises(TypeError, match=message):
        _ = TsvReader[Misplaced](StringIO(""))
    with pytest.raises(TypeError, match=message):
        _ = TsvWriter[Misplaced](StringIO())


def test_a_record_holds_the_other_columns_in_one_field_only() -> None:
    """Test that readers and writers refuse a record with two fields for the other columns."""
    message = (
        r"^Twice holds the columns no other field takes in more than one field:"
        + r" \['extra', 'counts'\]!$"
    )
    with pytest.raises(TypeError, match=message):
        _ = TsvReader[Twice](StringIO(""))
    with pytest.raises(TypeError, match=message):
        _ = TsvWriter[Twice](StringIO())


def test_reader_refuses_a_header_that_repeats_the_name_of_an_extra_column() -> None:
    """Test that a header naming an extra column twice is refused, since one would be lost."""
    message = (
        r"^Columns of header repeat a name on line 1! Header: \['size', 'a\.fr', 'a\.fr'\]\."
        + r" Repeated in header: \['a\.fr'\]\.$"
    )
    with pytest.raises(ValueError, match=message):
        _ = TsvReader[Bin](StringIO("size\ta.fr\ta.fr\n187\t1\t2\n"))


def test_writer_refuses_an_extra_column_named_like_another_field() -> None:
    """Test that an extra column may not take the name of another field's column."""
    handle = StringIO()
    writer = TsvWriter[Bin](handle, header=True)

    message = (
        r"^The NamedExtraColumns field 'counts' of Bin names columns that other fields hold:"
        + r" \['size'\]!$"
    )
    with pytest.raises(ValueError, match=message):
        writer.write(Bin(187, {"a.fr": 1, "size": 3}))

    writer.write(Bin(188, {"a.fr": 2}))

    assert handle.getvalue() == "size\ta.fr\n188\t2\n".replace("\n", linesep)


def test_writer_keeps_the_header_to_write_when_it_cannot_be_written() -> None:
    """Test that a header that cannot be written is not skipped for the records after it."""
    handle = StringIO()
    writer = TsvWriter[Bin](handle, header=True, quoting=False)

    message = r"^Cannot write field 'counts' of Bin without quoting"
    for size in (187, 188):
        with pytest.raises(ValueError, match=message):
            writer.write(Bin(size, {"a\tb": 1}))

    assert handle.getvalue() == ""


@dataclass
class Region:
    """A record with fixed fields and metrics that differ from region to region."""

    name: str
    passed: bool
    metrics: NamedExtraColumns[float | bool | None] = field(default_factory=dict)


@dataclass
class Sparse:
    """A record with any number of counts, which may be missing, in columns named by a header."""

    size: int
    counts: NamedExtraColumns[int | None] = field(default_factory=dict)


@dataclass
class Plain:
    """A record without a field to hold the columns no other field takes."""

    size: int


@dataclass
class Unnamed:
    """A record that holds the columns no other field takes as text, without names."""

    size: int
    extra: ExtraColumns = ()


class Base(StrEnum):
    """Two DNA bases."""

    A = "A"
    C = "C"


@dataclass
class Pileup:
    """A record with a count of each base and any number of other counts by name."""

    bases: CounterColumns[Base]
    other: NamedExtraColumns[int | None] = field(default_factory=dict)


class Metric(StrEnum):
    """Metrics measured on a region."""

    GC = "gc"
    TM = "tm"


def test_writer_writes_declared_columns_in_order_and_leaves_out_missing_ones(
    tmp_path: Path,
) -> None:
    """Test that sparse records write under one header of declared columns, read back as None."""
    path = tmp_path / "regions.tsv"
    records = [
        Region("exon1", False, {"gc": 0.8}),
        Region("exon2", True, {"tm": 61.5, "gc": 0.4, "tm_passed": True}),
        Region("exon3", False, {}),
    ]

    with TsvWriter.from_path[Region](
        path, header=True, extra_column_names=["gc", "tm_passed", "tm"]
    ) as writer:
        for record in records:
            writer.write(record)

    assert path.read_text() == (
        "name\tpassed\tgc\ttm_passed\ttm\n"
        + "exon1\tfalse\t0.8\t\t\n"
        + "exon2\ttrue\t0.4\ttrue\t61.5\n"
        + "exon3\tfalse\t\t\t\n"
    )

    with TsvReader.from_path[Region](path) as reader:
        assert list(reader) == [
            Region("exon1", False, {"gc": 0.8, "tm_passed": None, "tm": None}),
            Region("exon2", True, {"gc": 0.4, "tm_passed": True, "tm": 61.5}),
            Region("exon3", False, {"gc": None, "tm_passed": None, "tm": None}),
        ]


def test_writer_writes_the_header_of_declared_columns_before_any_record() -> None:
    """Test that declared columns let the header be written before the first record."""
    handle = StringIO()
    writer = TsvWriter[Sparse](handle, extra_column_names=["a.fr", "b.rf"])

    writer.write_header()
    writer.write(Sparse(187, {"b.rf": 12}))

    assert handle.getvalue() == "size\ta.fr\tb.rf\n187\t\t12\n".replace("\n", linesep)


@pytest.mark.parametrize("write_all", [True, False])
def test_writer_without_records_writes_a_header_of_the_declared_columns(
    tmp_path: Path, write_all: bool
) -> None:
    """Test that a header written without records lists the declared columns."""
    path = tmp_path / "bins.tsv"

    with TsvWriter.from_path[Sparse](path, header=True, extra_column_names=("a.fr",)) as writer:
        if write_all:
            writer.write_all([])

    assert path.read_text() == "size\ta.fr\n"


def test_writer_writes_all_records_under_the_declared_columns() -> None:
    """Test that write_all writes sparse records under the declared columns."""
    handle = StringIO()
    writer = TsvWriter[Sparse](handle, header=True, extra_column_names=["a.fr", "b.rf"])

    writer.write_all([Sparse(187, {"a.fr": 4123}), Sparse(188, {"b.rf": 7})])

    expected = "size\ta.fr\tb.rf\n187\t4123\t\n188\t\t7\n"
    assert handle.getvalue() == expected.replace("\n", linesep)


def test_writer_writes_a_missing_declared_column_as_none() -> None:
    """Test that a declared column a record leaves out is written as None would be."""
    handle = StringIO()
    writer = TsvWriter[Ratios](
        handle, none_field="NA", codecs={float: nan("?")}, extra_column_names=["x", "y"]
    )

    writer.write(Ratios("a", {"y": float("nan")}))

    assert handle.getvalue() == "a\tNA\t?\n".replace("\n", linesep)


def test_writer_writes_declared_columns_without_a_header() -> None:
    """Test that declared columns keep their places without a header."""
    handle = StringIO()
    writer = TsvWriter[Sparse](handle, extra_column_names=["a.fr", "b.rf"])

    writer.write(Sparse(187, {"b.rf": 12}))
    writer.write(Sparse(188, {"a.fr": 3}))

    assert handle.getvalue() == "187\t\t12\n188\t3\t\n".replace("\n", linesep)


def test_writer_writes_declared_columns_held_by_str_enum_keys() -> None:
    """Test that keys and declared columns of a str enum are written as their text."""
    handle = StringIO()
    writer = TsvWriter[Sparse](handle, header=True, extra_column_names=[Metric.GC, "tm"])

    writer.write(Sparse(187, {Metric.TM: 61, "gc": 41}))
    writer.write(Sparse(188, {Metric.GC: 52}))

    expected = "size\tgc\ttm\n187\t41\t61\n188\t52\t\n"
    assert handle.getvalue() == expected.replace("\n", linesep)


def test_writer_refuses_a_column_that_was_not_declared() -> None:
    """Test that a record holding a column that was not declared is refused, and not written."""
    handle = StringIO()
    writer = TsvWriter[Sparse](handle, extra_column_names=["a.fr"])

    message = (
        r"^The NamedExtraColumns field 'counts' of Sparse holds columns that were not declared in"
        + r" extra_column_names: \['c\.tandem', 1\]!$"
    )
    with pytest.raises(ValueError, match=message):
        writer.write(Sparse(187, {"a.fr": 1, "c.tandem": 2, 1: 3}))  # type: ignore[dict-item]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]

    assert handle.getvalue() == ""


def test_writer_with_no_declared_columns_refuses_any_column() -> None:
    """Test that declaring no extra columns refuses a record that holds one."""
    handle = StringIO()
    writer = TsvWriter[Sparse](handle, header=True, extra_column_names=[])

    writer.write(Sparse(187))
    with pytest.raises(ValueError, match=r"not declared in extra_column_names: \['a\.fr'\]!$"):
        writer.write(Sparse(188, {"a.fr": 1}))

    assert handle.getvalue() == "size\n187\n".replace("\n", linesep)


def test_writer_reports_the_column_when_a_declared_value_cannot_be_written() -> None:
    """Test that the error for a declared column whose value cannot be written gives the column."""
    writer = TsvWriter[Sparse](StringIO(), extra_column_names=["a.fr"])

    with pytest.raises(ValueError, match=r"^Could not write field 'counts' of type int in column"):
        writer.write(Sparse(187, {"a.fr": object()}))  # type: ignore[dict-item]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]


def test_writer_keeps_the_header_pending_when_the_first_record_fails() -> None:
    """Test that a refused first record leaves the header of declared columns still to write."""
    handle = StringIO()
    writer = TsvWriter[Sparse](handle, header=True, extra_column_names=["a.fr"])

    with pytest.raises(ValueError, match=r"^Could not write field 'counts'"):
        writer.write(Sparse(187, {"a.fr": object()}))  # type: ignore[dict-item]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]
    with pytest.raises(ValueError, match=r"not declared in extra_column_names"):
        writer.write(Sparse(187, {"b.rf": 1}))
    assert handle.getvalue() == ""

    writer.write(Sparse(188, {"a.fr": 3}))

    assert handle.getvalue() == "size\ta.fr\n188\t3\n".replace("\n", linesep)


def test_writer_refuses_extra_column_names_without_a_named_extra_columns_field() -> None:
    """Test that extra columns may only be declared for a record with named extra columns."""
    message = r"^Cannot declare extra_column_names for {}, which has no NamedExtraColumns field!$"
    with pytest.raises(ValueError, match=message.format("Plain")):
        _ = TsvWriter[Plain](StringIO(), extra_column_names=["a"])
    with pytest.raises(ValueError, match=message.format("Unnamed")):
        _ = TsvWriter[Unnamed](StringIO(), extra_column_names=["a"])


def test_writer_refuses_extra_column_names_when_the_value_type_cannot_be_none() -> None:
    """Test that columns may only be declared when a column a record leaves out can read back."""
    message = (
        r"^Cannot declare extra_column_names for {}, since a column a record leaves out is written"
        + r" as None, which its NamedExtraColumns field {} does not allow!$"
    )
    with pytest.raises(ValueError, match=message.format("Bin", "'counts' of type int")):
        _ = TsvWriter[Bin](StringIO(), extra_column_names=["a"])
    with pytest.raises(ValueError, match=message.format("Notes", "'notes' of type str")):
        _ = TsvWriter[Notes](StringIO(), extra_column_names=["a"])


def test_writer_takes_extra_column_names_when_a_codec_writes_none() -> None:
    """Test that a codec with missing text lets a value type without None declare columns."""
    count = nullable(FieldCodec(from_text=int, into_text=str), missing="-")
    handle = StringIO()
    writer = TsvWriter[Bin](handle, header=True, codecs={int: count}, extra_column_names=["a", "b"])

    writer.write(Bin(187, {"b": 12}))

    assert handle.getvalue() == "size\ta\tb\n187\t-\t12\n".replace("\n", linesep)
    reader = TsvReader[Bin](StringIO(handle.getvalue()), codecs={int: count})
    assert [record.counts for record in reader] == [{"a": None, "b": 12}]


@pytest.mark.parametrize(
    ("extra_column_names", "described"),
    [
        ("a.fr", "str"),
        ({"a.fr", "b.rf"}, "set"),
        ((name for name in ["a.fr"]), "generator"),
        (["a.fr", 1], escape("['a.fr', 1]")),
    ],
)
def test_writer_refuses_extra_column_names_that_are_not_a_sequence_of_strings(
    extra_column_names: object, described: str
) -> None:
    """Test that declared columns must be a sequence of strings, and not one string or a set."""
    message = rf"^The extra_column_names of Sparse must be a sequence of strings, not {described}!$"
    with pytest.raises(TypeError, match=message):
        _ = TsvWriter[Sparse](StringIO(), extra_column_names=extra_column_names)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]


def test_writer_refuses_extra_column_names_that_hold_an_empty_name() -> None:
    """Test that a declared column must have a name."""
    message = r"^The extra_column_names of Sparse hold an empty name!$"
    with pytest.raises(ValueError, match=message):
        _ = TsvWriter[Sparse](StringIO(), extra_column_names=["a.fr", ""])


def test_writer_refuses_extra_column_names_that_repeat_a_name() -> None:
    """Test that a column may be declared only once."""
    message = r"^The extra_column_names of Sparse repeat a name: \['a\.fr'\]!$"
    with pytest.raises(ValueError, match=message):
        _ = TsvWriter[Sparse](StringIO(), extra_column_names=["a.fr", "b.rf", "a.fr"])


def test_writer_refuses_extra_column_names_of_another_field() -> None:
    """Test that a declared column may not take the name of another field's column."""
    message = r"^The extra_column_names of Sparse include columns of other fields: \['bin size'\]!$"
    with pytest.raises(ValueError, match=message):
        _ = TsvWriter[Sparse](
            StringIO(), rename={"size": "bin size"}, extra_column_names=["bin size"]
        )


def test_writer_refuses_extra_column_names_of_a_counter_column() -> None:
    """Test that a declared column may not take the name of a CounterColumns column."""
    message = r"^The extra_column_names of Pileup include columns of other fields: \['C'\]!$"
    with pytest.raises(ValueError, match=message):
        _ = TsvWriter[Pileup](StringIO(), extra_column_names=["N", "C"])


def test_from_path_refuses_extra_column_names_before_opening_the_file(tmp_path: Path) -> None:
    """Test that from_path refuses bad extra columns without creating the file."""
    path = tmp_path / "bins.tsv"

    with pytest.raises(ValueError, match=r"^The extra_column_names of Sparse repeat a name"):
        _ = TsvWriter.from_path[Sparse](path, extra_column_names=["a.fr", "a.fr"])

    assert not path.exists()


def test_from_path_keeps_a_file_when_a_declared_column_cannot_be_written(tmp_path: Path) -> None:
    """Test that from_path refuses a declared column holding the delimiter before truncating."""
    path = tmp_path / "bins.tsv"
    _ = path.write_text("size\n187\n")

    with pytest.raises(ValueError):
        _ = TsvWriter.from_path[Sparse](
            path, header=True, quoting=False, extra_column_names=["a\tb"]
        )

    assert path.read_text() == "size\n187\n"
