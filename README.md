![Banner for typeline](https://raw.githubusercontent.com/clintval/typeline/main/.github/img/typeline_banner.svg)

---

[![PyPi Release](https://badge.fury.io/py/typeline.svg)](https://badge.fury.io/py/typeline)
[![CI](https://github.com/clintval/typeline/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/clintval/typeline/actions/workflows/tests.yml?query=branch%3Amain)
[![Python Versions](https://img.shields.io/badge/python-3.11_|_3.12_|_3.13_|_3.14-blue)](https://github.com/clintval/typeline)
[![basedpyright](https://img.shields.io/badge/basedpyright-checked-42b983)](https://docs.basedpyright.com/latest/)
[![mypy](https://www.mypy-lang.org/static/mypy_badge.svg)](https://mypy-lang.org/)
[![uv](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json)](https://docs.astral.sh/uv/)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://docs.astral.sh/ruff/)

Write dataclasses to delimited text formats and read them back again.

Headers are matched to fields by name, values are typed by the fields' annotations, and custom formats, comments, extra columns, and compressed files are supported.
A native engine reads and writes `str`, `int`, `float`, and `bool` fields, dates, times, UUIDs, decimals, enums, and literals itself, and hands fields that hold JSON, such as lists, dicts, and nested dataclasses, to msgspec.

## Installation

The package can be installed with `pip`:

```console
pip install typeline
```

## Quickstart

### Defining a Record

```python
from dataclasses import dataclass

@dataclass
class MyData:
    field1: int
    field2: str
    field3: float | None
```

### Writing

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from typeline import TsvWriter

temp_dir = TemporaryDirectory()
path = Path(temp_dir.name) / "data.tsv"
records = [MyData(10, "test1", 0.2), MyData(20, "test2", None)]

with TsvWriter.from_path[MyData](path, header=True) as writer:
    writer.write_all(records)

assert path.read_text() == "field1\tfield2\tfield3\n10\ttest1\t0.2\n20\ttest2\t\n"
```

`write_all` writes records in order, and `write` writes one.
With `header=True`, a writer writes its header once: before its first record, or alone when there are no records.
Without it, the header is written by calling `write_header`.

### Reading

```python
from typeline import TsvReader

with TsvReader.from_path[MyData](path) as reader:
    assert list(reader) == records
```

A reader expects a header by default, and matches its columns to fields by name, in any order.
Pass `header=False` to read columns in field order.
A field that cannot be read raises a `ValueError` naming the field, its type, its text, and its line, and so does a row with the wrong number of columns.
A reader from `from_path` closes its file once it is read to the end, so reading everything into a list needs no `with` block.

```python
assert list(TsvReader.from_path[MyData](path)) == records
```

### Any Text Stream

To use an open text stream instead of a path, subscript the reader or writer class itself.
Lines end at `\n`, `\r\n`, or a lone `\r`, however the stream was opened.

Leaving the `with` block closes the stream.

```python
from io import StringIO

with TsvReader[MyData](StringIO("10\ttest1\t0.2\n"), header=False) as reader:
    assert list(reader) == [MyData(10, "test1", 0.2)]
```

### Decoding a Line

A reader's `decode` reads one record from a line of text, just as the reader reads each record of its file, with its delimiter and other options.
It reads nothing from the reader's stream, so one reader can decode many lines, which is much faster than building a reader for each.
A reader built on an empty stream has no header, so it decodes columns in field order.
Blank lines around the record are skipped, and blank text, a comment, text holding more than one record, or text ending inside a quoted field is refused with a `ValueError`.

```python
reader = TsvReader[MyData](StringIO())

assert reader.decode("10\ttest1\t0.2\n") == MyData(10, "test1", 0.2)
```

### Files

`from_path` reads and writes UTF-8, skips a byte order mark, and ends lines with `os.linesep`.
It reads gzip, bzip2, and xz files, which it recognizes by their contents, and writes them when the path ends in `.gz`, `.bz2`, or `.xz`.
It opens a path only once, so it also reads and writes pipes such as FIFOs, `/dev/stdin`, and `/dev/stdout`.

```python
with TsvWriter.from_path[MyData](f"{path}.gz") as writer:
    writer.write(MyData(10, "test1", 0.2))

with TsvReader.from_path[MyData](f"{path}.gz", header=False) as reader:
    assert list(reader) == [MyData(10, "test1", 0.2)]
```

### Writing Atomically

With `atomic=True`, a writer from `from_path` writes a temporary file beside its path and moves it into place when closed, so the path never holds a partial file.
The temporary file's name starts with a dot, which hides it on POSIX systems only.
If the `with` block raises, the temporary file is removed and the path is left as it was.
A generator closed before it finishes raises `GeneratorExit` inside its `with` block, so its temporary file is removed too.
Breaking out of a loop over a generator does not close it, so call its `close`, e.g. with `contextlib.closing`, to remove the file then.

```python
from contextlib import suppress

with suppress(RuntimeError), TsvWriter.from_path[MyData](path, atomic=True) as writer:
    writer.write(MyData(30, "test3", 0.4))
    raise RuntimeError("the run failed partway")

assert list(TsvReader.from_path[MyData](path)) == records
```

Outside a `with` block, calling `close` moves the file into place, even after an error, while calling `discard` removes the temporary file and leaves the path as it was.
Discarding a closed writer does nothing, so a `finally` block can discard whatever the `try` block did not close.

```python
writer = TsvWriter.from_path[MyData](path, header=True, atomic=True)
try:
    writer.write_all(records)
    writer.close()
finally:
    writer.discard()

assert list(TsvReader.from_path[MyData](path)) == records
```

Nothing appears at the path until the writer is closed, so a program following the file as it grows sees nothing until then.
A replaced file keeps its permissions, which the temporary file has from the start, but not its owner or hard links, and a symbolic link to it stays a link.
The temporary file is made in the same directory, so writing atomically needs write access to the directory, not only to the file.
Pipes and devices, such as FIFOs, `/dev/stdout`, and `NUL` on Windows, cannot be replaced, so they are written in place.
What was written to them cannot be taken back, so neither `discard` nor an error in the `with` block restores them: either one closes the file with what has been written so far, without a pending header.
A writer that is never closed or discarded has its temporary file removed when it is garbage collected or the program exits, though not when a forked child process exits.
As with any buffered file, a forked child inherits records written but not yet flushed and may write them again as it exits, so a child that does not use the writer should leave with `os._exit`.
A writer must not be closed or discarded from several threads at once.

### Missing Values

`None` is written as the `none_field`, an empty field by default.
When read, an empty field is `None` if the field allows `None`, and `""` if it is a `str`.
Set `none_field`, e.g. to `"NA"`, when an optional text field must tell `""` and `None` apart.
A codec's `missing` text, as `typeline.codecs.nullable` sets, takes the place of `none_field` for its fields.

### Comments

A reader skips lines that start with any of its `comment_prefixes`, and hands each one to `on_comment` as a `Comment` with its line number.
A writer writes comments with `write_comment`, so comments can be passed straight from a reader to a writer and keep their places.
Comments written before the header stay above it.
Readers and writers take lines starting with `#` as comments by default.

```python
path.write_text("# made by a tool\nfield1\tfield2\tfield3\n10\ttest1\t0.2\n")

with (
    TsvWriter.from_path[MyData](f"{path}.copy", header=True) as writer,
    TsvReader.from_path[MyData](path, on_comment=writer.write_comment) as reader,
):
    writer.write_all(reader)

assert Path(f"{path}.copy").read_text() == path.read_text()
```

### Extra Columns

A record can end with an `ExtraColumns` field, which holds as text the columns no other field takes, in file order.
Readers fill it, writers write it back, and a header only needs to name the other fields.

```python
from typeline import ExtraColumns

@dataclass
class Region:
    name: str
    start: int
    extra: ExtraColumns = ()

path.write_text("exon1\t10\n\nexon2\t20\t0.9\tHIGH\n")

with TsvReader.from_path[Region](path, header=False) as reader:
    assert list(reader) == [Region("exon1", 10), Region("exon2", 20, ("0.9", "HIGH"))]
```

A record can instead end with a `NamedExtraColumns[T]` field, which holds those columns as a `dict[str, T]` keyed by their names in the header, in file order.
Each column is read and written as a field of type `T` would be, codecs included.
Readers need a header that lists the columns, and writers list them in the header after the other fields.
By default, those are the columns of the first record written, so every record must hold the same columns.

```python
from dataclasses import field

from typeline import NamedExtraColumns

@dataclass
class Bin:
    size: int
    counts: NamedExtraColumns[int] = field(default_factory=dict)

path.write_text("size\tall.fr\tall.rf\n187\t4123\t12\n")

with TsvReader.from_path[Bin](path) as reader:
    assert list(reader) == [Bin(187, {"all.fr": 4123, "all.rf": 12})]
```

When records hold different columns, declare them all with `extra_column_names`:

```python
@dataclass
class Probe:
    name: str
    metrics: NamedExtraColumns[float | None] = field(default_factory=dict)

probes = [Probe("p1", {"gc": 0.41}), Probe("p2", {"tm": 61.5, "gc": 0.52})]

with TsvWriter.from_path[Probe](path, header=True, extra_column_names=["gc", "tm"]) as writer:
    writer.write_all(probes)

assert path.read_text() == "name\tgc\ttm\np1\t0.41\t\np2\t0.52\t61.5\n"

with TsvReader.from_path[Probe](path) as reader:
    assert [probe.metrics for probe in reader] == [
        {"gc": 0.41, "tm": None},
        {"gc": 0.52, "tm": 61.5},
    ]
```

The header lists the declared columns in order, so it can be written before any record.
A column a record leaves out is written as `None` would be and reads back as `None`, so `T` must allow `None`, either as `T | None` or through a codec with `missing` text.
A column that was not declared is refused with a `ValueError`, as is a record type without a `NamedExtraColumns` field.

### Counter Columns

A `CounterColumns[E]` field is a `Counter[E]` held in one column per member of the enum `E`, each named after its member's value, which must be text.
A record may have several such fields, as long as no two columns share a name.
Writers write every member's count in enum order, where the field sits among the other fields.
Readers find the member columns by name in a header, wherever they sit, or in enum order at the field's place when there is no header.
Every member needs a column, and every count must be a non-negative integer.

```python
from collections import Counter
from enum import StrEnum

from typeline import CounterColumns

class Base(StrEnum):
    A = "A"
    C = "C"
    G = "G"
    T = "T"

@dataclass
class Pileup:
    position: int
    counts: CounterColumns[Base]

with TsvWriter.from_path[Pileup](path) as writer:
    writer.write_header()
    writer.write(Pileup(100, Counter({Base.A: 12, Base.G: 3})))

assert path.read_text() == "position\tA\tC\tG\tT\n100\t12\t0\t3\t0\n"

path.write_text("position\tT\tG\tC\tA\n101\t2\t0\t0\t9\n")

with TsvReader.from_path[Pileup](path) as reader:
    assert list(reader) == [Pileup(101, Counter({Base.A: 9, Base.T: 2, Base.C: 0, Base.G: 0}))]
```

With an `ExtraColumns` field, the columns that are neither fields nor member columns are kept as extra columns.

### Column Names

A column is named after its field, unless `rename` gives it another name.
Writers can write these names in the header, and readers will match a pre-existing header to them, in any column order.
A column name can be any text, like `%GC` or `mean depth`, and can be made at runtime too.

```python
@dataclass
class Coverage:
    sample: str
    gc: float
    frac_below_min: float

min_depth = 20
rename = {"gc": "%GC", "frac_below_min": f"frac_below_{min_depth}x"}

with TsvWriter.from_path[Coverage](path, rename=rename) as writer:
    writer.write_header()
    writer.write(Coverage("s1", 41.2, 0.03))

assert path.read_text() == "sample\t%GC\tfrac_below_20x\ns1\t41.2\t0.03\n"

with TsvReader.from_path[Coverage](path, rename=rename) as reader:
    assert list(reader) == [Coverage("s1", 41.2, 0.03)]
```

A field has one column, so once it is given another name, that name replaces the field's name and the old one is retired.
Names are checked when a reader or writer is built.
If you name a column for something that is not a field, for an `ExtraColumns` or `CounterColumns` field, or give two columns the same name, then an exception is raised.
Without a header, columns are read in field order and `rename` has no effect.
A name starting with a comment prefix, like `#chrom`, is quoted when it starts a header, unless the reader and writer are given `comment_prefixes` that it does not start with, like `["##"]`.

### Turning Off Quoting

Readers and writers quote fields with `"` as CSV does, so text can hold the delimiter and line breaks.
For formats without quoting, `quoting=False` reads and writes `"` as ordinary text.
Without quoting, a writer refuses text that holds the delimiter or a line break with a `ValueError`.

```python
with TsvWriter.from_path[Region](path, quoting=False) as writer:
    writer.write(Region('"exon1', 10, ('say "hi"',)))

assert path.read_text() == '"exon1\t10\tsay "hi"\n'

with TsvReader.from_path[Region](path, header=False, quoting=False) as reader:
    assert list(reader) == [Region('"exon1', 10, ('say "hi"',))]
```

### Custom Field Formats

`str` fields are written as they are, `int` and `float` fields as JSON numbers, and `bool` fields as `true` and `false`, and each reads back only such text, so `12.0` is not an `int` and `True` is not a `bool`.
A union of plain types, like `int | str`, reads its text as the first of `bool`, `int`, `float`, and `str` that fits.
Dates, times, UUIDs, decimals, enums, and literals are written as their usual text too, and lists, tuples, sets, dicts, and nested dataclasses as JSON.
For any other text format, a `FieldCodec` reads a field from its text and writes it back, chosen by the field's type.
The value a codec reads is the field's value as it is, so a codec returns the field's type.
Helpers in `typeline.codecs` cover common formats.
Among them, `nan` gives NaN and the infinities their own text, like `?`, where a float field would write `nan`, `inf`, and `-inf`.

```python
from datetime import date

from typeline import Codecs
from typeline.codecs import boolean, delimited

@dataclass
class Visit:
    patient: str
    seen: date
    consented: bool
    blocks: list[int]

codecs: Codecs = {
    bool: boolean(true="Y", false="N"),
    list[int]: delimited(int, sep=";"),
}

with TsvWriter.from_path[Visit](path, codecs=codecs) as writer:
    writer.write(Visit("P-001", date(2026, 9, 29), True, [3, 1, 4]))

assert path.read_text() == "P-001\t2026-09-29\tY\t3;1;4\n"

with TsvReader.from_path[Visit](path, header=False, codecs=codecs) as reader:
    assert list(reader) == [Visit("P-001", date(2026, 9, 29), True, [3, 1, 4])]
```

Custom types nested anywhere inside a field, like a `list[Interval]`, are handled by `enc_hook`, which turns such an object into builtin values, and `dec_hook`, which builds it back from them.
The hooks apply to the fields msgspec handles, and each raises `NotImplementedError` for types it does not handle.

```python
class Interval:
    def __init__(self, start: int, end: int) -> None:
        self.start = start
        self.end = end

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Interval) and (self.start, self.end) == (other.start, other.end)

def enc_hook(obj: object) -> object:
    if isinstance(obj, Interval):
        return [obj.start, obj.end]
    raise NotImplementedError

def dec_hook(kind: type, obj: object) -> object:
    if kind is Interval:
        return Interval(*obj)
    raise NotImplementedError

@dataclass
class Target:
    gene: str
    intervals: list[Interval]

with TsvWriter.from_path[Target](path, enc_hook=enc_hook) as writer:
    writer.write(Target("BRCA1", [Interval(1, 9), Interval(20, 25)]))

assert path.read_text() == "BRCA1\t[[1,9],[20,25]]\n"

with TsvReader.from_path[Target](path, header=False, dec_hook=dec_hook) as reader:
    assert list(reader) == [Target("BRCA1", [Interval(1, 9), Interval(20, 25)])]
```

### Your Own Format

Subclass a reader to give a format its own defaults.
A format with another delimiter, which must be one ASCII character, subclasses a reader or writer with it, e.g. `class PipeReader(DelimitedDataReader[RecordType], delimiter="|")`.

```python
from typing import TextIO

from typing_extensions import Unpack

from typeline import ReaderOptions, RecordType
from typeline.codecs import key_value

class VcfLikeReader(TsvReader[RecordType]):
    def __init__(self, handle: TextIO, /, **options: Unpack[ReaderOptions]) -> None:
        defaults: ReaderOptions = {
            "codecs": {dict[str, str]: key_value()},
            "header": False,
            "none_field": ".",
        }
        super().__init__(handle, **(defaults | options))

@dataclass
class Site:
    chrom: str
    pos: int
    ident: str | None
    info: dict[str, str]

path.write_text("#CHROM\tPOS\tID\tINFO\nchr1\t100\t.\tDP=10;AF=0.5\n")

with VcfLikeReader.from_path[Site](path) as reader:
    assert list(reader) == [Site("chr1", 100, None, {"DP": "10", "AF": "0.5"})]
```

Type checkers see `VcfLikeReader.from_path[Site](...)` as a `TsvReader[Site]`, its closest built-in reader.
A subclass can add its own constructors that take a record type the same way by decorating a classmethod with `SubscriptableClassmethod`.

A reader fixed to one record type can add `FixedRecordType` to its bases, and is then built without a subscript.

```python
from typeline import FixedRecordType

class SiteReader(VcfLikeReader[Site], FixedRecordType):
    pass

with SiteReader.from_path(path) as reader:
    assert list(reader) == [Site("chr1", 100, None, {"DP": "10", "AF": "0.5"})]
```

More examples, from sample sheets to GFF3 and colored genomic features, are in [`tests/test_real_world_examples.py`](./tests/test_real_world_examples.py).

## Development and Testing

See the [contributing guide](./CONTRIBUTING.md) for more information.
