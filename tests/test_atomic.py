import bz2
import gzip
import lzma
import os
import stat
import sys
from collections.abc import Callable
from dataclasses import dataclass
from io import StringIO
from pathlib import Path
from typing import Any
from typing import TextIO

import pytest
from typing_extensions import Unpack
from typing_extensions import override

from typeline import FixedRecordType
from typeline import TsvReader
from typeline import TsvWriter
from typeline import WriterOptions


@dataclass(frozen=True)
class Sample:
    """A small record for testing files written atomically."""

    name: str
    reads: int


RECORDS = [Sample("tumor", 1200), Sample("normal", 980)]
OLD = "name\treads\nold\t1\n"


class RunError(Exception):
    """An error raised on purpose inside a writer's `with` block."""


def without_gzip_time(data: bytes) -> bytes:
    """Drop the time a gzip file was written from its header, so two files can be compared."""
    return data[:4] + data[8:] if data.startswith(b"\x1f\x8b") else data


@pytest.mark.parametrize(
    "suffix,decompress",
    [("", bytes), (".gz", gzip.decompress), (".bz2", bz2.decompress), (".xz", lzma.decompress)],
)
def test_atomic_writer_writes_the_same_file_as_a_writer_in_place(
    tmp_path: Path, suffix: str, decompress: Callable[[bytes], bytes]
) -> None:
    """Test that an atomic writer writes the bytes a writer in place does, compressed or not."""
    in_place = tmp_path / f"in_place.tsv{suffix}"
    atomic = tmp_path / "atomic" / f"in_place.tsv{suffix}"
    atomic.parent.mkdir()

    with TsvWriter.from_path[Sample](in_place, header=True) as writer:
        writer.write_all(RECORDS)
    with TsvWriter.from_path[Sample](atomic, header=True, atomic=True) as writer:
        writer.write_all(RECORDS)

    assert without_gzip_time(atomic.read_bytes()) == without_gzip_time(in_place.read_bytes())
    assert decompress(atomic.read_bytes()).decode() == f"name\treads{os.linesep}" + "".join(
        f"{record.name}\t{record.reads}{os.linesep}" for record in RECORDS
    )
    assert sorted(path.name for path in atomic.parent.iterdir()) == [atomic.name]


def test_atomic_writer_leaves_the_path_alone_until_it_is_closed(tmp_path: Path) -> None:
    """Test that an atomic writer writes nothing at its path until it is closed."""
    new = tmp_path / "new.tsv"
    old = tmp_path / "old.tsv"
    _ = old.write_text(OLD)

    with (
        TsvWriter.from_path[Sample](new, header=True, atomic=True) as new_writer,
        TsvWriter.from_path[Sample](old, header=True, atomic=True) as old_writer,
    ):
        new_writer.write_all(RECORDS)
        old_writer.write_all(RECORDS)
        assert not new.exists()
        assert old.read_text() == OLD

    assert list(TsvReader.from_path[Sample](new)) == RECORDS
    assert list(TsvReader.from_path[Sample](old)) == RECORDS


@pytest.mark.parametrize("existing", [True, False])
def test_atomic_writer_leaves_the_path_as_it_was_when_its_with_block_raises(
    tmp_path: Path, existing: bool
) -> None:
    """Test that leaving the with block by an exception keeps an old file, or makes no file."""
    path = tmp_path / "samples.tsv.gz"
    if existing:
        _ = path.write_text(OLD)

    with (
        pytest.raises(RunError),
        TsvWriter.from_path[Sample](path, header=True, atomic=True) as writer,
    ):
        writer.write(RECORDS[0])
        raise RunError

    assert [p.name for p in tmp_path.iterdir()] == ([path.name] if existing else [])
    assert not existing or path.read_text() == OLD


def test_atomic_writer_closed_without_a_with_block_moves_its_file_into_place(
    tmp_path: Path,
) -> None:
    """Test that close moves the file into place, and that closing again does nothing."""
    path = tmp_path / "samples.tsv"
    writer = TsvWriter.from_path[Sample](path, header=True, atomic=True)
    writer.write_all(RECORDS)
    writer.close()
    writer.close()

    assert list(TsvReader.from_path[Sample](path)) == RECORDS

    with TsvWriter.from_path[Sample](path, atomic=True) as writer:
        writer.close()

    assert path.read_text() == ""


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no POSIX permissions")
def test_atomic_writer_keeps_the_permissions_of_the_file_it_replaces(tmp_path: Path) -> None:
    """Test that a replaced file keeps its mode, and a new file gets the mode of any new file."""
    old = tmp_path / "old.tsv"
    _ = old.write_text(OLD)
    old.chmod(0o640)
    in_place = tmp_path / "in_place.tsv"
    new = tmp_path / "new.tsv"

    for path, atomic in [(old, True), (in_place, False), (new, True)]:
        with TsvWriter.from_path[Sample](path, atomic=atomic) as writer:
            writer.write_all(RECORDS)

    assert stat.S_IMODE(old.stat().st_mode) == 0o640
    assert stat.S_IMODE(new.stat().st_mode) == stat.S_IMODE(in_place.stat().st_mode)


@pytest.mark.skipif(sys.platform != "win32" and os.geteuid() == 0, reason="root may write any file")
def test_atomic_writer_refuses_a_file_it_could_not_write_in_place(tmp_path: Path) -> None:
    """Test that a read-only file is refused, as a writer in place refuses it, and left alone."""
    path = tmp_path / "samples.tsv"
    _ = path.write_text(OLD)
    path.chmod(0o444)

    try:
        with pytest.raises(PermissionError, match=r"samples\.tsv"):
            _ = TsvWriter.from_path[Sample](path, atomic=True)
        assert path.read_text() == OLD
        assert [p.name for p in tmp_path.iterdir()] == [path.name]
    finally:
        path.chmod(0o644)


@pytest.mark.skipif(sys.platform == "win32", reason="Symbolic links need privileges on Windows")
def test_atomic_writer_replaces_the_file_a_symbolic_link_points_to(tmp_path: Path) -> None:
    """Test that a symbolic link stays a link to the file it pointed to, which is replaced."""
    target = tmp_path / "data" / "samples.tsv"
    target.parent.mkdir()
    _ = target.write_text(OLD)
    link = tmp_path / "samples.tsv"
    link.symlink_to(target)

    with TsvWriter.from_path[Sample](link, header=True, atomic=True) as writer:
        writer.write_all(RECORDS)

    assert link.is_symlink()
    assert list(TsvReader.from_path[Sample](target)) == RECORDS
    assert [p.name for p in target.parent.iterdir()] == [target.name]


def test_atomic_writer_removes_its_file_when_it_cannot_be_moved_into_place(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a failed move, e.g. over a file another process holds open, leaves the path."""
    path = tmp_path / "samples.tsv"
    _ = path.write_text(OLD)

    def refuse(_self: Path, _target: Any) -> Path:
        raise PermissionError("in use")

    monkeypatch.setattr(Path, "replace", refuse)

    with (
        pytest.raises(PermissionError, match="in use"),
        TsvWriter.from_path[Sample](path, atomic=True) as writer,
    ):
        writer.write_all(RECORDS)

    assert path.read_text() == OLD
    assert [p.name for p in tmp_path.iterdir()] == [path.name]


def test_atomic_writer_removes_its_file_when_the_header_cannot_be_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a header that fails as the writer is closed leaves the path as it was."""
    path = tmp_path / "samples.tsv"
    writer = TsvWriter.from_path[Sample](path, header=True, atomic=True)

    def refuse(_names: list[str]) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(writer, "_write_header", refuse)

    with pytest.raises(OSError, match="disk full"):
        writer.close()

    assert list(tmp_path.iterdir()) == []


def test_atomic_writer_removes_its_file_when_the_writer_is_refused_after_opening_it(
    tmp_path: Path,
) -> None:
    """Test that a writer refused only once its file is open leaves no file behind."""

    class FileShyWriter(TsvWriter[Sample], FixedRecordType):
        """A writer that refuses any stream that is not in memory."""

        @override
        def __init__(self, handle: TextIO, /, **options: Unpack[WriterOptions]) -> None:
            if not isinstance(handle, StringIO):
                raise ValueError("no files")
            super().__init__(handle, **options)

    with pytest.raises(ValueError, match="no files"):
        _ = FileShyWriter.from_path(tmp_path / "samples.tsv", atomic=True)

    assert list(tmp_path.iterdir()) == []


def test_atomic_writer_removes_its_file_when_its_compressor_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a compressor that cannot be started leaves no file behind."""

    def refuse(_sink: Any, _name: str) -> Any:
        raise OSError("no compressor")

    monkeypatch.setattr("typeline._files.COMPRESSORS", {"gzip": refuse})

    with pytest.raises(OSError, match="no compressor"):
        _ = TsvWriter.from_path[Sample](tmp_path / "samples.tsv.gz", atomic=True)

    assert list(tmp_path.iterdir()) == []
