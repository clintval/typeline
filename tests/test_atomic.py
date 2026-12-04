import bz2
import errno
import gc
import gzip
import lzma
import os
import stat
import subprocess
import sys
import textwrap
from collections.abc import Callable
from collections.abc import Generator
from contextlib import closing
from contextlib import nullcontext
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


@pytest.mark.parametrize("existing", [True, False])
def test_atomic_writer_discarded_outside_a_with_block_leaves_the_path_as_it_was(
    tmp_path: Path, existing: bool
) -> None:
    """Test that discard removes the hidden file, and that closing afterward does nothing."""
    path = tmp_path / "samples.tsv"
    if existing:
        _ = path.write_text(OLD)

    with closing(TsvWriter.from_path[Sample](path, header=True, atomic=True)) as writer:
        writer.write(RECORDS[0])
        writer.discard()

    assert [p.name for p in tmp_path.iterdir()] == ([path.name] if existing else [])
    assert not existing or path.read_text() == OLD


def test_writer_in_place_discarded_closes_its_file_without_a_pending_header(
    tmp_path: Path,
) -> None:
    """Test that discarding a writer in place closes it with what was written, and no header."""
    path = tmp_path / "samples.tsv"
    writer = TsvWriter.from_path[Sample](path, header=True)
    writer.write_comment("partial")
    writer.discard()
    writer.close()

    assert path.read_bytes() == f"# partial{os.linesep}".encode()


def test_writer_in_place_writes_its_pending_header_when_its_with_block_raises(
    tmp_path: Path,
) -> None:
    """Test that a writer without `atomic=True` is closed, not discarded, when its block raises."""
    path = tmp_path / "samples.tsv"

    with pytest.raises(RunError), TsvWriter.from_path[Sample](path, header=True):
        raise RunError

    assert path.read_bytes() == f"name\treads{os.linesep}".encode()


@pytest.mark.parametrize("fails", [False, True])
def test_atomic_writer_discarded_in_a_finally_block_keeps_only_a_closed_file(
    tmp_path: Path, fails: bool
) -> None:
    """Test that discarding after closing does nothing, and discarding before removes the file."""
    path = tmp_path / "samples.tsv"
    _ = path.write_text(OLD)

    with pytest.raises(RunError) if fails else nullcontext():
        writer = TsvWriter.from_path[Sample](path, header=True, atomic=True)
        try:
            writer.write_all(RECORDS)
            if fails:
                raise RunError
            writer.close()
        finally:
            writer.discard()

    assert path.read_text() == (OLD if fails else "name\treads\ntumor\t1200\nnormal\t980\n")
    assert [p.name for p in tmp_path.iterdir()] == [path.name]


def test_atomic_writer_never_closed_removes_its_file_when_collected(tmp_path: Path) -> None:
    """Test that a writer collected without being closed leaves no hidden file behind."""
    path = tmp_path / "samples.tsv"
    writer = TsvWriter.from_path[Sample](path, header=True, atomic=True)
    writer.write_all(RECORDS)
    assert len(list(tmp_path.iterdir())) == 1

    del writer
    _ = gc.collect()

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit, GeneratorExit])
def test_atomic_writer_leaves_the_path_as_it_was_on_a_base_exception(
    tmp_path: Path, error: type[BaseException]
) -> None:
    """Test that an interrupt or exit inside the with block also removes the hidden file."""
    path = tmp_path / "samples.tsv"
    _ = path.write_text(OLD)

    with pytest.raises(error), TsvWriter.from_path[Sample](path, atomic=True) as writer:
        writer.write_all(RECORDS)
        raise error

    assert path.read_text() == OLD
    assert [p.name for p in tmp_path.iterdir()] == [path.name]


def test_atomic_writer_in_a_generator_left_early_leaves_the_path_as_it_was(
    tmp_path: Path,
) -> None:
    """Test that closing a generator before it finishes removes the hidden file it was writing."""
    path = tmp_path / "samples.tsv"

    def write_each() -> Generator[Sample]:
        with TsvWriter.from_path[Sample](path, atomic=True) as writer:
            for record in RECORDS:
                writer.write(record)
                yield record

    records = write_each()
    _ = next(records)
    records.close()

    assert list(tmp_path.iterdir()) == []


def test_atomic_writer_removes_its_file_when_it_cannot_be_flushed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a flush that fails as the file is kept leaves the path as it was."""
    path = tmp_path / "samples.tsv"
    _ = path.write_text(OLD)
    writer = TsvWriter.from_path[Sample](path, atomic=True)
    writer.write_all(RECORDS)

    def refuse() -> None:
        raise OSError("disk full")

    monkeypatch.setattr(writer._handle, "flush", refuse)  # pyright: ignore[reportPrivateUsage]

    with pytest.raises(OSError, match="disk full"):
        writer.close()

    assert path.read_text() == OLD
    assert [p.name for p in tmp_path.iterdir()] == [path.name]


@pytest.mark.skipif(sys.platform == "win32", reason="Symbolic links need privileges on Windows")
def test_atomic_writer_creates_the_missing_target_of_a_dangling_symbolic_link(
    tmp_path: Path,
) -> None:
    """Test that a link to a file not yet written stays a link, to the new file."""
    target = tmp_path / "data" / "samples.tsv"
    target.parent.mkdir()
    link = tmp_path / "samples.tsv"
    link.symlink_to(target)

    with TsvWriter.from_path[Sample](link, header=True, atomic=True) as writer:
        writer.write_all(RECORDS)

    assert link.is_symlink()
    assert list(TsvReader.from_path[Sample](target)) == RECORDS
    assert [p.name for p in target.parent.iterdir()] == [target.name]


def test_atomic_writer_refers_to_its_path_when_the_directory_is_missing(tmp_path: Path) -> None:
    """Test that a missing directory is reported for the path given, not the hidden file."""
    path = tmp_path / "missing" / "samples.tsv"

    with pytest.raises(FileNotFoundError) as error:
        _ = TsvWriter.from_path[Sample](path, atomic=True)

    assert error.value.filename == str(path)
    assert ".tmp" not in str(error.value)


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no POSIX permissions")
@pytest.mark.skipif(sys.platform != "win32" and os.geteuid() == 0, reason="root may write any file")
def test_atomic_writer_refers_to_its_path_when_the_directory_is_read_only(tmp_path: Path) -> None:
    """Test that a writable file in a read-only directory is refused for the path given."""
    folder = tmp_path / "data"
    folder.mkdir()
    path = folder / "samples.tsv"
    _ = path.write_text(OLD)
    folder.chmod(0o555)

    try:
        with pytest.raises(PermissionError) as error:
            _ = TsvWriter.from_path[Sample](path, atomic=True)
        assert error.value.filename == str(path)
        assert path.read_text() == OLD
        assert [p.name for p in folder.iterdir()] == [path.name]
    finally:
        folder.chmod(0o755)


@pytest.mark.skipif(sys.platform == "win32", reason="Windows limits the whole path instead")
def test_atomic_writer_refers_to_its_path_when_the_hidden_name_is_too_long(
    tmp_path: Path,
) -> None:
    """Test that a name too long once the hidden file's affixes are added is reported as given."""
    path = tmp_path / f"{'a' * 250}.tsv"

    with pytest.raises(OSError) as error:
        _ = TsvWriter.from_path[Sample](path, atomic=True)

    assert error.value.errno == errno.ENAMETOOLONG
    assert error.value.filename == str(path)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no POSIX permissions")
def test_atomic_writer_gives_its_temporary_file_the_mode_of_the_file_it_replaces(
    tmp_path: Path,
) -> None:
    """Test that a private file's new contents are never readable by others while written."""
    path = tmp_path / "samples.tsv"
    _ = path.write_text(OLD)
    path.chmod(0o600)
    umask = os.umask(0o022)

    try:
        with TsvWriter.from_path[Sample](path, atomic=True) as writer:
            writer.write_all(RECORDS)
            (staged,) = [p for p in tmp_path.iterdir() if p.name != path.name]
            assert stat.S_IMODE(staged.stat().st_mode) == 0o600
    finally:
        _ = os.umask(umask)

    assert stat.S_IMODE(path.stat().st_mode) == 0o600


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no POSIX permissions")
def test_atomic_writer_creates_its_temporary_file_private_when_it_replaces_a_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a file replacing another is private even before it is given that file's mode."""
    path = tmp_path / "samples.tsv"
    _ = path.write_text(OLD)
    path.chmod(0o644)
    umask = os.umask(0o022)

    def leave_mode(_target: Path, _sink: Any, _staged: Path) -> None:
        return None

    monkeypatch.setattr("typeline._files._copy_mode", leave_mode)

    try:
        with TsvWriter.from_path[Sample](path, atomic=True) as writer:
            (staged,) = [p for p in tmp_path.iterdir() if p.name != path.name]
            assert stat.S_IMODE(staged.stat().st_mode) == 0o600
            writer.discard()
    finally:
        _ = os.umask(umask)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="no fork here")
def test_atomic_writer_keeps_its_file_when_a_forked_child_exits(tmp_path: Path) -> None:
    """Test that a forked child exiting normally leaves its parent's temporary file alone."""
    path = tmp_path / "samples.tsv"
    script = textwrap.dedent("""
        import os
        import sys
        from dataclasses import dataclass

        from typeline import TsvWriter

        @dataclass
        class Sample:
            name: str
            reads: int

        writer = TsvWriter.from_path[Sample](sys.argv[1], header=True, atomic=True)
        child = os.fork()
        if child == 0:
            sys.exit(0)
        _, status = os.waitpid(child, 0)
        assert os.waitstatus_to_exitcode(status) == 0
        writer.write(Sample("tumor", 1200))
        writer.close()
    """)

    result = subprocess.run(
        [sys.executable, "-c", script, str(path)], capture_output=True, text=True, check=False
    )

    assert result.returncode == 0, result.stderr
    assert list(TsvReader.from_path[Sample](path)) == [Sample("tumor", 1200)]
    assert [p.name for p in tmp_path.iterdir()] == [path.name]


def test_atomic_writer_refers_to_its_path_when_a_directory_takes_its_place(
    tmp_path: Path,
) -> None:
    """Test that a failed move into place is reported for the path given, not the hidden file."""
    path = tmp_path / "samples.tsv"
    writer = TsvWriter.from_path[Sample](path, atomic=True)
    writer.write_all(RECORDS)
    path.mkdir()

    with pytest.raises(OSError) as error:
        writer.close()

    assert error.value.filename == str(path)
    assert ".tmp" not in str(error.value)
    assert isinstance(error.value.__cause__, OSError)
    assert path.is_dir()
    assert [p.name for p in tmp_path.iterdir()] == [path.name]


def test_atomic_writer_refers_to_its_path_when_it_cannot_be_flushed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that an error flushing the file as it is kept is reported for the path given."""
    path = tmp_path / "samples.tsv"
    writer = TsvWriter.from_path[Sample](path, atomic=True)
    writer.write_all(RECORDS)

    def refuse() -> None:
        raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))

    monkeypatch.setattr(writer._handle, "flush", refuse)  # pyright: ignore[reportPrivateUsage]

    with pytest.raises(OSError) as error:
        writer.close()

    assert error.value.errno == errno.ENOSPC
    assert error.value.filename == str(path)
    assert list(tmp_path.iterdir()) == []


def test_atomic_writer_tries_a_fresh_name_when_its_temporary_name_is_taken(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a temporary name another file already has is skipped, leaving that file alone."""
    path = tmp_path / "samples.tsv"
    taken = tmp_path / ".samples.tsv.00000000.tmp"
    _ = taken.write_text(OLD)
    tokens = iter(["00000000", "00000001"])

    def token_hex(_length: int) -> str:
        return next(tokens)

    monkeypatch.setattr("typeline._files.token_hex", token_hex)

    with TsvWriter.from_path[Sample](path, header=True, atomic=True) as writer:
        writer.write_all(RECORDS)

    assert list(TsvReader.from_path[Sample](path)) == RECORDS
    assert taken.read_text() == OLD
    assert sorted(p.name for p in tmp_path.iterdir()) == [taken.name, path.name]


def test_atomic_writer_reports_the_temporary_name_when_every_one_is_taken(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that giving up on taken temporary names reports the name taken, not the path given."""
    path = tmp_path / "samples.tsv"
    taken = tmp_path / ".samples.tsv.00000000.tmp"
    _ = taken.write_text(OLD)

    def token_hex(_length: int) -> str:
        return "00000000"

    monkeypatch.setattr("typeline._files.token_hex", token_hex)

    with pytest.raises(FileExistsError) as error:
        _ = TsvWriter.from_path[Sample](path, atomic=True)

    assert Path(error.value.filename).name == taken.name
    assert taken.read_text() == OLD
    assert sorted(p.name for p in tmp_path.iterdir()) == [taken.name]


@pytest.mark.skipif(sys.platform != "win32", reason="NUL is a Windows device")
def test_atomic_writer_writes_the_nul_device_in_place(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that the `NUL` device, which cannot be replaced, is written in place."""
    monkeypatch.chdir(tmp_path)

    with TsvWriter.from_path[Sample]("NUL", header=True, atomic=True) as writer:
        writer.write_all(RECORDS)
        assert list(tmp_path.iterdir()) == []

    assert list(tmp_path.iterdir()) == []
