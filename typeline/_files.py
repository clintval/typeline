import bz2
import errno
import gzip
import io
import lzma
import os
import re
import stat
import weakref
from collections.abc import Callable
from contextlib import suppress
from functools import partial
from pathlib import Path
from secrets import token_hex
from typing import IO
from typing import TYPE_CHECKING
from typing import Any
from typing import TextIO

from typing_extensions import override

if TYPE_CHECKING:
    from _typeshed import WriteableBuffer

SIGNATURES: dict[str, re.Pattern[bytes]] = {
    "gzip": re.compile(rb"\x1f\x8b"),
    "bzip2": re.compile(rb"BZh[1-9](1AY&SY|\x17rE8P\x90)"),
    "xz": re.compile(rb"\xfd7zXZ\x00"),
}
"""The first bytes of each compression format, which reading detects."""

SIGNATURE_LENGTH: int = 10
"""The number of bytes that holds the longest signature."""

SUFFIXES: dict[str, str] = {".gz": "gzip", ".bz2": "bzip2", ".xz": "xz"}
"""The file extensions of each compression format, which writing uses."""

OPENERS: dict[str, Callable[..., Any]] = {"gzip": gzip.open, "bzip2": bz2.open, "xz": lzma.open}
"""How to open a file to write in each compression format."""

DECOMPRESSORS: dict[str, Callable[[io.BufferedReader], Any]] = {
    "gzip": lambda source: gzip.GzipFile(fileobj=source),
    "bzip2": bz2.BZ2File,
    "xz": lzma.LZMAFile,
}
"""How to decompress a stream of each compression format, which leaves the stream open."""

COMPRESSORS: dict[str, Callable[[IO[bytes], str], Any]] = {
    "gzip": lambda sink, name: gzip.GzipFile(filename=name, mode="wb", fileobj=sink),
    "bzip2": lambda sink, _: bz2.BZ2File(sink, "wb"),
    "xz": lambda sink, _: lzma.LZMAFile(sink, "wb"),
}
"""How to compress into a stream in each format, as a file of a name would be, leaving it open."""


class _Prefixed(io.RawIOBase):
    """A stream of bytes already read from a stream, followed by the rest of that stream."""

    def __init__(self, prefix: bytes, rest: io.BufferedReader) -> None:
        self._prefix: bytes = prefix
        self._rest: io.BufferedReader = rest

    @override
    def readable(self) -> bool:
        return True

    @override
    def readinto(self, buffer: "WriteableBuffer", /) -> int:
        if not self._prefix:
            return self._rest.readinto(buffer)
        with memoryview(buffer) as view:
            count = min(len(view), len(self._prefix))
            view[:count] = self._prefix[:count]
        self._prefix = self._prefix[count:]
        return count


class _TextFile(io.TextIOWrapper):
    """UTF-8 text on an open file, named after the file and closing it when closed."""

    def __init__(self, stream: Any, source: IO[bytes], *, encoding: str) -> None:
        super().__init__(stream, encoding=encoding, newline="")
        self._source: IO[bytes] = source

    @property
    @override
    def name(self) -> Any:
        return self._source.name

    @override
    def close(self) -> None:
        try:
            super().close()
        finally:
            self._source.close()


def _start(source: io.BufferedReader) -> tuple[bytes, io.BufferedReader]:
    """Look at the first bytes of a stream, without consuming them, even when it cannot seek."""
    start = source.peek(SIGNATURE_LENGTH)[:SIGNATURE_LENGTH]
    if not start or len(start) == SIGNATURE_LENGTH:
        return start, source
    start = source.read(SIGNATURE_LENGTH)
    return start, io.BufferedReader(_Prefixed(start, source))


def on_line(line_number: int | None, file_name: str | None) -> str:
    """Name the line a record starts on in an error, and its file when it has a name."""
    if line_number is None:
        return ""
    if file_name is None:
        return f" on line {line_number}"
    return f" on line {line_number} of '{file_name}'"


def open_for_reading(path: Path | str) -> TextIO:
    """Open a file or pipe once to read as UTF-8 text, decompressing it when it is compressed.

    Gzip, bzip2, and xz are recognized by the first bytes of the file, not by its suffix.
    The file is opened and read only once, so a pipe such as a FIFO or `/dev/stdin` works.
    A byte order mark is skipped, and line breaks are left as they are.
    Closing the returned handle closes the file.

    Args:
        path: the path of the file or pipe to read; a leading `~` is the home directory.

    Returns:
        A text handle whose `name` is the path it was opened from.

    Raises:
        OSError: if the file cannot be opened, e.g. `FileNotFoundError` for a missing file.
        UnicodeDecodeError: when reading text that is not UTF-8.
    """
    source = Path(path).expanduser().open("rb")
    try:
        start, stream = _start(source)
        compression = next(
            (name for name, signature in SIGNATURES.items() if signature.match(start)), None
        )
        buffer: Any = stream if compression is None else DECOMPRESSORS[compression](stream)
        return _TextFile(buffer, source, encoding="utf-8-sig")
    except BaseException:
        source.close()
        raise


def open_for_writing(path: Path | str) -> TextIO:
    """Open a file to write as UTF-8 text, compressing it when its extension asks for it."""
    path = Path(path).expanduser()
    compression = SUFFIXES.get(path.suffix)
    opener = Path.open if compression is None else OPENERS[compression]
    handle: TextIO = opener(path, "wt", encoding="utf-8", newline="")
    return handle


DESCRIPTORS: tuple[str, ...] = (
    "/dev/stdin",
    "/dev/stdout",
    "/dev/stderr",
    "/dev/fd/*",
    "/proc/*/fd/*",
    "/proc/*/task/*/fd/*",
)
"""Paths reaching a file through an open descriptor, which only that descriptor may write."""


def is_replaceable(path: Path) -> bool:
    """Whether a path is a regular file, or nothing yet, rather than a pipe, device, or descriptor.

    A path like `/dev/stdout` can reach a regular file that only an open descriptor may write to, so
    a path reaching one of the `DESCRIPTORS`, directly or through symbolic links, is never replaced.
    """
    try:
        if not stat.S_ISREG(path.stat().st_mode):
            return False
    except FileNotFoundError:
        return True
    if os.name != "posix":
        return True
    while True:
        path = path.parent.resolve() / path.name
        if any(path.match(pattern) for pattern in DESCRIPTORS):
            return False
        if not path.is_symlink():
            return True
        path = path.parent / path.readlink()


STAGING_ATTEMPTS: int = 8
"""How many names a staged file tries, each with a fresh random token, before giving up."""


def _close_and_remove(handle: TextIO, staged: Path, pid: int) -> None:
    """Close a staged file and remove it, ignoring a failure to close it, unless in a forked child.

    A forked child inherits the cleanup of its parent's staged files, which it must leave alone.
    """
    if os.getpid() != pid:
        return
    try:
        with suppress(OSError):
            handle.close()
    finally:
        staged.unlink(missing_ok=True)


def _as_given(error: OSError, given: Path) -> OSError:
    """An error about a file, reported for the path the caller gave."""
    return OSError(error.errno, error.strerror, str(given))


def _create_beside(target: Path, given: Path, mode: int) -> tuple[IO[bytes], Path]:
    """Create a new file beside a target, under a name starting with a dot and ending in `.tmp`."""
    attempts = 0
    while True:
        staged = target.with_name(f".{target.name}.{token_hex(4)}.tmp")
        try:
            return open(staged, "xb", opener=partial(os.open, mode=mode)), staged
        except FileExistsError:
            attempts += 1
            if attempts == STAGING_ATTEMPTS:
                raise
        except OSError as error:
            raise _as_given(error, given) from error


def _copy_mode(target: Path, sink: IO[bytes], staged: Path) -> None:
    """Give a staged file the permissions of the file it replaces, if that file exists yet."""
    try:
        mode = stat.S_IMODE(target.stat().st_mode)
    except FileNotFoundError:
        return
    if hasattr(os, "fchmod"):
        os.fchmod(sink.fileno(), mode)
    else:
        staged.chmod(mode)


class StagedFile:
    """A file written beside a path, which takes the place of the path only when kept.

    Its name starts with a dot, which hides it on POSIX systems only. It is removed when discarded,
    or when it is collected or the program exits first, but not when a forked child exits. One
    replacing a file is made private, then given that file's mode before anything is written.
    Keeping or discarding it from several threads at once is not safe.
    """

    def __init__(self, path: Path) -> None:
        self._given: Path = path
        self._path: Path = path.resolve()
        if self._path.exists() and not os.access(self._path, os.W_OK):
            raise PermissionError(errno.EACCES, os.strerror(errno.EACCES), str(path))
        sink, staged = _create_beside(self._path, path, 0o600 if self._path.exists() else 0o666)
        self._staged: Path = staged
        compression = SUFFIXES.get(path.suffix)
        try:
            _copy_mode(self._path, sink, staged)
            stream = sink if compression is None else COMPRESSORS[compression](sink, str(path))
            self.handle: TextIO = _TextFile(stream, sink, encoding="utf-8")
        except BaseException:
            sink.close()
            self._staged.unlink()
            raise
        self._remove: weakref.finalize[[TextIO, Path, int], StagedFile] = weakref.finalize(
            self, _close_and_remove, self.handle, self._staged, os.getpid()
        )

    def keep(self) -> None:
        """Close the file and move it into place, reporting an error for the path given."""
        try:
            try:
                self.handle.close()
                _ = self._staged.replace(self._path)
            except OSError as error:
                if error.errno is None:
                    raise
                raise _as_given(error, self._given) from error
        except BaseException:
            _ = self._remove()
            raise
        _ = self._remove.detach()

    def discard(self) -> None:
        """Close and remove the file, leaving the path as it was."""
        _ = self._remove()
