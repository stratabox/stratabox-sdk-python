"""Archive packing and safe tar extraction utilities for `stratabox`."""

from __future__ import annotations

import contextlib
import io
import os
import posixpath
import tarfile
from pathlib import Path, PurePosixPath

from .errors import InvalidArgumentError


def pack_tar_source(source: str | Path | bytes | bytearray | memoryview) -> bytes:
    """Normalize a local directory, tar/tar.gz file path, or raw archive bytes into archive bytes.

    When `source` points to a local directory, its contents are packed in-memory as a
    deterministic gzip-compressed tar archive (`.tar.gz`) with relative POSIX arcnames,
    preserving executable file modes, symlinks, and empty subdirectories.
    """
    if isinstance(source, (bytes, bytearray, memoryview)):
        return bytes(source)
    src_path = Path(source)
    if not src_path.exists():
        raise FileNotFoundError(f"archive source does not exist: {src_path}")
    if src_path.is_dir():
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tf:

            def _add_dir(current: Path) -> None:
                for child in sorted(current.iterdir(), key=lambda p: p.name):
                    rel = child.relative_to(src_path).as_posix()
                    tf.add(child, arcname=rel, recursive=False)
                    if child.is_dir() and not child.is_symlink():
                        _add_dir(child)

            _add_dir(src_path)
        return buf.getvalue()
    if src_path.is_file():
        return src_path.read_bytes()
    raise InvalidArgumentError(f"unsupported archive source path: {src_path}")


class _UnsafeArchiveError(InvalidArgumentError, ValueError):
    """Raised when a tar archive attempts path traversal, symlink escape, or special device creation."""


def _normalize_tar_member_parts(name: str) -> tuple[str, ...]:
    if "\x00" in name:
        raise _UnsafeArchiveError(f"unsafe NUL byte in tar member path: {name!r}")
    if name.startswith(("/", "\\")) or "\\" in name:
        raise _UnsafeArchiveError(f"unsafe absolute or backslash tar member path: {name!r}")
    posix = PurePosixPath(name)
    if posix.is_absolute():
        raise _UnsafeArchiveError(f"unsafe absolute tar member path: {name!r}")
    parts: list[str] = []
    for part in posix.parts:
        if part == "..":
            raise _UnsafeArchiveError(f"unsafe path traversal in tar member path: {name!r}")
        if part in ("", "."):
            continue
        parts.append(part)
    return tuple(parts)


def safe_extract_tar_bytes(archive_bytes: bytes, dest_dir: str | Path) -> None:
    """Safely extract `.tar` / `.tar.gz` bytes into `dest_dir`, blocking traversal and symlink escapes."""
    dest_root = Path(dest_dir).resolve()
    dest_root.mkdir(parents=True, exist_ok=True)

    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:*") as tf:
        members = tf.getmembers()
        dir_entries: list[tuple[tarfile.TarInfo, tuple[str, ...]]] = []
        file_entries: list[tuple[tarfile.TarInfo, tuple[str, ...]]] = []
        link_entries: list[tuple[tarfile.TarInfo, tuple[str, ...]]] = []
        sym_entries: list[tuple[tarfile.TarInfo, tuple[str, ...]]] = []

        for member in members:
            parts = _normalize_tar_member_parts(member.name)
            if member.isdev() or member.ischr() or member.isblk() or member.isfifo():
                raise _UnsafeArchiveError(
                    f"unsafe special file type in tar archive: {member.name!r}"
                )
            if not parts:
                if member.isdir():
                    continue
                raise _UnsafeArchiveError(f"invalid root tar member: {member.name!r}")

            if member.isdir():
                dir_entries.append((member, parts))
            elif member.isfile():
                file_entries.append((member, parts))
            elif member.islnk():
                if "\x00" in member.linkname or "\\" in member.linkname:
                    raise _UnsafeArchiveError(
                        f"unsafe hardlink target in tar archive: {member.name!r} -> {member.linkname!r}"
                    )
                link_parts = _normalize_tar_member_parts(member.linkname)
                if not link_parts:
                    raise _UnsafeArchiveError(
                        f"unsafe empty hardlink target in tar archive: {member.name!r}"
                    )
                link_entries.append((member, parts))
            elif member.issym():
                linkname = member.linkname
                if "\x00" in linkname or "\\" in linkname:
                    raise _UnsafeArchiveError(
                        f"unsafe symlink target in tar archive: {member.name!r} -> {linkname!r}"
                    )
                if linkname.startswith("/") or PurePosixPath(linkname).is_absolute():
                    raise _UnsafeArchiveError(
                        f"unsafe absolute symlink target in tar archive: {member.name!r} -> {linkname!r}"
                    )
                parent_rel = posixpath.join(*parts[:-1]) if len(parts) > 1 else ""
                combined = posixpath.normpath(
                    posixpath.join(parent_rel, linkname) if parent_rel else linkname
                )
                if combined == ".." or combined.startswith("../") or combined.startswith("/"):
                    raise _UnsafeArchiveError(
                        f"unsafe symlink escape in tar archive: {member.name!r} -> {linkname!r}"
                    )
                sym_entries.append((member, parts))
            else:
                raise _UnsafeArchiveError(f"unsupported tar member type for {member.name!r}")

        def _reject_existing_symlink_ancestors(
            entry_parts: tuple[str, ...],
            *,
            include_leaf: bool,
            leaf_must_be_dir: bool = True,
            label: str,
        ) -> None:
            check_parts = entry_parts if include_leaf else entry_parts[:-1]
            last_idx = len(entry_parts) - 1
            cur = dest_root
            for idx, part in enumerate(check_parts):
                cur = cur / part
                if cur.is_symlink():
                    raise _UnsafeArchiveError(
                        f"tar entry traverses pre-existing symlink component {part!r}: {label!r}"
                    )
                is_leaf = idx == last_idx
                if cur.exists() and not cur.is_dir() and (not is_leaf or leaf_must_be_dir):
                    raise _UnsafeArchiveError(
                        f"tar entry parent component {part!r} is not a directory: {label!r}"
                    )

        for member, parts in dir_entries:
            _reject_existing_symlink_ancestors(parts, include_leaf=True, label=member.name)
        for member, parts in (*file_entries, *link_entries, *sym_entries):
            _reject_existing_symlink_ancestors(parts, include_leaf=False, label=member.name)

        def _ensure_safe_dir(dir_parts: tuple[str, ...], label: str) -> Path:
            cur = dest_root
            for part in dir_parts:
                cur = cur / part
                if cur.is_symlink():
                    raise _UnsafeArchiveError(
                        f"tar entry traverses symlink component {part!r}: {label!r}"
                    )
                if cur.exists():
                    if not cur.is_dir():
                        raise _UnsafeArchiveError(
                            f"tar entry parent component {part!r} is not a directory: {label!r}"
                        )
                    try:
                        resolved_cur = cur.resolve()
                    except (RuntimeError, OSError) as exc:
                        raise _UnsafeArchiveError(
                            f"tar entry parent component cannot be resolved safely: {label!r}"
                        ) from exc
                    if not resolved_cur.is_relative_to(dest_root):
                        raise _UnsafeArchiveError(
                            f"tar entry escapes destination directory: {label!r}"
                        )
                else:
                    cur.mkdir()
            return cur

        def _prepare_target(entry_parts: tuple[str, ...], label: str) -> Path:
            parent = _ensure_safe_dir(entry_parts[:-1], label)
            target = parent / entry_parts[-1]
            if target.is_symlink():
                target.unlink()
            return target

        for member, parts in dir_entries:
            _ensure_safe_dir(parts, member.name)

        for member, parts in file_entries:
            target = _prepare_target(parts, member.name)
            extracted = tf.extractfile(member)
            data = extracted.read() if extracted is not None else b""
            target.write_bytes(data)
            safe_mode = member.mode & 0o777
            if safe_mode:
                with contextlib.suppress(OSError):
                    os.chmod(target, safe_mode)

        for member, parts in link_entries:
            target = _prepare_target(parts, member.name)
            link_parts = _normalize_tar_member_parts(member.linkname)
            _reject_existing_symlink_ancestors(
                link_parts, include_leaf=True, leaf_must_be_dir=False, label=member.linkname
            )
            src_target = dest_root.joinpath(*link_parts)
            try:
                resolved_src = src_target.resolve()
            except (RuntimeError, OSError) as exc:
                raise _UnsafeArchiveError(
                    f"unsafe hardlink target in tar archive: {member.name!r} -> {member.linkname!r}"
                ) from exc
            if not resolved_src.is_relative_to(dest_root):
                raise _UnsafeArchiveError(
                    f"unsafe hardlink escape in tar archive: {member.name!r} -> {member.linkname!r}"
                )
            if target.exists() or target.is_symlink():
                target.unlink()
            os.link(src_target, target)

        created_symlinks: list[tuple[tarfile.TarInfo, Path]] = []

        def _cleanup_created_symlinks() -> None:
            for _, sym_path in created_symlinks:
                if sym_path.is_symlink():
                    with contextlib.suppress(OSError):
                        sym_path.unlink()

        for member, parts in sym_entries:
            target = _prepare_target(parts, member.name)
            if target.exists() or target.is_symlink():
                target.unlink()
            os.symlink(member.linkname, target)
            created_symlinks.append((member, target))

        allow_missing = getattr(os.path, "ALLOW_MISSING", None)
        for member, target in created_symlinks:
            try:
                with contextlib.suppress(FileNotFoundError):
                    os.stat(target)
                if allow_missing is not None:
                    resolved_target = Path(os.path.realpath(target, strict=allow_missing))
                else:
                    resolved_target = target.resolve()
            except (RuntimeError, OSError) as exc:
                _cleanup_created_symlinks()
                raise _UnsafeArchiveError(
                    f"unsafe symlink cycle or unresolvable target in tar archive: "
                    f"{member.name!r} -> {member.linkname!r}"
                ) from exc
            if not resolved_target.is_relative_to(dest_root):
                _cleanup_created_symlinks()
                raise _UnsafeArchiveError(
                    f"unsafe chained symlink escape in tar archive: "
                    f"{member.name!r} -> {member.linkname!r}"
                )


__all__ = [
    "pack_tar_source",
    "safe_extract_tar_bytes",
]
