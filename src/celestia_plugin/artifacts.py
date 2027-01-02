"""Artifact store — per-job output files with wire-safe descriptors.

The engine writes outputs into a per-job directory inside the store root and
registers the ones it wants to expose; consumers list and fetch them over
the engine's HTTP surface (`/api/artifacts/...`). Path containment is
enforced — an artifact id never escapes the root.
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
import stat
import threading
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

log = logging.getLogger("celestia_plugin.artifacts")

_ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
_HASH_CHUNK_BYTES = 64 * 1024


@dataclass(frozen=True)
class Artifact:
    id: str
    job_id: str
    filename: str
    size: int
    sha256: str

    def to_payload(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "job_id": self.job_id,
            "filename": self.filename,
            "size": self.size,
            "sha256": self.sha256,
        }


class ArtifactError(Exception):
    pass


def _validate_filename(filename: str) -> None:
    if (
        not isinstance(filename, str)
        or not filename
        or "/" in filename
        or "\\" in filename
        or "\x00" in filename
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in filename)
        or filename in (".", "..")
        or filename.startswith(".")
    ):
        raise ArtifactError(f"invalid artifact filename: {filename!r}")


def _hash_file(path: Path, filename: str) -> tuple[int, str]:
    """Open without following symlinks, verify regular file on the opened fd,
    and stream SHA-256 + byte size from the same descriptor (no TOCTOU)."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise ArtifactError(f"artifact unreadable or symlink: {filename}") from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ArtifactError(f"artifact must be a regular file: {filename}")
        hasher = hashlib.sha256()
        total = 0
        with os.fdopen(fd, "rb") as fh:
            fd = -1  # ownership transferred to fh
            while True:
                chunk = fh.read(_HASH_CHUNK_BYTES)
                if not chunk:
                    break
                hasher.update(chunk)
                total += len(chunk)
        return total, hasher.hexdigest()
    finally:
        if fd >= 0:
            os.close(fd)


class ArtifactStore:
    def __init__(self, root: str | os.PathLike[str]) -> None:
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._artifacts: dict[str, Artifact] = {}
        self._by_job: dict[str, list[str]] = {}

    def _safe_job_dir_path(self, job_id: str) -> Path:
        if not isinstance(job_id, str) or not _ID_RE.fullmatch(job_id):
            raise ArtifactError(f"invalid job id: {job_id!r}")
        path = (self.root / job_id).resolve()
        if path.parent != self.root:
            raise ArtifactError(f"job directory escapes store root: {job_id!r}")
        return path

    def job_dir(self, job_id: str) -> Path:
        """The directory an engine writes this job's outputs into."""
        with self._lock:
            path = self._safe_job_dir_path(job_id)
            path.mkdir(parents=True, exist_ok=True)
            return path

    def register(self, job_id: str, filename: str) -> Artifact:
        """Expose one file already written under the job's directory.

        The descriptor (size/sha256) is a register-time snapshot; overwriting
        the file afterwards is not tracked — re-register (which mints a new
        artifact id) to publish new contents."""
        if not isinstance(job_id, str) or not _ID_RE.fullmatch(job_id):
            raise ArtifactError(f"invalid job id: {job_id!r}")
        _validate_filename(filename)
        job_dir = self._safe_job_dir_path(job_id)
        path = job_dir / filename
        if path.is_symlink():
            # A symlink swapped into the job dir would make us hash (and the
            # HTTP face serve) files outside the store root.
            raise ArtifactError(f"artifact must be a regular file: {filename}")
        if not path.is_file():
            raise ArtifactError(f"artifact file missing: {filename}")
        size, digest = _hash_file(path, filename)
        artifact = Artifact(
            id=uuid.uuid4().hex[:12],
            job_id=job_id,
            filename=filename,
            size=size,
            sha256=digest,
        )
        with self._lock:
            self._artifacts[artifact.id] = artifact
            self._by_job.setdefault(job_id, []).append(artifact.id)
        return artifact

    def get(self, artifact_id: str) -> Artifact | None:
        with self._lock:
            return self._artifacts.get(artifact_id)

    def path_of(self, artifact: Artifact) -> Path:
        if not isinstance(artifact.job_id, str) or not _ID_RE.fullmatch(artifact.job_id):
            raise ArtifactError("artifact job_id escapes the store root")
        _validate_filename(artifact.filename)
        job_dir = self._safe_job_dir_path(artifact.job_id)
        path = job_dir / artifact.filename
        if path.is_symlink():
            raise ArtifactError("artifact path is a symlink")
        resolved = path.resolve()
        if resolved.parent != job_dir or not resolved.is_relative_to(self.root):
            raise ArtifactError("artifact path escapes the store root")
        return resolved

    def list(self, job_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if job_id is None:
                ids = [a.id for a in self._artifacts.values()]
            else:
                ids = list(self._by_job.get(job_id, ()))
            return [self._artifacts[a].to_payload() for a in ids if a in self._artifacts]
