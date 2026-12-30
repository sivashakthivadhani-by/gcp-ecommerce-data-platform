"""Minimal object store with preconditions: a gs:// bucket, or a local folder for tests."""

from __future__ import annotations

import hashlib
import time
from pathlib import Path

ABSENT = 0  # `if_generation_match=ABSENT` means "only create, never overwrite"


class PreconditionFailed(Exception):
    pass


class LocalStore:
    def __init__(self, root: str):
        self.root = Path(root)

    def _generation(self, path: Path) -> int:
        return int(hashlib.sha256(path.read_bytes()).hexdigest()[:12], 16) if path.exists() else ABSENT

    def write(self, name: str, data: bytes, if_generation_match: int | None = None) -> None:
        path = self.root / name
        if if_generation_match is not None and self._generation(path) != if_generation_match:
            raise PreconditionFailed(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".tmp")
        temporary.write_bytes(data)
        for attempt in range(10):
            try:
                temporary.replace(path)
                return
            except PermissionError:  # Windows: a scanner briefly holds the file open
                if attempt == 9:
                    raise
                time.sleep(0.05)

    def read(self, name: str) -> tuple[bytes, int] | None:
        path = self.root / name
        return (path.read_bytes(), self._generation(path)) if path.exists() else None

    def exists(self, name: str) -> bool:
        return (self.root / name).exists()

    def delete(self, name: str, if_generation_match: int | None = None) -> None:
        path = self.root / name
        if if_generation_match is not None and self._generation(path) != if_generation_match:
            raise PreconditionFailed(name)
        path.unlink(missing_ok=True)


class GcsStore:
    def __init__(self, bucket: str):
        from google.cloud import storage

        self.bucket = storage.Client().bucket(bucket)

    def write(self, name: str, data: bytes, if_generation_match: int | None = None) -> None:
        from google.api_core import exceptions

        try:
            self.bucket.blob(name).upload_from_string(data, if_generation_match=if_generation_match)
        except exceptions.PreconditionFailed as exc:
            raise PreconditionFailed(name) from exc

    def read(self, name: str) -> tuple[bytes, int] | None:
        blob = self.bucket.get_blob(name)
        if blob is None:
            return None
        return blob.download_as_bytes(if_generation_match=blob.generation), blob.generation

    def exists(self, name: str) -> bool:
        return self.bucket.blob(name).exists()

    def delete(self, name: str, if_generation_match: int | None = None) -> None:
        from google.api_core import exceptions

        try:
            self.bucket.blob(name).delete(if_generation_match=if_generation_match)
        except exceptions.NotFound:
            pass
        except exceptions.PreconditionFailed as exc:
            raise PreconditionFailed(name) from exc


def open_store(uri: str) -> LocalStore | GcsStore:
    if uri.startswith("gs://"):
        return GcsStore(uri.removeprefix("gs://").strip("/"))
    return LocalStore(uri)
