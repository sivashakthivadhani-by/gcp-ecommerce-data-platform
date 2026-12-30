"""Writes to the landing zone: a gs:// bucket, or a local folder for tests."""

from __future__ import annotations

from pathlib import Path


class Landing:
    def __init__(self, uri: str):
        self._bucket = None
        if uri.startswith("gs://"):
            from google.cloud import storage

            self._bucket = storage.Client().bucket(uri.removeprefix("gs://").strip("/"))
        else:
            self._root = Path(uri)

    def write(self, name: str, body: bytes) -> None:
        # A Cloud Storage upload is atomic: readers see the whole object or nothing.
        if self._bucket is not None:
            self._bucket.blob(name).upload_from_string(body)
            return
        path = self._root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_bytes(body)
        temporary.replace(path)

    def exists(self, name: str) -> bool:
        if self._bucket is not None:
            return self._bucket.blob(name).exists()
        return (self._root / name).exists()
