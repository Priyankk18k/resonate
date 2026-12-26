"""Object storage with create-only writes, on GCS or a local directory."""

from __future__ import annotations

import mimetypes
import os
import uuid
from pathlib import Path
from typing import Protocol


class AlreadyExists(Exception):
    pass


def content_type(path: str) -> str:
    return mimetypes.guess_type(path)[0] or "application/json"


class Store(Protocol):
    def create(self, path: str, body: bytes) -> None: ...
    def replace(self, path: str, body: bytes) -> None: ...
    def read(self, path: str) -> bytes | None: ...
    def head(self, path: str, size: int = 65536) -> bytes: ...
    def list(self, prefix: str) -> list[str]: ...
    def delete(self, path: str) -> None: ...


class LocalStore:
    def __init__(self, root: str | Path):
        self.root = Path(root)

    def _temp(self, path: str, body: bytes) -> tuple[Path, Path]:
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        temp = target.with_name(f"{target.name}.{uuid.uuid4().hex}.tmp")
        temp.write_bytes(body)
        return temp, target

    def create(self, path: str, body: bytes) -> None:
        temp, target = self._temp(path, body)
        try:
            os.link(temp, target)
        except FileExistsError as exc:
            raise AlreadyExists(path) from exc
        finally:
            temp.unlink()

    def replace(self, path: str, body: bytes) -> None:
        temp, target = self._temp(path, body)
        temp.replace(target)

    def read(self, path: str) -> bytes | None:
        target = self.root / path
        return target.read_bytes() if target.is_file() else None

    def head(self, path: str, size: int = 65536) -> bytes:
        with (self.root / path).open("rb") as f:
            return f.read(size)

    def list(self, prefix: str) -> list[str]:
        files = (p.relative_to(self.root).as_posix() for p in self.root.rglob("*") if p.is_file())
        return sorted(p for p in files if p.startswith(prefix) and not p.endswith(".tmp"))

    def delete(self, path: str) -> None:
        (self.root / path).unlink()


class GcsStore:
    def __init__(self, bucket: str, client=None):
        from google.cloud import storage

        self.bucket = (client or storage.Client()).bucket(bucket)

    def create(self, path: str, body: bytes) -> None:
        from google.api_core.exceptions import PreconditionFailed

        try:
            self.bucket.blob(path).upload_from_string(body, content_type(path), if_generation_match=0)
        except PreconditionFailed as exc:
            raise AlreadyExists(path) from exc

    def replace(self, path: str, body: bytes) -> None:
        self.bucket.blob(path).upload_from_string(body, content_type(path))

    def read(self, path: str) -> bytes | None:
        from google.api_core.exceptions import NotFound

        try:
            return self.bucket.blob(path).download_as_bytes()
        except NotFound:
            return None

    def head(self, path: str, size: int = 65536) -> bytes:
        return self.bucket.blob(path).download_as_bytes(end=size - 1)

    def list(self, prefix: str) -> list[str]:
        return sorted(b.name for b in self.bucket.client.list_blobs(self.bucket, prefix=prefix))

    def delete(self, path: str) -> None:
        self.bucket.blob(path).delete()


def open_store(uri: str) -> Store:
    return GcsStore(uri.removeprefix("gs://").strip("/")) if uri.startswith("gs://") else LocalStore(uri)
