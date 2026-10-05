"""Checkpointed file transfers, independent of model generation requests."""
from __future__ import annotations

import json
import threading
import uuid
import weakref
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx

from .diagnostics import error_details, field


class UploadInterrupted(RuntimeError):
    pass


_locks_guard = threading.Lock()
_locks = weakref.WeakValueDictionary()


class UploadSession:
    def __init__(self, cache_dir=None, on_progress=None, cancel_event=None):
        self.cache_dir = Path(cache_dir) if cache_dir else None
        self.on_progress = on_progress or (lambda update: None)
        self.cancel_event = cancel_event or threading.Event()

    def check(self):
        if self.cancel_event.is_set():
            raise UploadInterrupted("File preparation stopped; completed uploads are saved.")

    @contextmanager
    def lock(self, key):
        with _locks_guard:
            lock = _locks.get(key)
            if lock is None:
                lock = threading.Lock()
                _locks[key] = lock
        while not lock.acquire(timeout=0.5):
            self.check()
        try:
            self.check()
            yield
        finally:
            lock.release()

    def read(self, key):
        if self.cache_dir:
            try:
                data = json.loads((self.cache_dir / (key + ".json")).read_text())
                if isinstance(data, dict):
                    return data
            except (OSError, ValueError):
                pass
        return {"parts": {}}

    def write(self, key, data):
        if self.cache_dir:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
            target = self.cache_dir / (key + ".json")
            temporary = self.cache_dir / (key + "." + uuid.uuid4().hex + ".tmp")
            try:
                temporary.write_text(json.dumps(data), encoding="utf-8")
                temporary.replace(target)
            finally:
                temporary.unlink(missing_ok=True)

    @staticmethod
    def transient(error):
        status = field(error, "status_code")
        return (isinstance(status, int) and (status in {408, 409, 429} or status >= 500)
                or isinstance(error, (httpx.TransportError, TimeoutError))
                or type(error).__name__ in {"APIConnectionError", "APITimeoutError"})

    def send(self, operation, handle, *, part=1, parts=1, size_bytes=0):
        # Only file uploads are retried here. Never use this for Responses POSTs.
        for attempt in range(1, 4):
            self.check()
            handle.seek(0)
            update = {"operation": "file_upload", "part": part, "parts": parts,
                      "part_bytes": size_bytes, "attempt": attempt}
            self.on_progress({**update, "status": "uploading"})
            try:
                result = operation()
                self.on_progress({**update, "status": "uploaded",
                                  "request_id": field(result, "_request_id")})
                return result
            except Exception as error:
                retry = self.transient(error) and attempt < 3
                self.on_progress({**update, "status": "retrying" if retry else "failed",
                                  "failure": error_details(error)})
                if not retry:
                    raise
                headers = field(field(error, "response"), "headers", {}) or {}
                try:
                    delay = min(30, max(1, float(headers.get("retry-after", 2 ** attempt))))
                except (TypeError, ValueError):
                    delay = 2 ** attempt
                if self.cancel_event.wait(delay):
                    self.check()


REASSEMBLE_SOURCE = '''from pathlib import Path
import hashlib, json, os, zipfile

def reassemble(transfer_id, directory="/mnt/data"):
    root = Path(directory)
    parts = {}
    manifest = None
    for candidate in root.glob("*.zip"):
        try:
            with zipfile.ZipFile(candidate) as archive:
                info = json.loads(archive.read("transport.json"))
                if info.get("transfer_id") == transfer_id:
                    manifest = info
                    parts[info["part_index"]] = candidate
        except (OSError, KeyError, ValueError, zipfile.BadZipFile):
            continue
    if not manifest:
        raise FileNotFoundError("No matching transport parts")
    name = manifest["original_name"]
    if Path(name).name != name or name in ("", ".", ".."):
        raise ValueError("Invalid output filename")
    destination = root / name
    temporary = root / (".reassemble-" + transfer_id + ".tmp")
    digest = hashlib.sha256()
    length = 0
    try:
        with temporary.open("wb") as output:
            for index in range(manifest["part_count"]):
                if index not in parts:
                    raise FileNotFoundError("Missing transport part " + str(index + 1))
                with zipfile.ZipFile(parts[index]) as archive, archive.open("payload.bin") as source:
                    for block in iter(lambda: source.read(1024 * 1024), b""):
                        output.write(block)
                        digest.update(block)
                        length += len(block)
        if length != manifest["size_bytes"] or digest.hexdigest() != manifest["sha256"]:
            raise ValueError("Reconstructed file failed size or SHA-256 verification")
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)
    return destination
'''
