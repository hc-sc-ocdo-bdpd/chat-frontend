"""Checkpointed file transfers, independent of model generation requests."""
from __future__ import annotations

import json
import threading
import uuid
import weakref
from contextlib import contextmanager
from pathlib import Path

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

    @classmethod
    def can_retry_as_parts(cls, error):
        # Rate limiting and conflicts should retry the same request with backoff.
        return cls.transient(error) and field(error, "status_code") not in {409, 429}

    def send(self, operation, handle, *, part=1, parts=1, size_bytes=0, fallback_to_parts=False):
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
                retry = (self.transient(error) and attempt < 3
                         and not (fallback_to_parts and self.can_retry_as_parts(error)))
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
