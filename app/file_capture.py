"""Capture explicitly linked output files while a response is still running."""
import threading
import logging
import time

from .artifacts import references
from .file_reads import read_budget


class ContainerKeepalive:
    """Refresh active containers even during long gaps between Python calls."""
    def __init__(self, touch, *, interval=60.0):
        self.touch = touch
        self.interval = interval
        self.last = {}

    def __call__(self, containers):
        now = time.monotonic()
        for container_id in containers:
            if container_id not in self.last:
                # Discovery or preflight just used this sandbox. Defer the
                # first heartbeat rather than adding a redundant request.
                self.last[container_id] = now
                continue
            if now - self.last[container_id] < self.interval:
                continue
            self.last[container_id] = now
            self.touch(container_id)


class LiveFileCapture:
    def __init__(self, capture, *, interval=5.0, final_seconds=30.0, heartbeat=None):
        self.capture = capture
        self.heartbeat = heartbeat
        self.interval = interval
        self._lock = threading.RLock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread = None
        self._containers = set()
        self._citations = {}
        self._paths = set()
        self._completed = set()
        self.final_seconds = final_seconds
        self._deadline = None

    def expired(self):
        return self._deadline is not None and time.monotonic() >= self._deadline

    def observe(self, value, *, completed=False):
        containers, citations, paths = references(value)
        if not containers and not citations and not paths:
            return
        with self._lock:
            if self._stop.is_set():
                return
            changed = not set(containers).issubset(self._containers)
            changed |= not paths.issubset(self._paths)
            self._paths.update(paths)
            def completed_ids(item):
                if isinstance(item, dict):
                    if (item.get('type') == 'code_interpreter_call' and item.get('id')
                            and (completed or item.get('status') == 'completed')):
                        yield item['id']
                    for child in item.values():
                        yield from completed_ids(child)
                elif isinstance(item, list):
                    for child in item:
                        yield from completed_ids(child)
            ids = set(completed_ids(value))
            changed |= not ids.issubset(self._completed)
            self._completed.update(ids)
            self._containers.update(containers)
            for source in citations:
                key = (source['container_id'], source['file_id'])
                merged = {**self._citations.get(key, {}), **{k: v for k, v in source.items() if v is not None}}
                changed |= merged != self._citations.get(key)
                self._citations[key] = merged
            if changed:
                self._wake.set()
            if self._thread is None:
                self._thread = threading.Thread(target=self._run, daemon=True, name='file-capture')
                self._thread.start()

    def _run(self):
        while True:
            self._wake.wait(self.interval)
            self._wake.clear()
            if self.expired():
                return
            with self._lock:
                containers = tuple(sorted(self._containers))
                snapshot = {'output': [
                    *({'type': 'code_interpreter_call', 'container_id': cid} for cid in containers),
                    *({'type': 'container_file_citation' if row['container_id'] else 'file_path', **row}
                      for row in self._citations.values()),
                    {'type': 'output_text', 'text': '\n'.join(
                        f'[file](<sandbox:{path}>)' for path in sorted(self._paths))},
                ]}
                stopping = self._stop.is_set()
                snapshot['capture_final'] = stopping
            try:
                # A progressing large download may take several minutes. Only
                # closing the worker or an idle socket should interrupt it.
                with read_budget(None, cancelled=self.expired):
                    self.capture(snapshot)
                if not stopping and self.heartbeat:
                    self.heartbeat(containers)
            except InterruptedError:
                pass
            except Exception:
                logging.getLogger(__name__).exception('Live file capture failed')
            if stopping or self.expired():
                return

    def close(self, *, finish=True):
        if self._deadline is None:
            self._deadline = time.monotonic() + (self.final_seconds if finish else 0)
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join()
