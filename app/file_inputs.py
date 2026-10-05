"""Recognize unchanged input copies without extracting or executing archives."""
import hashlib
import time
import zipfile
from collections import defaultdict
from pathlib import Path


class InputFileIndex:
    def __init__(self, paths, *, seconds=5, max_bytes=256 * 1024 * 1024):
        self.paths = list(dict.fromkeys(Path(p) for p in paths))
        self.deadline = time.monotonic() + seconds
        self.remaining = max_bytes
        self.entries = defaultdict(list)
        self.cache = {}
        self.indexed = False

    def _digest(self, stream, size):
        if size > self.remaining or time.monotonic() >= self.deadline:
            return None
        digest = hashlib.sha256()
        read = 0
        while True:
            if time.monotonic() >= self.deadline or self.remaining <= 0:
                return None
            block = stream.read(min(1024 * 1024, self.remaining))
            if not block:
                return digest.hexdigest() if read == size else None
            self.remaining -= len(block)
            read += len(block)
            digest.update(block)

    def _index(self):
        if self.indexed:
            return
        self.indexed = True
        for path in self.paths:
            if time.monotonic() >= self.deadline:
                break
            try:
                self.entries[(None, path.stat().st_size)].append((path, None))
                if path.suffix.lower() != '.zip':
                    continue
                with zipfile.ZipFile(path) as archive:
                    # Classification is optional; an oversized or damaged
                    # archive must never prevent the actual files being used.
                    for info in archive.infolist()[:10000]:
                        if not info.is_dir() and not info.flag_bits & 1:
                            name = info.filename.replace('\\', '/').rsplit('/', 1)[-1]
                            self.entries[(name, info.file_size)].append((path, info))
            except (OSError, ValueError, zipfile.BadZipFile):
                continue

    def matches(self, row, *, exclude=None):
        self._index()
        key = (Path(row['original_name']).name, int(row['size_bytes']))
        digest = row.get('sha256')
        if not digest:
            return False
        for path, info in self.entries.get(key, []) + self.entries.get((None, key[1]), []):
            if path == exclude:
                continue
            cache_key = (path, info.header_offset if info is not None else None)
            if cache_key not in self.cache:
                try:
                    if info is None:
                        with path.open('rb') as stream:
                            value = self._digest(stream, key[1])
                    else:
                        with zipfile.ZipFile(path) as archive, archive.open(info) as stream:
                            value = self._digest(stream, key[1])
                    self.cache[cache_key] = value
                except (OSError, ValueError, RuntimeError, zipfile.BadZipFile, NotImplementedError):
                    self.cache[cache_key] = None
            if self.cache[cache_key] == digest:
                return True
        return False


def current_versions(rows):
    """Keep saved historical downloads, but send only the latest source version."""
    latest = {}
    for row in rows:
        key = (row.get('source_endpoint_id'), row.get('source_container_id'),
               row.get('sandbox_path') or row.get('source_file_id') or row['id'])
        if not key[0] or not key[1]:
            key = (row['id'],)
        latest[key] = row
    return list(latest.values())


def select_inputs(sources):
    """Omit extracted copies only when their containing ZIP is also supplied."""
    # Input ZIPs are kept even if another ZIP happens to contain their bytes.
    # This prevents cyclic deduplication from removing both copies.
    explicit = InputFileIndex([s.path for s in sources if s.kind != 'generated'])
    sources = [s for s in sources if s.kind != 'generated' or not explicit.matches(s.row)]
    roots = [s for s in sources if s.kind != 'generated' or s.path.suffix.lower() == '.zip']
    index = InputFileIndex([s.path for s in roots])
    return [s for s in sources if s.kind != 'generated' or s in roots
            or not index.matches(s.row, exclude=s.path)]
