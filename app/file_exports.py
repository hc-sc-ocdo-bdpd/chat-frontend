"""Verified identity and execution evidence for a sandbox file handoff."""
from __future__ import annotations

import json
import re
from pathlib import PurePosixPath

from .diagnostics import response_details
from .file_links import container_path


MARKER = 'FILE_EXPORT_RESULT '


class FileExportError(RuntimeError):
    def __init__(self, message, response, *, reason='not_published', pending_export=None):
        super().__init__(message)
        self.details = {'reason': reason, 'response': response_details(response)}
        self.response = response
        self.pending_export = pending_export
        if pending_export:
            self.details['pending_export'] = pending_export


def verification_code(source_path, export_path):
    """Generate path-safe code that copies and checks bytes without model inference."""
    return f'''import hashlib, json, os, stat, zipfile
source_path = {json.dumps(source_path)}
export_path = {json.dumps(export_path)}
result = {{"source": source_path, "export": export_path}}
if not os.path.exists(source_path):
    result["status"] = "source_missing"
elif not stat.S_ISREG(os.lstat(source_path).st_mode):
    result["status"] = "not_regular"
elif os.path.getsize(source_path) == 0:
    result["status"] = "empty"
else:
    if source_path.lower().endswith(".zip"):
        with zipfile.ZipFile(source_path) as archive:
            if archive.testzip() is not None:
                raise ValueError("Source ZIP failed its integrity test")
    original_hash = hashlib.sha256()
    with open(source_path, "rb") as src, open(export_path, "xb") as dst:
        for chunk in iter(lambda: src.read(1024 * 1024), b""):
            original_hash.update(chunk)
            dst.write(chunk)
        dst.flush()
        os.fsync(dst.fileno())
    copied_hash = hashlib.sha256()
    with open(export_path, "rb") as check:
        for chunk in iter(lambda: check.read(1024 * 1024), b""):
            copied_hash.update(chunk)
    if copied_hash.digest() != original_hash.digest():
        raise ValueError("Export copy failed its SHA-256 check")
    result.update(status="verified", bytes=os.path.getsize(export_path), sha256=copied_hash.hexdigest())
print({json.dumps(MARKER)} + json.dumps(result, sort_keys=True))
'''


def execution_result(response, source_path, export_path):
    """Read evidence only from tool logs, never from assistant claims or code."""
    matches = []
    for item in response.get('output', []):
        if item.get('type') != 'code_interpreter_call' or item.get('status') != 'completed':
            continue
        for output in item.get('outputs') or []:
            if not isinstance(output, dict) or output.get('type') != 'logs':
                continue
            for line in str(output.get('logs') or '').splitlines():
                if not line.startswith(MARKER):
                    continue
                try:
                    value = json.loads(line[len(MARKER):])
                except (ValueError, TypeError):
                    continue
                if not isinstance(value, dict):
                    continue
                if value.get('source') != source_path or value.get('export') != export_path:
                    continue
                if value.get('status') == 'verified':
                    size = value.get('bytes')
                    digest = value.get('sha256')
                    if (isinstance(size, bool) or not isinstance(size, int) or size <= 0
                            or not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest)):
                        continue
                elif value.get('status') not in {'source_missing', 'not_regular', 'empty'}:
                    continue
                matches.append(value)
    return matches[-1] if matches else None


def request_options(model):
    """Reserve enough output for packaging rather than exhausting it on reasoning."""
    efforts = getattr(model, 'reasoning_efforts', ()) or ()
    for effort in ('low', 'minimal', 'medium', 'high'):
        if effort in efforts:
            return {'reasoning': {'effort': effort}, 'max_output_tokens': 16384}
    return {'max_output_tokens': 16384}


def resolve_pending(source, exports):
    """Map a delayed provider file only to the unique export name we requested."""
    provider_path = container_path(source.get('sandbox_path') or '')
    name = PurePosixPath(provider_path).name
    matches = []
    for export in exports:
        expected = container_path(export.get('export_path') or '')
        logical = container_path(export.get('sandbox_path') or '')
        if (not expected or not logical or export.get('container_id') != source.get('container_id')
                or not re.match(r'^chat-export-[0-9a-f]{12}-', PurePosixPath(expected).name)):
            continue
        expected_name = PurePosixPath(expected).name
        if provider_path == expected or name.endswith('-' + expected_name):
            matches.append(export)
    if len(matches) != 1:
        return None
    export = matches[0]
    return {**source, 'provider_sandbox_path': provider_path,
            'sandbox_path': export['sandbox_path'],
            'filename': PurePosixPath(export['sandbox_path']).name,
            **{key: export[key] for key in ('expected_bytes', 'expected_sha256') if key in export}}
