"""Verified identity and execution evidence for a sandbox file handoff."""
from __future__ import annotations

import base64
import hashlib
import json
import re
import uuid
from pathlib import PurePosixPath

from openai import APIStatusError

from . import file_reads
from .diagnostics import response_details
from .file_links import container_path
from .upload_session import UploadSession


MARKER = 'FILE_EXPORT_RESULT '
MAX_INLINE_EXPORT_BYTES = 512 * 1024
EXPORT_BLOCK_BYTES = 6 * 1024 - 128  # Leave room for the marker and checksum in each tool log.
BLOCKS_PER_READ = 16
BLOCKS_PER_RETRY = 4


class FileExportError(RuntimeError):
    def __init__(self, message, response, *, reason='not_published', pending_export=None):
        super().__init__(message)
        self.details = {'reason': reason, 'response': response_details(response)}
        self.response = response
        self.pending_export = pending_export
        if pending_export:
            self.details['pending_export'] = pending_export


class FileExportBlocked(ValueError):
    pass


class VerifiedReadError(ValueError):
    def __init__(self, message, reason):
        super().__init__(message)
        self.reason = reason


def export_is_blocked(response):
    return ((response.get('incomplete_details') or {}).get('reason') == 'content_filter'
            or (response.get('error') or {}).get('code') == 'content_filter'
            or any(entry.get('blocked') for entry in response.get('content_filters') or []))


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


def execution_result(response, source_path, export_path, *, container_id=None):
    """Read evidence only from tool logs, never from assistant claims or code."""
    matches = []
    for item in response.get('output', []):
        if item.get('type') != 'code_interpreter_call' or item.get('status') != 'completed':
            continue
        if container_id is not None and item.get('container_id') != container_id:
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


def can_read_verified_copy(export, response):
    if response.get('status') != 'completed' or export_is_blocked(response):
        return False
    size = export.get('expected_bytes')
    if (type(size) is not int or not 0 < size <= MAX_INLINE_EXPORT_BYTES
            or not export.get('container_id') or export.get('response_id') != response.get('id')):
        return False
    evidence = execution_result(response, export['sandbox_path'], export['export_path'],
                                 container_id=export['container_id'])
    return bool(evidence and evidence.get('bytes') == size
                and evidence.get('sha256') == export.get('expected_sha256'))


def _read_export_blocks(client, model, export, offsets):
    size, digest = export['expected_bytes'], export['expected_sha256']
    container_id = export['container_id']
    paths = list(dict.fromkeys(filter(None, (container_path(export['export_path']),
                                           container_path(export.get('sandbox_path') or '')))))
    marker = 'FILE_EXPORT_BYTES_' + uuid.uuid4().hex + ' '
    code = f'''import base64, hashlib, stat
from pathlib import Path
export_bytes = None
for filename in {paths!r}:
    export_file = Path(filename)
    try:
        if not stat.S_ISREG(export_file.lstat().st_mode) or not export_file.resolve().is_relative_to('/mnt/data'):
            continue
        with export_file.open('rb') as handle:
            candidate = handle.read({size + 1})
    except OSError:
        continue
    if len(candidate) == {size} and hashlib.sha256(candidate).hexdigest() == {digest!r}:
        export_bytes = candidate
        break
def emit_export_block(offset):
    if export_bytes is None:
        print({marker!r} + 'source_unavailable')
        return
    block = export_bytes[offset:offset + {EXPORT_BLOCK_BYTES}]
    print({marker!r} + str(offset) + ' ' + hashlib.sha256(block).hexdigest() + ' '
          + base64.b64encode(block).decode('ascii'))
emit_export_block({offsets[0]})
'''
    calls = '\n'.join(f'emit_export_block({offset})' for offset in offsets[1:])
    prompt = (
        'Read an existing verified file for delivery. Run the following Python exactly as written. '
        'Then run each remaining line in its own Code Interpreter call so the logs stay small. '
        'Keep the bytes in tool output only. Reply with Done after all calls.\n\n'
        f'```python\n{code}```\n\nRemaining calls:\n{calls}'
    )
    file_reads.check()
    try:
        response = client.with_options(timeout=120, max_retries=0).responses.create(
            model=model.deployment, input=prompt, tools=[{'type': 'code_interpreter', 'container': container_id}],
            tool_choice='required', store=False, include=['code_interpreter_call.outputs'],
            text={'verbosity': 'low'}, **request_options(model),
        )
    except APIStatusError as error:
        if error.code == 'content_filter':
            raise FileExportBlocked('Azure blocked delivery of the file') from error
        raise
    raw = response if isinstance(response, dict) else response.model_dump()
    if export_is_blocked(raw):
        raise FileExportBlocked('Azure blocked delivery of the file')
    if raw.get('status') != 'completed':
        return {}
    file_reads.check()
    blocks = {}
    for item in raw.get('output', []):
        if (item.get('type'), item.get('status'), item.get('container_id')) != (
                'code_interpreter_call', 'completed', container_id):
            continue
        for output in item.get('outputs') or []:
            if output.get('type') != 'logs':
                continue
            for line in (output.get('logs') or '').splitlines():
                if not line.startswith(marker):
                    continue
                value = line[len(marker):]
                if value == 'source_unavailable':
                    raise VerifiedReadError('The verified file is unavailable in the sandbox', 'source_unavailable')
                try:
                    offset_text, checksum, encoded = value.split(' ', 2)
                    offset = int(offset_text)
                    if offset not in offsets or len(encoded) > 4 * ((EXPORT_BLOCK_BYTES + 2) // 3):
                        continue
                    block = base64.b64decode(encoded, validate=True)
                except ValueError:
                    continue
                if (len(block) == min(EXPORT_BLOCK_BYTES, size - offset)
                        and hashlib.sha256(block).hexdigest() == checksum):
                    blocks[offset] = block
    return blocks


def read_verified_copy(client, model, export):
    """Transfer an exact verified file in bounded requests when it has no native file ID."""
    size = export['expected_bytes']
    if not container_path(export['export_path']) or not 0 < size <= MAX_INLINE_EXPORT_BYTES:
        raise VerifiedReadError('The file is outside the verified export limit', 'export_limit')
    offsets = list(range(0, size, EXPORT_BLOCK_BYTES))
    blocks = {}
    for start in range(0, len(offsets), BLOCKS_PER_READ):
        batch = offsets[start:start + BLOCKS_PER_READ]
        try:
            blocks.update(_read_export_blocks(client, model, export, batch))
        except Exception as exc:
            if not UploadSession.transient(exc):
                raise
        missing = [offset for offset in batch if offset not in blocks]
        for retry_start in range(0, len(missing), BLOCKS_PER_RETRY):
            blocks.update(_read_export_blocks(client, model, export, missing[retry_start:retry_start + BLOCKS_PER_RETRY]))
        missing_count = sum(offset not in blocks for offset in batch)
        if missing_count:
            raise VerifiedReadError(f'Azure omitted {missing_count} file blocks after retry', 'missing_blocks')
    content = b''.join(blocks[offset] for offset in offsets)
    if hashlib.sha256(content).hexdigest() != export['expected_sha256']:
        raise VerifiedReadError('Downloaded bytes differ from the verified file', 'checksum_mismatch')
    return content


def resolve_pending(source, exports):
    """Map a delayed provider file only to the unique export name we requested."""
    provider_path = container_path(source.get('sandbox_path') or '')
    filename = source.get('filename') or ''
    name = PurePosixPath(provider_path).name if provider_path else filename
    if not name or PurePosixPath(name).name != name:
        return None
    matches = []
    for export in exports:
        expected = container_path(export.get('export_path') or '')
        logical = container_path(export.get('sandbox_path') or '')
        if (not expected or not logical or export.get('container_id') != source.get('container_id')
                or not re.match(r'^chat-export-[0-9a-f]{12}-', PurePosixPath(expected).name)):
            continue
        expected_name = PurePosixPath(expected).name
        if (provider_path == expected or (not provider_path and name == expected_name)
                or name.endswith('-' + expected_name)):
            matches.append(export)
    if len(matches) != 1:
        return None
    export = matches[0]
    return {**source, 'provider_sandbox_path': provider_path,
            'sandbox_path': export['sandbox_path'],
            'filename': PurePosixPath(export['sandbox_path']).name,
            **{key: export[key] for key in ('expected_bytes', 'expected_sha256') if key in export}}


def verified_by_path(exports):
    return {export['sandbox_path']: export for export in exports
            if export.get('sandbox_path') and export.get('expected_bytes') and export.get('expected_sha256')}


def verified_source(source, verified):
    """Match a native reference to the original or its uniquely named, verified copy."""
    source = resolve_pending(source, verified.values()) or source
    proof = verified.get(source.get('sandbox_path'))
    if not proof or source.get('container_id') != proof['container_id']:
        return None
    return {**source, 'expected_bytes': proof['expected_bytes'], 'expected_sha256': proof['expected_sha256']}
