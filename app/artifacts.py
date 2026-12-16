"""Conversation-scoped discovery and durable retention of Azure sandbox files."""
from __future__ import annotations

import hashlib
import logging
import mimetypes
import os
import re
import time
import threading
import uuid
import weakref
from collections import deque
from pathlib import Path
from typing import Any

from .diagnostics import field
from .provider import make_client
from .file_links import container_path as _container_path, linked_paths
from . import file_reads

log = logging.getLogger(__name__)
_locks = weakref.WeakValueDictionary()
_locks_guard = threading.Lock()


def file_lock(key):
    with _locks_guard:
        return _locks.setdefault(tuple(key), threading.RLock())


def local_file(directory, record, *, verify=False):
    try:
        root = Path(directory).resolve()
        path = (root / record['stored_name']).resolve()
        path.relative_to(root)
        if not path.is_file() or path.stat().st_size != int(record['size_bytes']):
            return None
        if verify and record.get('sha256'):
            with path.open('rb') as handle:
                digest = hashlib.sha256()
                for block in iter(lambda: handle.read(1024 * 1024), b''):
                    file_reads.check()
                    digest.update(block)
                if digest.hexdigest() != record['sha256']:
                    return None
    except (OSError, ValueError, RuntimeError):
        return None
    return path


def choose_local(records):
    """Choose a current version only when its container and path are unambiguous."""
    unique = {r['id']: r for r in records}
    if not unique:
        return None
    if len(unique) > 1 and any(not r.get('sandbox_path') for r in unique.values()):
        return None
    groups = {(r.get('source_endpoint_id'), r.get('source_container_id'), r.get('sandbox_path'))
              for r in unique.values()}
    if len(groups) != 1:
        return next(iter(unique.values())) if len(unique) == 1 else None
    return max(unique.values(), key=lambda r: r.get('created_at', 0))


def restore_local(endpoint, directory, record, download):
    """Repair a local copy using its exact source, preserving the original bytes."""
    key = (record.get('source_container_id'), record.get('source_file_id'))
    if not key[1] or key[0] is None:
        raise FileNotFoundError('The local file is missing and has no saved source ID.')
    with file_lock((record.get('conversation_id'), endpoint.id, *key)):
        path = local_file(directory, record, verify=True)
        if path:
            return path
        root = Path(directory).resolve()
        path = (root / record['stored_name']).resolve()
        path.relative_to(root)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(path.suffix + '.part')
        try:
            sink = getattr(download, 'to_path', None)
            if sink:
                info = sink(endpoint, *key, temporary)
                if info['size_bytes'] != record['size_bytes']:
                    raise ValueError('Downloaded file size does not match the saved version')
                digest = info['sha256']
            else:
                upstream, content = download_content(endpoint, key, download, expected=record['size_bytes'])
                digest = hashlib.sha256(content).hexdigest()
                with temporary.open('wb') as handle:
                    handle.write(content)
                    handle.flush()
                    os.fsync(handle.fileno())
            if record.get('sha256') and digest != record['sha256']:
                raise ValueError('Azure returned a different file version. The saved download was not overwritten.')
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)
        return path


def raw(value):
    if isinstance(value, (dict, list)):
        return value
    if value is None:
        return {}
    return value.model_dump()


def references(value):
    containers, citations, paths = [], [], set()
    def visit(item):
        if isinstance(item, dict):
            kind = item.get('type')
            cid = item.get('container_id')
            if kind in {'code_interpreter_call', 'container_file_citation'} and cid:
                if cid not in containers:
                    containers.append(cid)
                if kind == 'container_file_citation' and item.get('file_id'):
                    name = item.get('filename') or item.get('name') or item['file_id']
                    citations.append({'container_id': cid, 'file_id': item['file_id'],
                                      'filename': name, 'sandbox_path': _container_path(item.get('sandbox_path')) or _container_path(name) or None})
                    if item.get('path_ambiguous'):
                        citations[-1]['path_ambiguous'] = True
            if kind == 'file_path' and item.get('file_id'):
                name = item.get('filename') or item['file_id']
                citations.append({'container_id': '', 'file_id': item['file_id'], 'filename': name,
                                  'sandbox_path': _container_path(item.get('sandbox_path')) or _container_path(name) or None})
            if kind == 'output_text':
                paths.update(linked_paths(item.get('text', '')))
            for key, child in item.items():
                if key != 'input_file_references':
                    visit(child)
        elif isinstance(item, list):
            for child in item:
                visit(child)
    visit(raw(value) if not isinstance(value, (dict, list)) else value)
    for citation in citations:
        if not citation['sandbox_path']:
            matching = [path for path in paths if Path(path).name == citation['filename']]
            if len(citations) == 1 and len(paths) == 1 and citation['filename'] == citation['file_id']:
                matching = list(paths)
            if len(matching) == 1:
                citation['sandbox_path'] = matching[0]
                if citation['filename'] == citation['file_id']:
                    citation['filename'] = Path(matching[0]).name
            elif len(matching) > 1:
                citation['path_ambiguous'] = True
        if citation.get('sandbox_path') and not citation.get('path_ambiguous'):
            paths.add(citation['sandbox_path'])
    return containers, citations, paths


def download_content(endpoint, key, download, *, expected=None, cancelled=None):
    """Retry idempotent reads, including briefly unavailable or truncated files."""
    for attempt in range(3):
        file_reads.check()
        if cancelled and cancelled():
            raise InterruptedError('File capture stopped')
        try:
            upstream = download(endpoint, *key)
            upstream.raise_for_status() if upstream.status_code >= 400 else None
            content = bytes(upstream.content)
            if expected is not None and len(content) != int(expected):
                raise ValueError('Downloaded file size does not match Azure metadata')
            return upstream, content
        except Exception as exc:
            if isinstance(exc, InterruptedError):
                raise
            status = getattr(exc, 'status_code', None) or getattr(getattr(exc, 'response', None), 'status_code', None)
            if status in {400, 401, 403, 410} or attempt == 2:
                raise
            time.sleep(.25 * 2 ** attempt)


def iter_container_files(client, container_id, *, limit=100):
    """Yield all metadata pages instead of silently stopping at the first 100 files."""
    listing = client.containers.files.list(container_id, limit=limit)
    pages = getattr(listing, 'iter_pages', None)
    if callable(pages):
        for page in pages():
            data = field(page, 'data')
            if data is None:
                data = page
            yield from data
        return
    yield from listing


def list_sources(client, containers, paths=None, *, errors=None, include_inputs=False):
    found = []
    for cid in containers:
        try:
            file_reads.check()
            wanted = set(paths) if paths is not None else None
            found_paths = set()
            for item in iter_container_files(client, cid, limit=100):
                file_reads.check()
                path = _container_path(field(item, 'path', ''))
                if not path or (paths is not None and path not in paths):
                    continue
                if paths is None and not include_inputs and field(item, 'source') == 'user':
                    continue
                if field(item, 'id'):
                    found.append({'container_id': cid, 'file_id': field(item, 'id'),
                                  'filename': Path(path).name, 'sandbox_path': path,
                                  'expected_bytes': field(item, 'bytes'), 'created_at': field(item, 'created_at'),
                                  'origin': field(item, 'source')})
                    found_paths.add(path)
                    if wanted is not None and found_paths >= wanted:
                        break
        except Exception as exc:
            if errors is None:
                raise
            errors.append(exc)
    return found


def describe_sources(client, sources, paths=(), *, errors=None):
    """Resolve Files API annotations that only supply a file ID."""
    described = []
    for source in sources:
        source = dict(source)
        if not source['container_id'] and source.get('filename') == source['file_id']:
            try:
                file_reads.check()
                detail = client.files.retrieve(source['file_id'])
                name = field(detail, 'filename')
                if name:
                    source['filename'] = Path(name).name
                    matches = [path for path in paths if Path(path).name == Path(name).name]
                    source['sandbox_path'] = _container_path(name) or (matches[0] if len(matches) == 1 else None)
                source['expected_bytes'] = field(detail, 'bytes')
            except Exception as exc:
                if errors is not None:
                    errors.append(exc)
        described.append(source)
    return described


def find_in_history(endpoint, response_ids, target, known_containers=(), *, saved_sources=(), exclude=(),
                    load_response=None, save_response=None, created_before=None, listing_cache=None,
                    refresh_first=False):
    """GET only. Never searches unrelated chats or creates a model response."""
    pending = deque(dict.fromkeys(response_ids))
    seen_responses, seen_containers = set(), set()
    transient_error = None
    exhausted = False
    remote_responses = 0
    deadline = time.monotonic() + 90
    def eligible(source):
        created = source.get('created_at')
        return created_before is None or not isinstance(created, (int, float)) or created <= created_before
    def cited_match(citations):
        matches = {(s['container_id'], s['file_id']): s for s in citations
                   if eligible(s) and (s.get('sandbox_path') == target or
                       (not s.get('sandbox_path') and not s.get('path_ambiguous')
                        and s.get('filename') == Path(target).name))
                   and (s['container_id'], s['file_id']) not in exclude}
        if len(matches) == 1:
            return {**next(iter(matches.values())), 'sandbox_path': target}
        return None
    with make_client(endpoint).with_options(timeout=file_reads.timeout(15.0), max_retries=0) as client:
        def inspect(containers):
            nonlocal transient_error
            exact = {}
            basename = {}
            wanted_name = Path(target).name
            for cid in containers:
                file_reads.check()
                if cid in seen_containers or time.monotonic() > deadline:
                    continue
                seen_containers.add(cid)
                try:
                    # A path-scoped cache is enough for the normal exact match.
                    # If that misses, enumerate metadata only and allow a unique
                    # basename match. This never downloads unrelated files and
                    # avoids the old whole-container capture bug.
                    if listing_cache is not None and cid in listing_cache:
                        listed, errors = listing_cache[cid]
                    else:
                        errors = []
                        listed = list_sources(client, [cid], {target}, errors=errors, include_inputs=True)
                        if listing_cache is not None:
                            listing_cache[cid] = (listed, errors)
                    for source in listed:
                        if source.get('sandbox_path') == target and eligible(source) and (cid, source['file_id']) not in exclude:
                            exact[(cid, source['file_id'])] = source
                    if not exact:
                        alias_errors = []
                        all_listed = list_sources(client, [cid], None, errors=alias_errors, include_inputs=True)
                        for source in all_listed:
                            if (eligible(source) and (cid, source['file_id']) not in exclude
                                    and Path(source.get('sandbox_path') or source.get('filename') or '').name == wanted_name):
                                basename[(cid, source['file_id'])] = source
                        errors = list(errors) + alias_errors
                    for exc in errors:
                        if getattr(exc, 'status_code', None) not in {404, 410}:
                            transient_error = exc
                except Exception as exc:
                    if getattr(exc, 'status_code', None) not in {404, 410}:
                        transient_error = exc
            if len(exact) > 1:
                raise ValueError('Several containers contain this exact path. Recovery cannot safely choose one.')
            if exact:
                return next(iter(exact.values()))
            if len(basename) > 1:
                raise ValueError('Several container files share this filename. Recovery cannot safely choose one.')
            if len(basename) == 1:
                return {**next(iter(basename.values())), 'sandbox_path': target}
            return None

        while pending and remote_responses < 200 and time.monotonic() < deadline:
            file_reads.check()
            rid = pending.popleft()
            if not rid or rid in seen_responses:
                continue
            seen_responses.add(rid)
            response = load_response(rid) if load_response else None
            previous = None
            if response is not None:
                containers, citations, _ = references(response)
                # Resolve this response before considering older versions of a path.
                match = cited_match(citations) or cited_match(
                    s for s in saved_sources if s['container_id'] in containers) or inspect(containers)
                if match:
                    return match
                previous = response.get('previous_response_id')
            if (response is None or response.get('status') not in {'completed', 'failed', 'incomplete', 'cancelled'}
                    or (refresh_first and len(seen_responses) == 1)):
                try:
                    # A checkpoint may precede the final tool output or citation.
                    remote_responses += 1
                    response = raw(client.responses.retrieve(rid))
                    if save_response:
                        save_response(response)
                except Exception as exc:
                    if getattr(exc, 'status_code', None) not in {404, 410}:
                        transient_error = exc
                else:
                    containers, citations, _ = references(response)
                    match = cited_match(citations) or cited_match(
                        s for s in saved_sources if s['container_id'] in containers) or inspect(containers)
                    if match:
                        return match
                    previous = response.get('previous_response_id') or previous
            if previous and previous not in seen_responses:
                pending.appendleft(previous)
            # Input history is immutable. Save its file references so a retry can
            # traverse earlier checkpoints without fetching the same pages again.
            history = response.get('input_file_references') if response else None
            if history is not None:
                containers, citations, _ = references(history)
                match = cited_match(citations) or inspect(containers)
                if match:
                    return match
                continue
            try:
                history = []
                for page in client.responses.input_items.list(rid, limit=100, order='desc').iter_pages():
                    file_reads.check()
                    containers, citations, _ = references([raw(item) for item in page.data])
                    history.extend({'type': 'code_interpreter_call', 'container_id': cid} for cid in containers)
                    history.extend({'type': 'container_file_citation', **source} for source in citations)
                    match = cited_match(citations) or inspect(containers)
                    if match:
                        return match
                    if time.monotonic() > deadline:
                        exhausted = True
                        break
                else:
                    if response and save_response:
                        save_response({**response, 'input_file_references': history})
            except ValueError:
                raise
            except Exception as exc:
                if getattr(exc, 'status_code', None) not in {404, 410}:
                    transient_error = exc
        # Persisted citations can outlive the provider's response records.
        match = cited_match(saved_sources) or inspect(known_containers)
        if match:
            return match
    if pending or exhausted or time.monotonic() >= deadline:
        raise RuntimeError('File lookup did not finish. Retry the download to continue recovery.')
    if transient_error is not None:
        raise RuntimeError('Azure file lookup is temporarily unavailable. Your locally saved files are unaffected.') from transient_error
    raise FileNotFoundError('No downloadable file matching this link was found in the available provider records. Open File status to inspect saved files and possible path mismatches.')


def retain_verified_output(endpoint, export, content, directory, conversation_id, *, database, owner_id):
    """Keep an exact local copy when the sandbox has no provider file ID."""
    path = _container_path(export['sandbox_path'])
    digest = hashlib.sha256(content).hexdigest()
    if not path or len(content) != export['expected_bytes'] or digest != export['expected_sha256']:
        raise ValueError('File bytes do not match the verified export')
    file_reads.check()
    with file_lock((conversation_id, owner_id, path, digest)):
        for record in database.list_message_generated_files(owner_id):
            if (record.get('sandbox_path') == path and record.get('sha256') == digest
                    and local_file(directory, record, verify=True)):
                return record
        filename = Path(path).name
        retained_id = str(uuid.uuid4())
        stored_name = str(Path(conversation_id) / f'{retained_id}{Path(filename).suffix[:16]}')
        destination = Path(directory) / stored_name
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary = destination.with_suffix(destination.suffix + '.part')
        record = {'id': retained_id, 'original_name': filename, 'stored_name': stored_name, 'sandbox_path': path,
                  'content_type': mimetypes.guess_type(filename)[0] or 'application/octet-stream',
                  'size_bytes': len(content), 'sha256': digest, 'source_endpoint_id': endpoint.id,
                  'source_container_id': export['container_id'], 'created_at': time.time(), 'message_id': owner_id}
        try:
            with temporary.open('xb') as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            temporary.replace(destination)
            database.stage_generated_file(conversation_id, owner_id, record)
        except Exception:
            temporary.unlink(missing_ok=True)
            destination.unlink(missing_ok=True)
            raise
        return record


def retain_sources(endpoint, sources, directory, conversation_id, download, *, database=None, owner_id=None, errors=None,
                   refresh=True, cancelled=None, on_progress=None, on_bytes=None):
    """Save each successful file independently, with atomic writes and hashes."""
    records = []
    directory = Path(directory)
    (directory / conversation_id).mkdir(parents=True, exist_ok=True)
    seen = set()
    # Persist the whole listing before the first slow download. A deadline or
    # process restart must not discard IDs of files later in the batch.
    if database and owner_id:
        database.remember_file_sources(conversation_id, owner_id, endpoint.id, sources)
    for index, source in enumerate(sources):
        if file_reads.stopped() or (cancelled and cancelled()):
            break
        if on_progress:
            on_progress(index + 1, len(sources))
        key = (source['container_id'], source['file_id'])
        if key in seen:
            continue
        seen.add(key)
        temporary = destination = content = None
        downloaded = False
        existing = []
        def cached_source():
            return next((f for f in reversed(existing) if f.get('source_endpoint_id') == endpoint.id
                         and f.get('source_container_id') == key[0] and f.get('source_file_id') == key[1]
                         and (source.get('expected_bytes') is None or f['size_bytes'] == source['expected_bytes'])
                         and (not source.get('expected_sha256') or f.get('sha256') == source['expected_sha256'])
                         and local_file(directory, f, verify=True)), None)
        lock = file_lock((conversation_id, endpoint.id, *key))
        while not lock.acquire(timeout=.1):
            if file_reads.stopped() or (cancelled and cancelled()):
                return records
        try:
            existing = database.list_generated_files(conversation_id) if database else []
            if not refresh:
                cached = cached_source()
                if cached:
                    if source.get('sandbox_path') and not cached.get('sandbox_path'):
                        cached['sandbox_path'] = source['sandbox_path']
                        database.set_generated_file_path(cached['id'], source['sandbox_path'])
                    records.append(cached)
                    continue
            filename = re.sub(r'[^\w.\- ()]', '_', Path(source.get('sandbox_path') or source['filename']).name) or 'download'
            retained_id = str(uuid.uuid4())
            stored_name = str(Path(conversation_id) / f'{retained_id}{Path(filename).suffix[:16]}')
            destination = directory / stored_name
            temporary = destination.with_suffix(destination.suffix + '.part')
            sink = getattr(download, 'to_path', None)
            if sink:
                for attempt in range(3):
                    file_reads.check()
                    try:
                        info = sink(endpoint, *key, temporary, cancelled=cancelled,
                                    on_bytes=(lambda size: on_bytes(source, size)) if on_bytes else None)
                        if source.get('expected_bytes') is not None and info['size_bytes'] != source['expected_bytes']:
                            raise ValueError('Downloaded file size does not match Azure metadata')
                        break
                    except Exception as exc:
                        temporary.unlink(missing_ok=True)
                        status = getattr(exc, 'status_code', None)
                        if isinstance(exc, InterruptedError) or status in {400, 401, 403, 410} or attempt == 2:
                            raise
                        time.sleep(.25 * 2 ** attempt)
            else:
                upstream, content = download_content(endpoint, key, download, expected=source.get('expected_bytes'), cancelled=cancelled)
                info = {'sha256': hashlib.sha256(content).hexdigest(), 'size_bytes': len(content),
                        'content_type': upstream.headers.get('content-type')}
                with temporary.open('wb') as output:
                    output.write(content)
                    output.flush()
                    os.fsync(output.fileno())
            downloaded = True
            digest = info['sha256']
            if source.get('expected_sha256') and digest != source['expected_sha256']:
                raise ValueError('Downloaded bytes do not match the verified sandbox export SHA-256')
            prior = next((f for f in existing if f.get('source_endpoint_id') == endpoint.id
                          and f.get('source_container_id') == key[0] and f.get('source_file_id') == key[1]
                          and f.get('sha256') == digest and local_file(directory, f, verify=True)), None)
            if prior:
                prior['sandbox_path'] = source.get('sandbox_path') or prior.get('sandbox_path')
                if database and prior.get('sandbox_path'):
                    database.set_generated_file_path(prior['id'], prior['sandbox_path'])
                temporary.unlink(missing_ok=True)
                records.append(prior)
                continue
            temporary.replace(destination)
            record = {'id': retained_id, 'original_name': filename, 'stored_name': stored_name,
                      'content_type': mimetypes.guess_type(filename)[0] or info.get('content_type') or 'application/octet-stream',
                      'size_bytes': info['size_bytes'], 'sha256': digest, 'sandbox_path': source.get('sandbox_path'),
                      'source_endpoint_id': endpoint.id, 'source_container_id': key[0], 'source_file_id': key[1],
                      'provider_files': {}, 'created_at': time.time()}
            if database and owner_id:
                database.stage_generated_file(conversation_id, owner_id, record)
                record['message_id'] = owner_id
            records.append(record)
        except Exception as exc:
            if temporary:
                temporary.unlink(missing_ok=True)
            if destination:
                destination.unlink(missing_ok=True)
            if file_reads.stopped() or (cancelled and cancelled()):
                break
            # An unavailable provider does not invalidate an intact saved copy
            # with the exact same source ID. Never substitute a different path's ID.
            cached = cached_source() if not downloaded else None
            if cached:
                cached['sandbox_path'] = source.get('sandbox_path') or cached.get('sandbox_path')
                if database and cached.get('sandbox_path'):
                    database.set_generated_file_path(cached['id'], cached['sandbox_path'])
                records.append(cached)
                continue
            log.warning('Could not retain file %s: %s', source.get('filename'), type(exc).__name__)
            if errors is not None:
                errors.append({'filename': source.get('sandbox_path') or source.get('filename'),
                               'error': type(exc).__name__, 'operation': 'download file',
                               'http_status': getattr(exc, 'status_code', None)})
        finally:
            lock.release()
    return records
