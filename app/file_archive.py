"""Restartable file saving that outlives the model response, using GET requests."""
import logging
import json
import threading
import time
import uuid

from . import artifacts, file_exports, file_reads
from .diagnostics import error_details


log = logging.getLogger(__name__)


class FileArchiver:
    def __init__(self, database, directory, endpoint_for, make_client, download, metadata_for,
                 shutdown, *, retry_seconds=5, idle_seconds=600):
        self.db = database
        self.directory = directory
        self.endpoint_for = endpoint_for
        self.make_client = make_client
        self.download = download
        self.metadata_for = metadata_for
        self.shutdown = shutdown
        self.retry_seconds = retry_seconds
        self.idle_seconds = idle_seconds
        self._lock = threading.Lock()
        self._active = set()
        self._slots = threading.BoundedSemaphore(2)

    def restore(self):
        for message_id in self.db.pending_file_capture_messages():
            self.start(message_id)

    def start(self, message_id):
        with self._lock:
            if message_id in self._active or self.shutdown.is_set():
                return
            self._active.add(message_id)
        threading.Thread(target=self._run, args=(message_id,), daemon=True,
                         name='file-archive-' + message_id[:8]).start()

    def _run(self, message_id):
        acquired = False
        try:
            while not self.shutdown.is_set():
                if self._slots.acquire(timeout=.2):
                    acquired = True
                    break
            if not acquired:
                return
            with file_reads.read_budget(None, cancelled=self.shutdown.is_set):
                self._save(message_id)
        except KeyError:
            pass  # The user deleted the message or its conversation.
        except InterruptedError:
            pass  # State and source IDs are already on disk for restart.
        except Exception as exc:
            log.warning('Background file saving interrupted: %s', type(exc).__name__)
            try:
                self.db.update_file_capture(message_id, {'status': 'unavailable', 'last_error': error_details(exc)})
            except KeyError:
                pass
        finally:
            if acquired:
                self._slots.release()
            with self._lock:
                self._active.discard(message_id)

    def _save(self, message_id):
        message = self.db.get_message(message_id)
        chat = message['conversation_id']
        state = message['metadata']['file_capture']
        endpoint = self.endpoint_for(state['endpoint_id'])
        containers = set(state.get('containers', []))
        paths = set(state.get('paths', []))
        pending_exports = state.get('exports', [])
        verified_exports = file_exports.verified_by_path(pending_exports)
        cutoff = message['created_at']
        # A container_file_citation is an exact downloadable identity even when
        # Azure only supplies filename/container_id/file_id and no /mnt/data path.
        # Keep those citations as requested outputs instead of filtering them out
        # merely because ``paths`` is empty.
        sources = {}
        cited = set()
        for source in state.get('citations', []):
            key = (source.get('container_id') or '', source.get('file_id'))
            if key[1]:
                sources[key] = source
                cited.add(key)
        for owner in (state.get('source_owner_id'), message_id):
            if owner:
                for row in self.db.file_sources(chat, owner_id=owner):
                    if row['endpoint_id'] != endpoint.id:
                        continue
                    source = row['source']
                    key = (source.get('container_id') or '', source.get('file_id'))
                    if not key[1]:
                        continue
                    # Listing-derived sources carry ``origin`` and remain scoped
                    # to explicit linked paths. Pathless sources without origin
                    # are persisted annotation/file-path references.
                    if source.get('sandbox_path') in paths or key in cited or source.get('origin') is None:
                        sources[key] = merge_source(sources.get(key), source)
                        if source.get('origin') is None:
                            cited.add(key)
        last_progress = state.get('last_saved_at') or state.get('last_progress_at') or state.get('started_at') or time.time()
        attempts = state.get('attempts', 0)
        stalled_attempts = state.get('stalled_attempts', 0)
        progress_write = 0
        verified = {tuple(key) for key in state.get('verified_sources', [])}
        verified_ids = {key[:2] for key in verified}
        saved, local_records = {}, {}
        # Rebuild once on restart, then reuse verified copies across retry passes.
        # Old versions remain available even if a provider file changes size.
        attached = {f['id']: f for f in message['metadata'].get('generated_files', [])}
        owners = {message_id, state.get('source_owner_id')}
        for record in self.db.list_generated_files_through(chat, message_id):
            key = (record.get('source_container_id'), record.get('source_file_id'))
            if record.get('source_endpoint_id') != endpoint.id:
                continue
            if record['id'] not in attached and record.get('message_id') not in owners and key not in sources:
                continue
            record_path = record.get('sandbox_path') or attached.get(record['id'], {}).get('sandbox_path')
            if record_path not in paths and key not in cited:
                # Retained rows from older broad captures remain on disk for
                # safety, but they are not part of this answer's requested
                # download set and must not be reattached or counted here.
                continue
            if not record.get('sandbox_path'):
                record['sandbox_path'] = record_path
            if not artifacts.local_file(self.directory, record, verify=True):
                continue
            local_records[record['id']] = record
            if key not in sources and key[0] is not None and key[1]:
                sources[key] = {'container_id': key[0], 'file_id': key[1],
                    'filename': record['original_name'], 'sandbox_path': record.get('sandbox_path')}
            if key in sources and matches(record, sources[key]):
                saved[key] = record

        def resolved_paths():
            return ({row.get('sandbox_path') for key, row in saved.items() if matches(row, sources[key])}
                    | {row.get('sandbox_path') for row in local_records.values() if not row.get('source_file_id')})

        def counts():
            resolved = resolved_paths()
            unresolved = paths - resolved
            verified_resolved = resolved & verified_exports.keys()
            pending = sum(not matches(saved.get(key), source) and source.get('sandbox_path') not in verified_resolved
                          for key, source in sources.items())
            cited_only = {key for key in cited if sources.get(key, {}).get('sandbox_path') not in paths}
            saved_cited_only = sum(matches(saved.get(key), sources[key]) for key in cited_only if key in sources)
            return {'saved_count': len(local_records), 'source_count': len(sources),
                    'pending_count': pending, 'requested_count': len(paths) + len(cited_only),
                    'saved_requested_count': len(paths) - len(unresolved) + saved_cited_only,
                    'unresolved_count': len(unresolved)}

        def attach(record, source):
            download = self.metadata_for(chat, record)
            identity = (source['container_id'], source['file_id'])
            download['kind'] = 'output' if record.get('sandbox_path') in paths or identity in cited else 'workspace'
            download['source_reference_id'] = str(uuid.uuid5(uuid.NAMESPACE_URL,
                json.dumps([endpoint.id, source['container_id'], source['file_id']])))
            if attached.get(record['id']) != download:
                self.db.attach_recovered_file(chat, message_id, record, download)
                attached[record['id']] = download

        def on_bytes(source, size):
            nonlocal progress_write
            now = time.time()
            if now - progress_write >= 1:
                progress_write = now
                self.db.update_file_capture(message_id, {'status': 'saving', 'phase': 'downloading',
                    'current_bytes': size, 'current_size': source.get('expected_bytes'),
                    'last_progress_at': now})

        def save_source(source, errors):
            nonlocal last_progress
            if self.shutdown.is_set():
                return
            export = verified_exports.get(source.get('sandbox_path'))
            if export:
                source.update(expected_bytes=export['expected_bytes'], expected_sha256=export['expected_sha256'])
            identity = (source['container_id'], source['file_id'])
            key = (source['container_id'], source['file_id'], source.get('expected_bytes'))
            record = saved.get(identity)
            if identity in verified_ids and matches(record, source):
                if source.get('sandbox_path') and not record.get('sandbox_path'):
                    record['sandbox_path'] = source['sandbox_path']
                    self.db.set_generated_file_path(record['id'], source['sandbox_path'])
                    last_progress = time.time()
                attach(record, source)
                return
            if key in attempted:
                return
            attempted.add(key)
            records = artifacts.retain_sources(endpoint, [source], self.directory, chat, self.download,
                database=self.db, owner_id=message_id, errors=errors, refresh=key not in verified,
                cancelled=self.shutdown.is_set, on_bytes=on_bytes)
            for record in records:
                saved[identity] = record
                attach(record, source)
                if record['id'] not in local_records:
                    last_progress = time.time()
                local_records[record['id']] = record
                verified.add(key)
                verified_ids.add(identity)
            self.db.update_file_capture(message_id, {**counts(), 'current_bytes': 0, 'current_size': None,
                'last_saved_at': last_progress, 'verified_sources': list(verified)})

        while not self.shutdown.is_set():
            previous_progress = last_progress
            attempts += 1
            self.db.update_file_capture(message_id, {**counts(), 'status': 'saving', 'phase': 'checking',
                'attempts': attempts, 'next_retry_at': None, 'current_bytes': 0, 'current_size': None})
            errors, listing_cache, attempted = [], {}, set()
            # A stored response can publish file annotations after it ends.
            try:
                with self.make_client(endpoint).with_options(timeout=file_reads.timeout(15), max_retries=0) as client:
                    if state.get('response_id'):
                        response = artifacts.raw(client.responses.retrieve(state['response_id']))
                        self.db.remember_response(chat, message_id, endpoint.id, response)
                        found_containers, citations, linked = artifacts.references(response)
                        containers.update(found_containers)
                        paths.update(linked)
                        for source in citations:
                            key = (source['container_id'], source['file_id'])
                            sources[key] = merge_source(sources.get(key), source)
                            cited.add(key)
                    description_errors = []
                    for source in artifacts.describe_sources(client, list(sources.values()), paths, errors=description_errors):
                        sources[(source['container_id'], source['file_id'])] = source
                    errors.extend(details(exc, 'describe file') for exc in description_errors)
            except Exception as exc:
                if self.shutdown.is_set():
                    return
                errors.append(details(exc, 'retrieve response'))
            self.db.remember_file_sources(chat, message_id, endpoint.id, list(sources.values()))
            # Save known requested files before a potentially slow container
            # listing. Exact citations do not require a successful listing.
            for source in list(sources.values()):
                key = (source['container_id'], source['file_id'])
                if source.get('sandbox_path') in paths or key in cited:
                    save_source(source, errors)
            missing = paths - resolved_paths()
            if missing:
                try:
                    with self.make_client(endpoint).with_options(timeout=file_reads.timeout(15), max_retries=0) as client:
                        exports_by_response = {}
                        for key in ('publication_response_id', 'response_id'):
                            for export in pending_exports:
                                rid = export.get(key)
                                if rid and export.get('sandbox_path') in missing:
                                    exports_by_response.setdefault(rid, []).append(export)
                        for rid, exports in exports_by_response.items():
                            if not any(export.get('sandbox_path') in missing for export in exports):
                                continue
                            try:
                                file_reads.check()
                                response = artifacts.raw(client.responses.retrieve(rid))
                            except Exception as exc:
                                errors.append(details(exc, 'retrieve export response'))
                                continue
                            if file_exports.export_is_blocked(response):
                                continue
                            published = file_exports.verified_by_path(
                                export for export in exports if export.get('publication_response_id') == rid)
                            for citation in artifacts.references(response)[1]:
                                source = file_exports.resolve_pending(citation, exports)
                                if not source and published:
                                    source = file_exports.verified_source(citation, published)
                                if not source or source['sandbox_path'] not in missing:
                                    continue
                                key = (source['container_id'], source['file_id'])
                                sources[key] = merge_source(sources.get(key), source)
                                save_source(sources[key], errors)
                                if matches(saved.get(key), sources[key]):
                                    missing.discard(source['sandbox_path'])
                        for cid in sorted(containers) if missing else []:
                            listing_errors = []
                            exports = [row for row in pending_exports
                                       if row.get('container_id') == cid and row.get('sandbox_path') in missing]
                            # Always restrict discovery to paths linked in the
                            # assistant output. A container is not a download
                            # manifest, and its other files remain untouched.
                            listed = artifacts.list_sources(client, [cid], None if exports else missing,
                                                            errors=listing_errors, include_inputs=True)
                            scoped = []
                            for source in listed:
                                alias = file_exports.resolve_pending(source, exports)
                                if alias:
                                    source = alias
                                created = source.get('created_at')
                                if not alias and isinstance(created, (int, float)) and created > cutoff:
                                    continue
                                if source.get('sandbox_path') not in paths:
                                    continue
                                scoped.append(source)
                                key = (source['container_id'], source['file_id'])
                                sources[key] = merge_source(sources.get(key), source)
                            listing_cache[cid] = (scoped, listing_errors)
                            errors.extend(details(exc, 'list container files') for exc in listing_errors)
                except Exception as exc:
                    errors.append(details(exc, 'list container files'))
            self.db.remember_file_sources(chat, message_id, endpoint.id, list(sources.values()))
            self.db.update_file_capture(message_id, {'containers': list(containers), 'paths': list(paths),
                'source_count': len(sources), 'last_error': errors[-1] if errors else None})
            for source in sorted(sources.values(), key=lambda s: s.get('sandbox_path') not in paths):
                key = (source['container_id'], source['file_id'])
                if source.get('sandbox_path') not in paths and key not in cited:
                    continue
                save_source(source, errors)
            unresolved = paths - resolved_paths()
            # History and input-item pages are immutable; recheck at intervals,
            # sharing listings across paths rather than repeating the same GETs.
            history_signature = json.dumps([sorted(unresolved), sorted(containers), sorted(sources)])
            check_history = (state.get('history_signature') != history_signature or
                time.time() - state.get('history_checked_at', 0) >= 60)
            unresolved_errors = {path: error for path, error in state.get('unresolved_errors', {}).items()
                                 if path in unresolved}
            for path in sorted(unresolved) if check_history else []:
                if self.shutdown.is_set():
                    return
                try:
                    with file_reads.read_budget(20):
                        source = artifacts.find_in_history(endpoint, state.get('response_ids', []), path,
                            containers, saved_sources=self.db.list_file_sources(chat, endpoint.id, message_id),
                            created_before=cutoff,
                            listing_cache=listing_cache,
                            load_response=lambda rid: self.db.get_saved_response(chat, endpoint.id, rid),
                            save_response=lambda raw: self.db.remember_response(chat, message_id, endpoint.id, raw))
                    key = (source['container_id'], source['file_id'])
                    sources[key] = merge_source(sources.get(key), source)
                    save_source(sources[key], errors)
                    unresolved_errors.pop(path, None)
                except Exception as exc:
                    error = details(exc, 'find linked file')
                    unresolved_errors[path] = error
                    errors.append(error)
            if check_history:
                state.update(history_signature=history_signature, history_checked_at=time.time())
            state['unresolved_errors'] = unresolved_errors
            last_error = errors[-1] if errors else next(iter(unresolved_errors.values()), None)
            progress = counts()
            self.db.update_file_capture(message_id, {**progress,
                'last_saved_at': last_progress, 'unresolved_errors': unresolved_errors,
                'history_signature': state.get('history_signature'),
                'history_checked_at': state.get('history_checked_at', 0)})
            complete = not progress['unresolved_count'] and not progress['pending_count'] and (sources or not errors)
            if complete:
                self.db.finish_file_capture(message_id)
                self.db.update_file_capture(message_id, {**progress, 'status': 'completed', 'phase': 'completed',
                    'completed_at': time.time(), 'current_bytes': 0, 'current_size': None,
                    'next_retry_at': None, 'last_error': None})
                return
            remaining = self.idle_seconds - (time.time() - last_progress)
            if remaining <= 0:
                self.db.update_file_capture(message_id, {'status': 'unavailable', 'phase': 'stopped',
                    'completed_at': time.time(), 'next_retry_at': None, 'current_bytes': 0,
                    'last_error': last_error})
                return
            stalled_attempts = 0 if last_progress > previous_progress else stalled_attempts + 1
            delay = min(60, self.retry_seconds * 2 ** min(max(stalled_attempts - 1, 0), 4), remaining)
            self.db.update_file_capture(message_id, {'status': 'retrying', 'phase': 'waiting',
                'stalled_attempts': stalled_attempts, 'next_retry_at': time.time() + delay,
                'last_error': last_error})
            if self.shutdown.wait(delay):
                return


def matches(record, source):
    return bool(record and (source.get('expected_bytes') is None or
                            record['size_bytes'] == source['expected_bytes'])
                and (not source.get('expected_sha256') or record.get('sha256') == source['expected_sha256']))


def merge_source(previous, source):
    return {**(previous or {}), **{key: value for key, value in source.items() if value is not None}}


def details(error, operation):
    return {**error_details(error), 'operation': operation}
