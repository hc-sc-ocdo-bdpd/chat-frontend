"""Local, conversation-scoped evidence for requested download links."""
from pathlib import Path

from . import artifacts, file_exports


def snapshot(database, directory, message):
    chat = message['conversation_id']
    metadata = message.get('metadata', {})
    capture = metadata.get('file_capture') or {}
    paths = artifacts.linked_paths(message.get('content', '')) | set(capture.get('paths', []))
    verified_exports = file_exports.verified_by_path(capture.get('exports', []))
    endpoint = capture.get('endpoint_id') or metadata.get('endpoint_id')
    records = database.list_generated_files_through(chat, message['id'])
    available = {row['id']: row for row in records if artifacts.local_file(directory, row)}
    attached = {row['id']: row for row in metadata.get('generated_files', [])}
    owners = {message['id'], capture.get('source_owner_id')}
    current = [row for row in available.values() if row['id'] in attached or row.get('message_id') in owners]
    sources = [row['source'] for owner in owners if owner
               for row in database.file_sources(chat, owner_id=owner)
               if not endpoint or row['endpoint_id'] == endpoint]
    sources.extend(source for source in capture.get('citations', [])
                   if isinstance(source, dict) and source.get('file_id') and 'container_id' in source)
    if endpoint and metadata.get('response_id'):
        response = database.get_saved_response(chat, endpoint, metadata['response_id'])
        if response:
            sources.extend(artifacts.references(response)[1])

    def download(row):
        return {'id': row['id'], 'filename': row['original_name'],
                'sandbox_path': row.get('sandbox_path'), 'size_bytes': row['size_bytes'],
                'scope': 'this_response' if row in current else 'earlier_response',
                'url': f'/api/conversations/{chat}/generated-files/{row["id"]}/download'}

    linked = []
    for path in sorted(paths):
        exact = [row for row in current if row.get('sandbox_path') == path or
                 attached.get(row['id'], {}).get('sandbox_path') == path]
        chosen = artifacts.choose_local(exact)
        references = {(source['container_id'], source['file_id']) for source in sources
                      if source.get('sandbox_path') == path}
        candidates = [row for row in available.values() if row not in exact and
                      Path(row.get('sandbox_path') or row['original_name']).name == Path(path).name]
        error = capture.get('unresolved_errors', {}).get(path, {})
        status = ('saved' if chosen else 'ambiguous' if exact else
                  'download_pending' if references else
                  'verified_unpublished' if path in verified_exports else 'unmatched')
        linked.append({'sandbox_path': path, 'filename': Path(path).name, 'status': status,
                       'source_count': len(references),
                       'error_type': error.get('type'), 'http_status': error.get('http_status'),
                       'download': download(chosen) if chosen else None,
                       'candidates': [download(row) for row in exact + candidates] if not chosen else []})
    return {'local_file_count': len(current), 'requested_count': len(linked),
            'saved_requested_count': sum(row['status'] == 'saved' for row in linked),
            'linked_files': linked}


def redacted(snapshot):
    """Evidence counts suitable for diagnostics without filenames or contents."""
    return {**{key: snapshot[key] for key in ('local_file_count', 'requested_count', 'saved_requested_count')},
            'linked_files': [{key: row[key] for key in ('status', 'source_count', 'error_type', 'http_status')}
                             | {'candidate_count': len(row['candidates'])}
                             for row in snapshot['linked_files']]}
