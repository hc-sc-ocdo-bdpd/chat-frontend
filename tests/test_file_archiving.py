"""Durable downloads with the real SDK and a simulated provider."""
import hashlib
from collections import Counter
import threading
import time
import zipfile

import httpx

from app import artifacts, file_reads, provider
from app.db import Database
from app.file_archive import FileArchiver
from test_file_capture_recovery import answer, citation, connect, result
from test_response_recovery import app_client


def setup_archive(main, client, handler, monkeypatch, *, idle=2, paths=('/mnt/data/result.zip',)):
    connect(monkeypatch, main, handler)
    chat = client.post('/api/conversations', json={}).json()['id']
    message = main.db.add_message(chat, 'assistant', '[Download](sandbox:/mnt/data/result.zip)', {
        'response_id': 'resp', 'endpoint_id': 'azure-openai',
        'file_capture': {'status': 'pending', 'endpoint_id': 'azure-openai', 'response_id': 'resp',
                         'response_ids': ['resp'], 'containers': [], 'paths': list(paths)},
        'file_errors': [{'filename': '/mnt/data/result.zip', 'error': 'FileNotFoundError'}]})
    stop = threading.Event()
    worker = FileArchiver(main.db, main.GENERATED_DIR, main.config.endpoints.__getitem__,
        main.make_client, provider.download_generated_file, main.generated_file_metadata, stop,
        retry_seconds=.01, idle_seconds=idle)
    return chat, message, worker, stop


def wait_until(check, seconds=5):
    deadline = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < deadline, 'Timed out waiting for file saving'
        time.sleep(.01)


def test_completed_response_discovers_late_file_path_and_updates_download(app_client, monkeypatch):
    main, client = app_client
    requests = []
    gets = 0
    def handler(req):
        nonlocal gets
        requests.append((req.method, req.url.path))
        assert req.method == 'GET'
        if req.url.path.endswith('/responses/resp'):
            gets += 1
            annotations = [{'type': 'file_path', 'file_id': 'file-late', 'index': 0}] if gets >= 3 else []
            return httpx.Response(200, json=result(answer(annotations=annotations)))
        if req.url.path.endswith('/files/file-late/content'):
            return httpx.Response(200, content=b'late bytes')
        return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
    chat, message, worker, _ = setup_archive(main, client, handler, monkeypatch)
    worker._run(message['id'])
    metadata = main.db.get_message(message['id'])['metadata']
    assert metadata['file_capture']['status'] == 'completed'
    assert metadata['file_errors'] == []
    download = metadata['generated_files'][0]
    assert download['filename'] == 'result.zip'
    assert download['sandbox_path'] == '/mnt/data/result.zip'
    assert client.get(download['url']).content == b'late bytes'
    assert gets == 3
    assert not main.db.pending_file_capture_messages()
    other = client.post('/api/conversations', json={}).json()['id']
    assert client.get(f'/api/conversations/{other}/messages/{message["id"]}/files').status_code == 404


def test_large_zip_streamed_to_disk_and_survives_provider_expiry(app_client, monkeypatch, tmp_path):
    main, client = app_client
    archive = tmp_path / 'large.zip'
    block = b'x' * 1024 * 1024
    with zipfile.ZipFile(archive, 'w', compression=zipfile.ZIP_STORED) as z:
        with z.open('research/data.bin', 'w') as entry:
            for _ in range(100):
                entry.write(block)
    size = archive.stat().st_size
    chunks = []
    class Body(httpx.SyncByteStream):
        def __iter__(self):
            with archive.open('rb') as handle:
                for piece in iter(lambda: handle.read(1024 * 1024), b''):
                    chunks.append(len(piece))
                    yield piece
    def handler(req):
        assert req.method == 'GET'
        if req.url.path.endswith('/responses/resp'):
            return httpx.Response(200, json=result(answer(annotations=[citation()])))
        if req.url.path.endswith('/files'):
            return httpx.Response(200, json={'object': 'list', 'has_more': False, 'data': [
                {'id': 'file', 'path': '/mnt/data/result.zip', 'bytes': size}]})
        return httpx.Response(200, stream=Body())
    chat, message, worker, _ = setup_archive(main, client, handler, monkeypatch)
    # A progressing download does not use the terminal response's short budget.
    budgets = []
    real_budget = file_reads.read_budget
    def budget(seconds, **kwargs):
        budgets.append(seconds)
        return real_budget(seconds, **kwargs)
    monkeypatch.setattr(file_reads, 'read_budget', budget)
    worker._run(message['id'])
    state = main.db.get_message(message['id'])['metadata']
    assert state['file_capture']['status'] == 'completed'
    assert budgets[0] is None and len(chunks) > 100 and sum(chunks) == size
    record = main.db.list_generated_files(chat)[0]
    local = main.GENERATED_DIR / record['stored_name']
    with zipfile.ZipFile(local) as z:
        assert z.testzip() is None and z.getinfo('research/data.bin').file_size == 100 * 1024 * 1024
    with archive.open('rb') as handle:
        assert record['sha256'] == hashlib.file_digest(handle, 'sha256').hexdigest()
    main.db = Database(main.DATA_DIR / 'app.db')
    monkeypatch.setattr(main, 'download_generated_file', lambda *_: (_ for _ in ()).throw(AssertionError('Offline copy')))
    response = main.retained_generated_file(chat, record['id'])
    assert response.path == local


def test_interrupted_download_is_restarted_from_persisted_sources(app_client, monkeypatch):
    main, client = app_client
    chunks = []
    stop = threading.Event()
    class Body(httpx.SyncByteStream):
        def __iter__(self):
            yield b'first'
            stop.set()
            yield b'second'
        def close(self):
            chunks.append('closed')
    interrupted = True
    def handler(req):
        if req.url.path.endswith('/responses/resp'):
            return httpx.Response(200, json=result(answer(annotations=[citation()])))
        if req.url.path.endswith('/files'):
            return httpx.Response(200, json={'object': 'list', 'has_more': False, 'data': []})
        return httpx.Response(200, stream=Body()) if interrupted else httpx.Response(200, content=b'firstsecond')
    chat, message, worker, _ = setup_archive(main, client, handler, monkeypatch)
    worker.shutdown = stop
    worker._run(message['id'])
    assert chunks == ['closed'] and not main.db.list_generated_files(chat)
    assert not list(main.GENERATED_DIR.rglob('*.part'))
    assert main.db.pending_file_capture_messages() == [message['id']]
    interrupted = False
    database = Database(main.DATA_DIR / 'app.db')
    resumed = FileArchiver(database, main.GENERATED_DIR, main.config.endpoints.__getitem__,
        main.make_client, provider.download_generated_file, main.generated_file_metadata,
        threading.Event(), retry_seconds=.01, idle_seconds=1)
    resumed.restore()
    wait_until(lambda: database.get_message(message['id'])['metadata']['file_capture']['status'] == 'completed')
    assert len(database.list_generated_files(chat)) == 1


def test_uncreated_file_stops_retrying_without_fabricating_a_download(app_client, monkeypatch):
    main, client = app_client
    def handler(req):
        assert req.method == 'GET'
        if req.url.path.endswith('/responses/resp'):
            return httpx.Response(200, json=result(answer()))
        return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
    chat, message, worker, _ = setup_archive(main, client, handler, monkeypatch, idle=.04)
    worker._run(message['id'])
    state = main.db.get_message(message['id'])['metadata']
    assert state['file_capture']['status'] == 'unavailable'
    assert not main.db.list_generated_files(chat)
    assert not state.get('generated_files')


def test_opening_existing_broken_message_queues_recovery_once(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    message = main.db.add_message(chat, 'assistant', '[Download](sandbox:/mnt/data/result.zip)',
        {'response_id': 'resp', 'endpoint_id': 'azure-openai'})
    queued = []
    monkeypatch.setattr(main, 'start_file_archive', lambda message: queued.append(message['id']))
    first = client.get(f'/api/conversations/{chat}').json()
    assert first['messages'][0]['metadata']['file_capture']['status'] == 'pending'
    client.get(f'/api/conversations/{chat}')
    assert queued == [message['id']]


def test_repeated_finalization_preserves_downloads_saved_by_background_worker(app_client):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    message = main.db.add_message(chat, 'assistant', 'Answer', {'generated_files': [{'id': 'saved'}],
        'file_capture': {'status': 'completed'}})
    again = main.db.add_message(chat, 'assistant', 'Answer', {'generated_files': [],
        'file_capture': {'status': 'pending'}}, message_id=message['id'])
    assert again['metadata']['generated_files'] == [{'id': 'saved'}]
    assert again['metadata']['file_capture']['status'] == 'completed'


def test_multiple_file_path_annotations_use_provider_filenames(app_client, monkeypatch):
    main, client = app_client
    text = '[ZIP](sandbox:/mnt/data/result.zip) [CSV](sandbox:/mnt/data/notes.csv)'
    def handler(req):
        assert req.method == 'GET'
        if req.url.path.endswith('/responses/resp'):
            return httpx.Response(200, json=result({'id': 'msg', 'type': 'message', 'content': [{
                'type': 'output_text', 'text': text, 'annotations': [
                    {'type': 'file_path', 'file_id': 'file-one', 'index': 0},
                    {'type': 'file_path', 'file_id': 'file-two', 'index': 50}]}]}))
        if req.url.path.endswith('/content'):
            return httpx.Response(200, content=b'12')
        if '/files/' in req.url.path:
            return httpx.Response(200, json={'id': req.url.path.rsplit('/', 1)[-1], 'bytes': 2,
                'filename': 'result.zip' if req.url.path.endswith('file-one') else 'notes.csv',
                'object': 'file', 'created_at': 1, 'purpose': 'assistants', 'status': 'processed'})
        return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
    chat, message, worker, _ = setup_archive(main, client, handler, monkeypatch,
        paths=('/mnt/data/result.zip', '/mnt/data/notes.csv'))
    worker._run(message['id'])
    saved = main.db.get_message(message['id'])['metadata']
    assert saved['file_capture']['status'] == 'completed'
    assert {file['sandbox_path'] for file in saved['generated_files']} == {
        '/mnt/data/result.zip', '/mnt/data/notes.csv'}
    assert {file['filename'] for file in saved['generated_files']} == {'result.zip', 'notes.csv'}


def test_file_diagnostics_omit_private_paths_and_error_messages(app_client):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Private request')['id']
    job = main.db.create_generation_job(chat, owner)
    message = main.db.add_message(chat, 'assistant', 'PRIVATE', {'file_capture': {
        'status': 'retrying', 'paths': ['/mnt/data/PRIVATE.zip'], 'citations': ['PRIVATE'],
        'last_error': {'message': 'PRIVATE', 'type': 'NotFoundError', 'http_status': 404}},
        'file_errors': [{'filename': 'PRIVATE.zip', 'operation': 'download file', 'http_status': 404}]})
    main.db.update_generation_job(job['id'], assistant_message_id=message['id'], status='completed')
    diagnostic = client.get(f'/api/generations/{job["id"]}/diagnostics')
    assert 'PRIVATE' not in diagnostic.text
    assert diagnostic.json()['file_capture']['last_error']['http_status'] == 404


def test_text_only_response_does_not_start_file_network_work(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Text only')['id']
    def unexpected(*_):
        raise AssertionError('A text-only response must not initialize file access')
    monkeypatch.setattr(main, 'make_client', unexpected)
    errors = []
    main.capture_code_files(main.config.endpoints['azure-openai'],
        {'output': [{'type': 'message', 'content': [{'type': 'output_text', 'text': 'Answer'}]}]},
        chat, owner, errors)
    assert errors == []


def test_many_saved_files_have_cumulative_progress_and_shared_missing_link_checks(app_client, monkeypatch):
    main, client = app_client
    calls = Counter()
    linked = [f'/mnt/data/result-{i}.txt' for i in range(135)]
    paths = linked + ['/mnt/data/source.zip', '/mnt/data/report.html', '/mnt/data/evidence.zip']
    def handler(req):
        assert req.method == 'GET'
        calls[req.url.path] += 1
        if req.url.path.endswith('/responses/resp'):
            return httpx.Response(200, json=result({'type': 'code_interpreter_call', 'id': 'ci',
                'container_id': 'cntr', 'status': 'completed', 'code': '', 'outputs': []}))
        if req.url.path.endswith('/containers/cntr/files'):
            # Real SDK pagination, including a second page of saved workspace files.
            start = 100 if req.url.params.get('after') else 0
            data = [{'id': f'file-{i}', 'path': linked[i], 'bytes': 1,
                     'source': 'assistant', 'created_at': 1} for i in range(start, min(start + 100, 135))]
            return httpx.Response(200, json={'object': 'list', 'data': data, 'has_more': start == 0,
                'first_id': data[0]['id'], 'last_id': data[-1]['id']})
        if req.url.path.endswith('/content'):
            return httpx.Response(200, content=b'x')
        return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
    chat, message, worker, _ = setup_archive(main, client, handler, monkeypatch, idle=.15, paths=paths)
    # Simulate a legacy in-progress message created by the old broad capture
    # behavior. The worker must still restrict itself to linked paths.
    main.db.update_file_capture(message['id'], {'capture_workspace': True})
    progress = []
    update = main.db.update_file_capture
    def capture(mid, changes):
        if 'saved_count' in changes:
            progress.append(changes['saved_count'])
        return update(mid, changes)
    monkeypatch.setattr(main.db, 'update_file_capture', capture)
    worker._run(message['id'])
    state = main.db.get_message(message['id'])['metadata']['file_capture']
    assert progress == sorted(progress) and progress[-1] == 135
    assert state['saved_count'] == state['source_count'] == 135
    assert state['requested_count'] == 138 and state['unresolved_count'] == 3
    assert state['saved_requested_count'] == 135 and state['pending_count'] == 0
    assert state['status'] == 'unavailable' and state['attempts'] > 1
    assert state['current_bytes'] == 0 and state['next_retry_at'] is None
    assert {count for path, count in calls.items() if path.endswith('/content')} == {1}
    assert calls['/openai/v1/containers/cntr/files'] >= state['attempts'] * 2
    assert calls['/openai/v1/responses/resp/input_items'] == 1
    assert {e['operation'] for e in state['unresolved_errors'].values()} == {'find linked file'}

    # An app restart verifies each local copy once without restarting the idle
    # timer, resetting the count, or downloading the same bytes again.
    checks = Counter()
    real_local = artifacts.local_file
    def local(directory, record, **kwargs):
        if kwargs.get('verify'):
            checks[record['id']] += 1
        return real_local(directory, record, **kwargs)
    monkeypatch.setattr(artifacts, 'local_file', local)
    update(message['id'], {'status': 'pending'})
    worker._run(message['id'])
    resumed = main.db.get_message(message['id'])['metadata']['file_capture']
    assert resumed['attempts'] == state['attempts'] + 1
    assert resumed['status'] == 'unavailable' and resumed['saved_count'] == 135
    assert set(checks.values()) == {1} and len(checks) == 135
    assert {count for path, count in calls.items() if path.endswith('/content')} == {1}
    assert progress == sorted(progress)


def test_file_status_distinguishes_exact_paths_from_candidates_without_provider_requests(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    old = main.db.add_message(chat, 'assistant', 'Earlier')
    linked = ['/mnt/data/report.html', '/mnt/data/source.zip', '/mnt/data/evidence.zip']
    message = main.db.add_message(chat, 'assistant', ' '.join(f'[file](sandbox:{path})' for path in linked),
        {'endpoint_id': 'azure-openai', 'file_capture': {'status': 'unavailable', 'paths': linked}})
    endpoint = main.config.endpoints['azure-openai']
    for owner, path, fid in [(message['id'], linked[0], 'report'),
                             (message['id'], '/mnt/data/another/source.zip', 'other'),
                             (old['id'], '/mnt/data/source.zip', 'older')]:
        source = {'container_id': 'cntr', 'file_id': fid, 'filename': path.rsplit('/', 1)[-1], 'sandbox_path': path}
        row = artifacts.retain_sources(endpoint, [source], main.GENERATED_DIR, chat,
            lambda *_: httpx.Response(200, content=b'123'), database=main.db, owner_id=owner)[0]
        main.db.attach_recovered_file(chat, owner, row, main.generated_file_metadata(chat, row))
    # A different chat with the missing filename must never appear as a candidate.
    other_chat = client.post('/api/conversations', json={}).json()['id']
    other = main.db.add_message(other_chat, 'assistant', 'Private')
    artifacts.retain_sources(endpoint, [{'container_id': 'other', 'file_id': 'private',
        'filename': 'evidence.zip', 'sandbox_path': linked[2]}], main.GENERATED_DIR, other_chat,
        lambda *_: httpx.Response(200, content=b'private'), database=main.db, owner_id=other['id'])
    monkeypatch.setattr(main, 'make_client', lambda *_: (_ for _ in ()).throw(AssertionError('Local audit only')))
    response = client.get(f'/api/conversations/{chat}/messages/{message["id"]}/files/status')
    assert response.status_code == 200
    status = response.json()
    assert status['local_file_count'] == 2 and status['saved_requested_count'] == 1
    rows = {row['sandbox_path']: row for row in status['linked_files']}
    assert rows[linked[0]]['status'] == 'saved'
    assert client.get(rows[linked[0]]['download']['url']).content == b'123'
    assert rows[linked[1]]['status'] == 'unmatched' and rows[linked[1]]['download'] is None
    assert {c['scope'] for c in rows[linked[1]]['candidates']} == {'this_response', 'earlier_response'}
    assert rows[linked[2]]['status'] == 'unmatched' and rows[linked[2]]['candidates'] == []
    assert client.get(f'/api/conversations/{other_chat}/messages/{message["id"]}/files/status').status_code == 404


def test_clicking_missing_link_refreshes_terminal_response_for_late_citations(app_client, monkeypatch):
    main, client = app_client
    def handler(req):
        assert req.method == 'GET'
        if req.url.path.endswith('/responses/resp'):
            return httpx.Response(200, json=result(answer(annotations=[citation()])))
        if req.url.path.endswith('/content'):
            return httpx.Response(200, content=b'late')
        return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
    chat, message, _, _ = setup_archive(main, client, handler, monkeypatch)
    main.db.remember_response(chat, message['id'], 'azure-openai', result(answer()))
    response = client.post(f'/api/conversations/{chat}/messages/{message["id"]}/files/recover',
                           json={'sandbox_path': '/mnt/data/result.zip'})
    assert response.status_code == 200
    assert client.get(response.json()['url']).content == b'late'
