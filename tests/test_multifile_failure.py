import hashlib
import io
import json
import threading
import time
import zipfile

import httpx
import pytest

from app import artifacts, file_reads, provider
from app.diagnostics import error_details, response_details
from app.file_bundles import SourceFile
from app.file_capture import LiveFileCapture
from app.file_inputs import InputFileIndex, current_versions, select_inputs
from app.response_stream import ResumableResponseStream
from test_file_capture_recovery import connect, result
from test_artifact_recovery import sdk_client
from test_response_recovery import app_client, Client, response


def archive_bytes(entries):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as archive:
        for name, data in entries.items():
            archive.writestr(name, data)
    return buffer.getvalue()


def source(tmp_path, identity, name, data, kind='generated', **kwargs):
    path = tmp_path / (identity + '.' + name.rsplit('.', 1)[-1])
    path.write_bytes(data)
    row = dict(id=identity, original_name=name, size_bytes=len(data),
               sha256=hashlib.sha256(data).hexdigest(), **kwargs)
    return SourceFile(kind, row, path)


def test_multiple_zips_deduplicate_only_verified_unchanged_inputs(tmp_path):
    first = source(tmp_path, 'a', 'first.zip', archive_bytes({
        'folder/data.csv': b'original', '../never-extracted.txt': b'private'}), 'attachment')
    second = source(tmp_path, 'b', 'second.zip', archive_bytes({'other/script.py': b'pass'}), 'attachment')
    unchanged = source(tmp_path, 'c', 'data.csv', b'original')
    changed = source(tmp_path, 'd', 'data.csv', b'modified')  # Same length and name.
    script = source(tmp_path, 'e', 'script.py', b'pass')
    new = source(tmp_path, 'f', 'output.csv', b'original')
    copied_zip = source(tmp_path, 'g', 'first.zip', first.path.read_bytes())
    rows = select_inputs([first, second, unchanged, changed, script, new, copied_zip])
    assert [s.row['id'] for s in rows] == ['a', 'b', 'd', 'f']
    assert not (tmp_path.parent / 'never-extracted.txt').exists()
    # No containing archive in the request means its extracted files are needed.
    assert select_inputs([unchanged, changed, script, new]) == [unchanged, changed, script, new]


def test_archive_classification_budget_keeps_unverified_files(tmp_path):
    archive = source(tmp_path, 'archive', 'input.zip', archive_bytes({'big.txt': b'x' * 2048}), 'attachment')
    entry = source(tmp_path, 'file', 'big.txt', b'x' * 2048)
    assert not InputFileIndex([archive.path], max_bytes=10).matches(entry.row)
    assert not InputFileIndex([archive.path], seconds=0).matches(entry.row)
    archive.path.write_bytes(b'broken zip')
    assert select_inputs([archive, entry]) == [archive, entry]


def test_context_keeps_latest_version_without_merging_different_containers():
    def row(identity, cid, data):
        return dict(id=identity, source_endpoint_id='endpoint', source_container_id=cid,
                    sandbox_path='/mnt/data/data.csv', sha256=data)
    old, other, new = row('old', 'one', 'a'), row('other', 'two', 'b'), row('new', 'one', 'c')
    assert current_versions([old, other, new]) == [new, other]


def test_support_id_with_underscore_does_not_replace_http_id():
    error = dict(error=dict(code='server_error', message='Please include the request ID wfr_abc_123 in your message.'),
                 _request_id='http-request')
    details = error_details(error)
    assert details['support_request_id'] == 'wfr_abc_123'
    assert details['request_id'] == 'http-request'


def test_diagnostics_summarize_tools_without_code_or_file_content():
    details = response_details(result({'id': 'ci_1', 'type': 'code_interpreter_call', 'status': 'completed',
        'container_id': 'cntr', 'code': 'PRIVATE_SOURCE', 'outputs': ['PRIVATE_OUTPUT']},
        {'id': 'ci_2', 'type': 'code_interpreter_call', 'status': 'in_progress', 'container_id': 'cntr'},
        status='failed'))
    assert details['output_summary']['tool_call_count'] == 2
    assert details['output_summary']['container_count'] == 1
    assert details['output_summary']['last_tool']['status'] == 'in_progress'
    assert 'PRIVATE' not in json.dumps(details)


def test_terminal_timing_and_poll_totals_survive_trimming(monkeypatch):
    client = Client([], [response('in_progress', '')] * 130 + [response('failed', '')])
    stream = ResumableResponseStream.resume_existing(client, 'resp-1')
    stream.stream_attach_failures = 3
    monkeypatch.setattr(stream._stop, 'wait', lambda _: False)
    assert list(stream)[-1].type == 'response.failed'
    diagnostics = stream.diagnostics()
    assert diagnostics['request_counts']['retrieve'] == 131
    assert len(diagnostics['requests']) < 110
    assert diagnostics['provider_terminal_at'] >= diagnostics['responses'][0]['first_observed_at']
    assert len(client.creates) == 0


def test_stopping_live_capture_interrupts_current_batch_and_joins_worker():
    started = threading.Event()
    exited = threading.Event()
    def capture(_):
        started.set()
        try:
            while True:
                file_reads.check()
                time.sleep(.005)
        finally:
            exited.set()
    worker = LiveFileCapture(capture)
    worker.observe({'type': 'code_interpreter_call', 'container_id': 'cntr'})
    assert started.wait(1)
    begin = time.monotonic()
    worker.close(finish=False)
    assert time.monotonic() - begin < 1
    assert exited.is_set() and not worker._thread.is_alive()


def test_real_sdk_file_stream_stops_at_deadline_and_closes_connection(monkeypatch):
    chunks = []
    closed = threading.Event()
    class Body(httpx.SyncByteStream):
        def __iter__(self):
            for i in range(100):
                time.sleep(.005)
                chunks.append(i)
                yield b'block'
        def close(self):
            closed.set()
    monkeypatch.setattr(provider, 'make_client', lambda _: sdk_client(
        lambda req: httpx.Response(200, stream=Body())))
    with file_reads.read_budget(.02), pytest.raises(InterruptedError):
        provider.download_generated_file(None, 'cntr', 'file')
    assert closed.is_set() and len(chunks) < 20


def test_budget_preserves_all_discovered_sources_for_later_download(app_client):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Create files')['id']
    sources = [dict(container_id='cntr', file_id=f'file-{i}', filename=f'data-{i}.csv',
                    sandbox_path=f'/mnt/data/data-{i}.csv') for i in range(50)]
    def download(*_):
        time.sleep(.02)
        file_reads.check()
        return httpx.Response(200, content=b'value\n1\n')
    with file_reads.read_budget(.06):
        records = artifacts.retain_sources(main.config.endpoints['azure-openai'], sources,
            main.GENERATED_DIR, chat, download, database=main.db, owner_id=owner)
    assert len(records) < 5
    assert len(main.db.file_sources(chat, owner_id=owner)) == 50
    assert len(main.pending_file_sources(chat, owner)) == 50 - len(records)
    assert not list(main.GENERATED_DIR.rglob('*.part'))


def test_reference_download_is_conversation_scoped_and_persists_offline(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    other = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Create files')['id']
    main.db.remember_file_sources(chat, owner, 'azure-openai', [dict(container_id='cntr', file_id='file',
        filename='report.zip', sandbox_path='/mnt/data/report.zip')])
    pending = main.pending_file_sources(chat, owner)[0]
    expected = archive_bytes({'answer.txt': b'correct'})
    calls = []
    def download(*_):
        calls.append(1)
        return httpx.Response(200, content=expected)
    monkeypatch.setattr(main, 'download_generated_file', download)
    assert client.get(pending['url'].replace(chat, other)).status_code == 404
    unlinked = main.db.add_message(chat, 'assistant', 'Unrelated answer')
    assert client.get(pending['url'], params={'message_id': unlinked['id']}).status_code == 404
    assert not calls
    assert client.get(pending['url']).content == expected
    monkeypatch.setattr(main, 'download_generated_file', lambda *_: pytest.fail('No Azure reads expected'))
    assert client.get(pending['url']).content == expected
    assert len(calls) == 1 and main.pending_file_sources(chat, owner) == []


def test_pending_download_metadata_and_branch_retain_sources(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Make a report')['id']
    main.db.remember_file_sources(chat, owner, 'azure-openai', [dict(container_id='cntr', file_id='file',
        filename='report.zip', sandbox_path='/mnt/data/report.zip')])
    pending = main.pending_file_sources(chat, owner)
    answer = main.db.add_message(chat, 'assistant', 'Saved work', {'workspace_sources': pending})
    branch = client.post(f'/api/conversations/{chat}/branch/{answer["id"]}')
    assert branch.status_code == 200, branch.text
    branched = client.get(f'/api/conversations/{branch.json()["id"]}').json()
    copied = branched['messages'][-1]
    link = copied['metadata']['workspace_sources'][0]['url']
    assert branch.json()['id'] in link and chat not in link
    monkeypatch.setattr(main, 'download_generated_file', lambda *_: httpx.Response(200, content=b'archive'))
    result = client.get(link, params={'message_id': copied['id']})
    assert result.status_code == 200, result.text
    assert client.get(result.json()['url']).content == b'archive'
    assert main.db.get_message(copied['id'])['metadata']['workspace_sources'] == []
    assert main.db.get_message(answer['id'])['metadata']['workspace_sources'] == pending


def test_existing_diagnostics_can_summarize_saved_code_without_remote_calls(app_client):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Private request')['id']
    job = main.db.create_generation_job(chat, owner)
    main.db.update_generation_job(job['id'], status='failed', diagnostics={'response_id': 'resp',
        'endpoint_id': 'azure-openai', 'failure': {'message': 'Please include the request ID wfr_saved.'}})
    main.db.remember_response(chat, owner, 'azure-openai', result({'id': 'ci', 'type': 'code_interpreter_call',
        'code': 'PRIVATE_SOURCE', 'outputs': ['PRIVATE_OUTPUT'], 'status': 'completed', 'container_id': 'cntr'}))
    output = client.get(f'/api/generations/{job["id"]}/diagnostics')
    assert output.json()['saved_output_summary']['tool_call_count'] == 1
    assert output.json()['failure']['support_request_id'] == 'wfr_saved'
    assert 'PRIVATE' not in output.text


def test_provider_failure_with_many_files_finalizes_without_resubmitting(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    calls = []
    outputs = [{'id': 'ci', 'type': 'code_interpreter_call', 'status': 'completed',
                'container_id': 'cntr', 'code': 'pass', 'outputs': []}]
    def handler(req):
        calls.append((req.method, req.url.path))
        if req.url.path.endswith('/responses'):
            assert req.method == 'POST'
            failed = {**result(*outputs, status='failed'),
                'error': {'code': 'server_error', 'message': 'Please include the request ID wfr_test in your message.'}}
            events = [
                {'type': 'response.created', 'sequence_number': 0,
                 'response': result(rid='resp', status='in_progress')},
                {'type': 'response.failed', 'sequence_number': 1, 'response': failed},
            ]
            body = ''.join(f'data: {json.dumps(event)}\n\n' for event in events).encode()
            return httpx.Response(200, content=body, headers={'content-type': 'text/event-stream'})
        assert req.method == 'GET'
        if req.url.path.endswith('/files'):
            return httpx.Response(200, json={'object': 'list', 'has_more': False, 'data': [
                {'id': f'f-{i}', 'path': f'/mnt/data/input-{i}.txt', 'bytes': 4,
                 'source': 'assistant'} for i in range(50)]})
        time.sleep(.02)
        return httpx.Response(200, content=b'file')
    connect(monkeypatch, main, handler)
    real_budget = file_reads.read_budget
    monkeypatch.setattr(file_reads, 'read_budget', lambda seconds, **kwargs: real_budget(min(seconds, .1) if seconds is not None else None, **kwargs))
    start = client.post(f'/api/conversations/{chat}/messages/start',
        json={'content': 'Use my files', 'model_id': 'test-model', 'use_code_interpreter': True})
    job = main._generations[start.json()['generation']['id']]
    assert job.wait(3)
    diagnostic = client.get(f'/api/generations/{job.id}/diagnostics').json()
    assert diagnostic['app_status'] == 'failed'
    assert diagnostic['failure']['support_request_id'] == 'wfr_test'
    assert diagnostic['file_finalization_seconds'] < 2
    assert diagnostic['provider_terminal_at'] <= diagnostic['completed_at']
    assert len([r for r in calls if r[0] == 'POST']) == 1
    message = main.db.list_messages(chat)[-1]
    # The container held 50 files, but the failed answer did not link any of
    # them. A terminal failure must not turn every container member into a
    # download or a pending workspace link.
    assert message['metadata']['workspace_sources'] == []
    assert message['metadata']['generated_files'] == []
    assert not any(path.endswith('/content') for _, path in calls)
