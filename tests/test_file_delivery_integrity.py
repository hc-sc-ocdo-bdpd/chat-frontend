import hashlib
import io
import json
import random
import time
import zipfile
from contextlib import redirect_stdout
from types import SimpleNamespace

import httpx
import pytest
from openai import OpenAI

from app import artifacts, file_exports, file_reads, provider
from app.file_capture import ContainerKeepalive, LiveFileCapture
from app.response_stream import ResumableResponseStream
from test_file_archiving import setup_archive
from test_file_capture_recovery import answer, citation, connect, result
from test_nonbackground_file_export import ExportClient
from test_response_recovery import Client, Stream, app_client, event, response


def arguments(use_ci=True):
    return provider.build_response_arguments(
        model=SimpleNamespace(deployment='test-model'), input_payload='Create a ZIP',
        instructions='Use the supplied data', reasoning_effort='max', verbosity='high',
        max_output_tokens=128000, use_code_interpreter=use_ci, provider_file_ids=[],
        use_web_search=True, research_depth='thorough', web_allowed_domains=[],
        web_blocked_domains=[], previous_response_id=None, stream=True,
        container_id='cntr-live' if use_ci else None,
    )


def zip_bytes():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as archive:
        archive.writestr(zipfile.ZipInfo('result.txt', date_time=(2026, 1, 1, 0, 0, 0)), 'Verified output')
    return buffer.getvalue()


def unpublished_verified_export(path, *, blocked=False):
    payload = zip_bytes()
    export = {'sandbox_path': path, 'container_id': 'cntr-live',
              'export_path': '/mnt/data/chat-export-0123456789ab-pending.zip',
              'response_id': 'resp-export', 'expected_bytes': len(payload),
              'expected_sha256': hashlib.sha256(payload).hexdigest()}
    evidence = {'source': path, 'export': export['export_path'], 'status': 'verified',
                'bytes': export['expected_bytes'], 'sha256': export['expected_sha256']}
    raw = result({'type': 'code_interpreter_call', 'status': 'completed', 'container_id': 'cntr-live',
                  'outputs': [{'type': 'logs', 'logs': file_exports.MARKER + json.dumps(evidence)}]},
                 rid='resp-export')
    if blocked:
        raw['content_filters'] = [{'blocked': True}]
    return file_exports.FileExportError('Awaiting publication', raw, pending_export=export)


def test_file_response_uses_foreground_with_real_sdk_and_retains_download(tmp_path, monkeypatch):
    requests = []
    payload = zip_bytes()

    def handler(request):
        requests.append(request)
        if request.method == 'POST':
            body = json.loads(request.content)
            # Reproduce a provider that publishes files only for foreground
            # execution. Background completion text alone supplies no file ID.
            annotations = [] if body.get('background') else [{
                'type': 'container_file_citation', 'container_id': 'cntr-live',
                'file_id': 'cfile-final', 'filename': 'delivery.zip',
            }]
            raw = response(text='[Download](sandbox:/mnt/data/delivery.zip)').model_dump()
            raw['output'][0]['content'][0]['annotations'] = annotations
            wire = 'data: ' + json.dumps({
                'type': 'response.completed', 'sequence_number': 1, 'response': raw,
            }) + '\n\n'
            return httpx.Response(200, content=wire.encode(),
                                  headers={'content-type': 'text/event-stream'})
        assert request.url.path.endswith('/containers/cntr-live/files/cfile-final/content')
        return httpx.Response(200, content=payload, headers={'content-type': 'application/zip'})

    def client():
        return OpenAI(api_key='fake', base_url='https://example.test/openai/v1/',
                      http_client=httpx.Client(transport=httpx.MockTransport(handler)))

    monkeypatch.setenv('APP_DURABLE_START_MODE', 'always')
    monkeypatch.setattr(provider, 'make_client', lambda endpoint: client())
    stream = ResumableResponseStream(client(), arguments())
    final = list(stream)[-1].response
    sources = artifacts.references(final)[1]
    assert len(sources) == 1
    records = artifacts.retain_sources(SimpleNamespace(id='azure-openai'), sources,
                                       tmp_path, 'chat', provider.download_generated_file)
    assert len(records) == 1
    assert artifacts.local_file(tmp_path, records[0], verify=True).read_bytes() == payload
    posted = json.loads(requests[0].content)
    assert posted['stream'] is True and posted['store'] is True
    assert posted['background'] is False
    assert stream.diagnostics()['file_execution_mode'] == 'foreground'
    stream.dispose()


def test_text_and_web_research_keep_background_recovery():
    assert arguments(use_ci=False)['background'] is True


def test_foreground_disconnect_polls_same_response_without_another_post(monkeypatch):
    client = Client([Stream([
        event('response.created', 0, response=response('in_progress', '')),
        httpx.ReadError('connection lost'),
    ])], [response('in_progress', ''), response(text='Recovered')])
    stream = ResumableResponseStream(client, arguments())
    monkeypatch.setattr(stream._stop, 'wait', lambda seconds: False)
    assert list(stream)[-1].response.output_text == 'Recovered'
    assert len(client.creates) == 1
    assert len(client.gets) == 2
    assert all(not request.get('stream') for request in client.gets)
    assert client.cancels == []


def test_token_continuation_exposes_terminal_files_and_keeps_current_container(monkeypatch):
    checkpoint = response('incomplete', '[Checkpoint](sandbox:/mnt/data/checkpoint.zip)',
                          reason='max_output_tokens')
    ci = {'id': 'ci-current', 'type': 'code_interpreter_call',
          'container_id': 'cntr-current', 'status': 'completed', 'outputs': []}
    args = arguments()
    args['tools'][0]['container'] = 'cntr-current'
    client = Client([Stream([
        event('response.output_item.done', 1, item=ci),
        event('response.incomplete', 2, response=checkpoint),
    ]), Stream([event('response.completed', 1, response=response(rid='resp-2'))])])
    stream = ResumableResponseStream(client, args)
    stream.base_arguments['tools'] = [{'type': 'code_interpreter', 'container': 'cntr-stale'}]
    assert next(stream).type == 'response.output_item.done'
    boundary = next(stream)
    assert boundary.response is checkpoint
    assert artifacts.references(boundary.response)[2] == {'/mnt/data/checkpoint.zip'}
    list(stream)
    assert client.creates[1]['tools'][0]['container'] == 'cntr-current'
    assert client.creates[1]['background'] is False


def test_container_keepalive_covers_reasoning_gaps_without_busy_polling(monkeypatch):
    now = [0]
    monkeypatch.setattr('app.file_capture.time.monotonic', lambda: now[0])
    touched = []
    heartbeat = ContainerKeepalive(touched.append, interval=60)
    heartbeat(['cntr-live'])
    for second in (5, 30, 59):
        now[0] = second
        heartbeat(['cntr-live'])
    assert touched == []
    for second in (60, 120, 180, 1201):
        now[0] = second
        heartbeat(['cntr-live'])
    assert touched == ['cntr-live'] * 4


def test_live_worker_keeps_container_alive_without_any_download_links():
    from threading import Event
    touched = Event()
    capture = LiveFileCapture(lambda snapshot: None, interval=.005,
                              heartbeat=lambda containers: touched.set() if containers else None)
    try:
        capture.observe({'type': 'code_interpreter_call', 'container_id': 'cntr-live'})
        assert touched.wait(1)
    finally:
        capture.close(finish=False)


def test_export_code_copies_exact_bytes_and_emits_checkable_tool_evidence(tmp_path, capsys):
    source, target = tmp_path / 'source.zip', tmp_path / 'export.zip'
    source.write_bytes(zip_bytes())
    exec(file_exports.verification_code(str(source), str(target)), {})
    logs = capsys.readouterr().out
    raw = {'output': [{'type': 'code_interpreter_call', 'status': 'completed',
                       'outputs': [{'type': 'logs', 'logs': logs}]}]}
    result = file_exports.execution_result(raw, str(source), str(target))
    assert result['status'] == 'verified'
    assert target.read_bytes() == source.read_bytes()
    assert result['bytes'] == len(source.read_bytes())
    assert result['sha256'] == hashlib.sha256(source.read_bytes()).hexdigest()
    # Assistant text is not execution evidence.
    raw['output'][0]['type'] = 'message'
    assert file_exports.execution_result(raw, str(source), str(target)) is None


@pytest.mark.parametrize('kind', ['missing', 'empty', 'symlink'])
def test_export_code_does_not_invent_unavailable_source_files(tmp_path, capsys, kind):
    source, target = tmp_path / 'source.bin', tmp_path / 'export.bin'
    if kind == 'empty':
        source.touch()
    elif kind == 'symlink':
        original = tmp_path / 'original.bin'
        original.write_bytes(b'original')
        source.symlink_to(original)
    exec(file_exports.verification_code(str(source), str(target)), {})
    logged = json.loads(capsys.readouterr().out.split(file_exports.MARKER)[-1])
    assert logged['status'] == {'missing': 'source_missing', 'empty': 'empty',
                                'symlink': 'not_regular'}[kind]
    assert not target.exists()


@pytest.mark.parametrize('streamed', [False, True])
def test_download_hash_mismatch_cannot_be_exposed_as_a_saved_file(tmp_path, streamed):
    expected, wrong = b'expected bytes', b'corrupt! bytes'
    assert len(expected) == len(wrong)

    def download(*args):
        return httpx.Response(200, content=wrong)

    if streamed:
        def to_path(endpoint, container_id, file_id, path, **kwargs):
            path.write_bytes(wrong)
            return {'size_bytes': len(wrong), 'sha256': hashlib.sha256(wrong).hexdigest()}
        download.to_path = to_path
    source = {'container_id': 'cntr', 'file_id': 'cfile', 'filename': 'result.bin',
              'sandbox_path': '/mnt/data/result.bin', 'expected_bytes': len(expected),
              'expected_sha256': hashlib.sha256(expected).hexdigest()}
    errors = []
    assert artifacts.retain_sources(SimpleNamespace(id='azure-openai'), [source], tmp_path,
                                    'chat', download, errors=errors) == []
    assert errors[0]['error'] == 'ValueError'
    assert list((tmp_path / 'chat').iterdir()) == []


def test_unrelated_new_zip_is_never_used_as_a_forced_export(app_client, monkeypatch):
    main, _ = app_client

    class WrongExportClient(ExportClient):
        def _create(self, **kwargs):
            original = super()._create(**kwargs)
            raw = original.model_dump()
            raw['output'][-1]['content'][0]['annotations'] = []
            return SimpleNamespace(model_dump=lambda: raw)

        def _list(self, container_id, **kwargs):
            if not self.export_path:
                return []
            return [SimpleNamespace(id='unrelated', path='/mnt/data/checkpoint_04.zip',
                                    source='assistant', bytes=7)]

    fake = WrongExportClient()
    monkeypatch.setattr(main, 'make_client', lambda endpoint: fake)
    endpoint, model = main.get_endpoint_and_model('azure-openai', 'test-model')
    with pytest.raises(file_exports.FileExportError) as raised:
        main._export_unpublished_sandbox_file(endpoint, model, 'cntr-live', '/mnt/data/delivery.zip')
    assert raised.value.pending_export['sandbox_path'] == '/mnt/data/delivery.zip'
    assert raised.value.pending_export['export_path'] == fake.export_path
    assert len(fake.create_calls) == 1


@pytest.mark.parametrize('published_in', ['listing', 'export_response', 'publication_response'])
def test_delayed_export_survives_restart_and_is_resolved_by_get_only(app_client, monkeypatch, published_in):
    from app.db import Database
    main, client = app_client
    payload = zip_bytes()
    digest = hashlib.sha256(payload).hexdigest()
    export_path = '/mnt/data/chat-export-0123456789ab-result.zip'
    export_name = export_path.rsplit('/', 1)[-1]
    requests, listings = [], [0]

    def handler(request):
        requests.append((request.method, request.url.path))
        assert request.method == 'GET'
        if request.url.path.endswith('/responses/resp'):
            annotations = [citation(fid='wrong-version')] if published_in == 'export_response' else []
            return httpx.Response(200, json=result(answer(annotations=annotations), {
                'type': 'code_interpreter_call', 'container_id': 'cntr',
                'status': 'completed', 'outputs': []}, status='incomplete'))
        if request.url.path.endswith('/responses/resp-export'):
            assert published_in == 'export_response'
            annotations = [citation(export_name, 'other-container', 'unrelated'),
                           citation('other.zip', 'cntr', 'unrelated')]
            if listings[0]:
                annotations.append(citation(export_name, 'cntr', 'late-export'))
            # Azure can supply a filename and file ID without a sandbox path.
            return httpx.Response(200, json=result(answer(annotations=annotations), rid='resp-export'))
        if request.url.path.endswith('/responses/resp-publish'):
            assert published_in == 'publication_response'
            annotations = [citation('/mnt/data/result.zip', 'cntr', 'late-export')] if listings[0] else []
            return httpx.Response(200, json=result(answer(annotations=annotations), rid='resp-publish'))
        if request.url.path.endswith('/containers/cntr/files'):
            listings[0] += 1
            data = [{'id': 'not-the-export', 'path': '/mnt/data/checkpoint.zip',
                     'source': 'assistant', 'bytes': len(payload)}]
            if published_in == 'listing' and listings[0] >= 2:
                data.append({'id': 'late-export', 'path': '/mnt/data/assistant-abc-' + export_name,
                             'source': 'assistant', 'bytes': len(payload), 'created_at': time.time() + 100})
            return httpx.Response(200, json={'object': 'list', 'data': data, 'has_more': False})
        if request.url.path.endswith('/files/late-export/content'):
            return httpx.Response(200, content=payload)
        if request.url.path.endswith('/files/wrong-version/content'):
            return httpx.Response(200, content=b'!' + payload[1:])
        assert not request.url.path.endswith('/content')
        return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})

    chat, message, worker, _ = setup_archive(main, client, handler, monkeypatch)
    main.db.update_file_capture(message['id'], {'containers': ['cntr'], 'exports': [{
        'container_id': 'cntr', 'export_path': export_path, 'sandbox_path': '/mnt/data/result.zip',
        'expected_bytes': len(payload), 'expected_sha256': digest,
        **({'response_id': 'resp-export'} if published_in == 'export_response' else {}),
        **({'publication_response_id': 'resp-publish'} if published_in == 'publication_response' else {}),
    }]})
    worker.db = Database(main.DATA_DIR / 'app.db')
    worker._run(message['id'])
    saved = main.db.get_message(message['id'])['metadata']
    assert saved['file_capture']['status'] == 'completed'
    assert saved['file_errors'] == []
    download = saved['generated_files'][0]
    assert download['sandbox_path'] == '/mnt/data/result.zip'
    assert len(saved['generated_files']) == 1
    assert client.get(download['url']).content == payload
    assert all(method == 'GET' for method, path in requests)


def test_clicking_verified_checkpoint_uses_the_existing_export_retry(app_client, monkeypatch):
    main, client = app_client
    path = '/mnt/data/result.zip'
    payload = zip_bytes()
    export_path = '/mnt/data/chat-export-0123456789ab-result.zip'

    def handler(request):
        assert request.method == 'GET'
        if request.url.path.endswith('/files/late-export/content'):
            return httpx.Response(200, content=payload)
        return httpx.Response(404, json={'error': {'message': 'Not found'}})

    chat, message, _, _ = setup_archive(main, client, handler, monkeypatch)
    main.db.update_file_capture(message['id'], {'status': 'unavailable',
        'containers': ['cntr'], 'exports': [{'container_id': 'cntr', 'export_path': export_path,
            'sandbox_path': path, 'response_id': 'resp-export', 'expected_bytes': len(payload),
            'expected_sha256': hashlib.sha256(payload).hexdigest()}]})
    attempted = []

    def retry_export(endpoint, model, container_id, sandbox_path):
        attempted.append((container_id, sandbox_path))
        return {'container_id': container_id, 'sandbox_path': sandbox_path,
                'filename': 'result.zip', 'file_id': 'late-export'}, {'id': 'resp-retry'}

    monkeypatch.setattr(main, '_export_unpublished_sandbox_file', retry_export)
    base = f'/api/conversations/{chat}/messages/{message["id"]}/files'
    before = client.get(f'{base}/status').json()['linked_files'][0]
    assert before['status'] == 'verified_unpublished'
    assert before['download'] is None
    retry = client.post(f'{base}/recover', json={'sandbox_path': path})
    assert retry.status_code == 200, retry.text
    assert attempted == [('cntr', path)]
    after = client.get(f'{base}/status').json()['linked_files'][0]
    assert after['status'] == 'saved'
    assert client.get(after['download']['url']).content == payload


@pytest.mark.parametrize('outcome,size_kib', [
    ('complete', 80), ('paged', 160), ('retry', 112), ('truncated', 112), ('filtered', 160),
])
def test_verified_copy_can_read_multiple_blocks_without_a_file_id(tmp_path, outcome, size_kib):
    content = random.Random(0).randbytes(size_kib * 1024)
    path = '/mnt/data/chat-export-0123456789ab-result.zip'
    (tmp_path / path.rsplit('/', 1)[-1]).write_bytes(content)
    export = {'container_id': 'cntr', 'export_path': path, 'expected_bytes': len(content),
              'expected_sha256': hashlib.sha256(content).hexdigest()}
    requests = []

    def handler(request):
        assert request.method == 'POST' and request.url.path.endswith('/responses')
        body = json.loads(request.content)
        assert body['store'] is False
        assert body['tools'] == [{'type': 'code_interpreter', 'container': 'cntr'}]
        assert body['include'] == ['code_interpreter_call.outputs']
        _, code, rest = body['input'].split('```')
        source = code.removeprefix('python\n').replace('/mnt/data', str(tmp_path))
        calls = [source, *rest.split('Remaining calls:\n')[1].splitlines()]
        scope, items = {}, []
        offsets = []
        for call in calls:
            with redirect_stdout(io.StringIO()) as emitted:
                exec(call, scope)
            logs = emitted.getvalue()
            assert len(logs) < 8192
            offsets.append(int(logs.split(' ', 2)[1]))
            items.append({'type': 'code_interpreter_call', 'status': 'completed', 'container_id': 'cntr',
                          'outputs': [{'type': 'logs', 'logs': logs}]})
        raw = result(*reversed(items))
        if outcome == 'truncated' or (outcome == 'retry' and not requests):
            raw['output'][-1]['outputs'][0]['logs'] = raw['output'][-1]['outputs'][0]['logs'][:1024]
        if outcome == 'filtered':
            raw['content_filters'] = [{'blocked': True}]
        requests.append(offsets)
        return httpx.Response(200, json=raw)

    model = SimpleNamespace(deployment='test-model')
    with OpenAI(api_key='fake', base_url='https://example.test/openai/v1/',
                http_client=httpx.Client(transport=httpx.MockTransport(handler))) as sdk:
        if outcome in {'complete', 'paged', 'retry'}:
            assert file_exports.read_verified_copy(sdk, model, export) == content
        else:
            with pytest.raises(ValueError):
                file_exports.read_verified_copy(sdk, model, export)
    if outcome == 'paged':
        assert len(requests) == 2
        assert requests[0][-1] < requests[1][0]
    if outcome == 'retry':
        assert len(requests) == 3
        assert requests[1] == [0]
        assert requests[0][-1] < requests[2][0]
    if outcome == 'filtered':
        assert len(requests) == 1


@pytest.mark.parametrize('has_proof', [False, True])
def test_manual_file_recovery_saves_verified_bytes_without_native_id(app_client, monkeypatch, has_proof):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()
    path = '/mnt/data/result.zip'
    saved_export = unpublished_verified_export(path)
    capture = {'containers': ['cntr-live']}
    if has_proof:
        capture['exports'] = [saved_export.pending_export]
    message = main.db.add_message(chat['id'], 'assistant', f'[Download](sandbox:{path})', {
        'endpoint_id': 'azure-openai', 'model_id': 'test-model', 'file_capture': capture})
    if has_proof:
        main.db.remember_response(chat['id'], message['id'], 'azure-openai', saved_export.response)

    def find_file(*args, **kwargs):
        if has_proof:
            return {'sandbox_path': path, 'container_id': 'cntr-old', 'file_id': 'cfile-old',
                    'filename': 'result.zip'}
        raise FileNotFoundError('No provider file ID')

    def export(*args):
        assert not has_proof, 'The download should reuse the saved export proof'
        raise saved_export

    monkeypatch.setattr(artifacts, 'find_in_history', find_file)
    monkeypatch.setattr(main, '_export_unpublished_sandbox_file', export)
    monkeypatch.setattr(main, 'download_generated_file', lambda *args:
        httpx.Response(200, content=b'!' + zip_bytes()[1:]))
    monkeypatch.setattr(file_exports, 'read_verified_copy', lambda *args: zip_bytes())
    monkeypatch.setattr(main, 'make_client', lambda endpoint: OpenAI(api_key='fake',
        http_client=httpx.Client(transport=httpx.MockTransport(lambda req: pytest.fail('Unexpected request')))))
    base = f'/api/conversations/{chat["id"]}/messages/{message["id"]}/files'
    recovered = client.post(f'{base}/recover', json={'sandbox_path': path})
    assert recovered.status_code == 200, recovered.text
    assert client.get(recovered.json()['url']).content == zip_bytes()
    assert main.db.get_generated_file(recovered.json()['id'])['source_file_id'] is None
    assert client.get(f'{base}/status').json()['saved_requested_count'] == 1


def test_incomplete_response_saves_already_delivered_checkpoint_after_successful_export(app_client, monkeypatch):
    main, client = app_client
    visible = '/mnt/data/checkpoint.zip'
    blocked = '/mnt/data/blocked.zip'
    hidden = '/mnt/data/terminal-only.zip'
    streamed = '\n'.join(f'[Download](sandbox:{path})' for path in (visible, blocked))
    final = response('incomplete', streamed + f'\n[Later](sandbox:{hidden})', reason='content_filter')
    final.model_dump()['content_filters'] = [{'blocked': True, 'source_type': 'completion'}]
    final.model_dump()['output'].insert(0, {'type': 'code_interpreter_call', 'container_id': 'cntr-live',
                                         'status': 'completed', 'outputs': []})
    monkeypatch.setattr(main, 'stream_response', lambda **kwargs: iter([
        event('response.output_text.delta', delta=streamed), event('response.incomplete', response=final),
    ]))
    monkeypatch.setattr(main, 'start_file_archive', lambda message: None)

    def export(endpoint, model, cid, path):
        assert cid == 'cntr-live'
        raise unpublished_verified_export(path, blocked=path == blocked)

    delivered = []
    def read_copy(client, model, pending):
        delivered.append(pending['sandbox_path'])
        return zip_bytes()

    monkeypatch.setattr(main, '_export_unpublished_sandbox_file', export)
    monkeypatch.setattr(file_exports, 'read_verified_copy', read_copy)
    monkeypatch.setattr(main, 'make_client', lambda endpoint: OpenAI(api_key='fake',
        http_client=httpx.Client(transport=httpx.MockTransport(lambda req: pytest.fail('Unexpected request')))))
    monkeypatch.setattr(main, 'capture_code_files', lambda *args, **kwargs: [])
    monkeypatch.setattr(main, 'persist_generated_files', lambda *args, **kwargs: ([], []))
    chat = client.post('/api/conversations', json={}).json()
    started = client.post(f'/api/conversations/{chat["id"]}/messages/start', json={
        'content': 'Save a checkpoint', 'model_id': 'test-model'})
    job = main._generations[started.json()['generation']['id']]
    assert job.wait(5) and job.status == 'failed'
    message = client.get(f'/api/conversations/{chat["id"]}').json()['messages'][-1]
    assert delivered == [visible]
    assert message['metadata']['provider_status'] == 'incomplete'
    assert 'content_filter' in message['content']
    download, = message['metadata']['generated_files']
    assert download['sandbox_path'] == visible
    assert client.get(download['url']).content == zip_bytes()
    report = client.get(message['metadata']['diagnostics_url']).json()
    assert report['file_delivery']['saved_requested_count'] == 1
    assert set(report['file_delivery']['missing_paths']) == {blocked, hidden}


def test_manual_recovery_preserves_a_delayed_export_instead_of_reporting_expiry(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()
    message = main.db.add_message(chat['id'], 'assistant', '[Download](sandbox:/mnt/data/result.zip)', {
        'endpoint_id': 'azure-openai', 'model_id': 'test-model', 'response_id': 'resp-main',
        'file_capture': {'containers': ['cntr-live']},
    })
    monkeypatch.setattr(main.artifacts, 'find_in_history', lambda *args, **kwargs: (
        _ for _ in ()).throw(FileNotFoundError('Not yet published')))
    pending = {'container_id': 'cntr-live', 'sandbox_path': '/mnt/data/result.zip',
               'export_path': '/mnt/data/chat-export-0123456789ab-result.zip', 'response_id': 'resp-export'}

    def export(*args):
        raise file_exports.FileExportError('Not yet published', {
            'id': 'resp-export', 'status': 'completed', 'output': []}, pending_export=pending)

    monkeypatch.setattr(main, '_export_unpublished_sandbox_file', export)
    started = []
    monkeypatch.setattr(main, 'start_file_archive', lambda message: started.append(message['id']))
    result = client.post(f'/api/conversations/{chat["id"]}/messages/{message["id"]}/files/recover',
                         json={'sandbox_path': '/mnt/data/result.zip'})
    assert result.status_code == 409
    assert 'retry automatically' in result.json()['detail']
    state = main.db.get_message(message['id'])['metadata']['file_capture']
    assert state['exports'] == [pending]
    assert state['status'] == 'pending'
    assert started == [message['id']]


@pytest.mark.parametrize('checkpoint_count, missing_count', [(1, 1), (4, 2), (6, 1)])
@pytest.mark.parametrize('export_result', ['missing', 'unpublished', 'local'])
def test_only_checkpoints_available_does_not_mislabel_them_as_final_delivery(
        app_client, monkeypatch, checkpoint_count, missing_count, export_result):
    main, client = app_client
    now = time.time()
    paths = [f'/mnt/data/checkpoint_{i}.zip' for i in range(1, checkpoint_count + 1)]
    missing = ['/mnt/data/delivery.zip']
    if missing_count == 2:
        missing.append('/mnt/data/checkpoint_5.zip')
    text = '\n'.join(f'[Download](sandbox:{path})' for path in paths + missing)
    raw = response(text=text).model_dump()
    raw['output'].insert(0, {'type': 'code_interpreter_call', 'status': 'completed',
                             'container_id': 'cntr-live', 'outputs': []})
    final = SimpleNamespace(**raw, output_text=text, model_dump=lambda: raw)
    files = [SimpleNamespace(id=f'cfile-{i}', path=path, source='assistant',
                             bytes=len(zip_bytes()), created_at=now)
             for i, path in enumerate(paths)]

    class MetadataClient:
        def __init__(self):
            self.responses = SimpleNamespace(retrieve=lambda *args, **kwargs: final)
            self.containers = SimpleNamespace(files=SimpleNamespace(list=lambda *args, **kwargs: files))

        def with_options(self, **kwargs):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    monkeypatch.setattr(main, 'make_client', lambda endpoint: MetadataClient())
    monkeypatch.setattr(main, 'FILE_EXPORT_PREFLIGHT_MODE', 'always')
    monkeypatch.setattr(main, '_preflight_code_interpreter_container', lambda *args: {
        'container_id': 'cntr-live', 'baseline_file_ids': ['input'], 'status': 'passed'})
    monkeypatch.setattr(main, 'stream_response', lambda **kwargs: iter([
        event('response.completed', response=final)]))
    monkeypatch.setattr(main, 'download_generated_file', lambda *args: httpx.Response(200, content=zip_bytes()))

    def unavailable(*args):
        if export_result != 'missing':
            raise unpublished_verified_export(args[-1])
        raise file_exports.FileExportError('Source file was not created', raw, reason='source_missing')

    monkeypatch.setattr(main, '_export_unpublished_sandbox_file', unavailable)
    elapsed = 0
    monotonic = time.monotonic
    monkeypatch.setattr(file_reads, 'time', SimpleNamespace(monotonic=lambda: monotonic() + elapsed))
    def read_copy(client, model, export):
        nonlocal elapsed
        if export_result != 'local':
            raise ValueError('Incomplete export')
        elapsed += 150
        file_reads.check()
        return zip_bytes()

    monkeypatch.setattr(file_exports, 'read_verified_copy', read_copy)
    monkeypatch.setattr(main, '_repair_missing_sandbox_files', lambda *args, **kwargs: ({
        'id': 'resp-repair', 'status': 'completed', 'output': []}, []))
    monkeypatch.setattr(main, 'start_file_archive', lambda message: None)
    chat = client.post('/api/conversations', json={}).json()
    started = client.post(f'/api/conversations/{chat["id"]}/messages/start', json={
        'content': 'Create a final ZIP', 'model_id': 'test-model', 'max_output_tokens': 128000})
    job = main._generations[started.json()['generation']['id']]
    assert job.wait(5)
    assert job.status == 'completed'
    message = client.get(f'/api/conversations/{chat["id"]}').json()['messages'][-1]
    downloads = message['metadata']['generated_files']
    saved_paths = set(paths + (missing if export_result == 'local' else []))
    assert len(downloads) == len(saved_paths)
    assert {item['sandbox_path'] for item in downloads} == saved_paths
    for item in downloads:
        assert client.get(item['url']).content == zip_bytes()
    diagnostics = client.get(message['metadata']['diagnostics_url']).json()
    assert diagnostics['file_delivery']['saved_requested_count'] == len(saved_paths)
    assert diagnostics['file_delivery']['requested_count'] == checkpoint_count + missing_count
    assert set(diagnostics['file_delivery']['missing_paths']) == set(missing) - saved_paths
    assert diagnostics['saved_file_count'] == len(saved_paths)
    if export_result == 'local':
        assert all(item['verified_read']['status'] == 'saved' for item in diagnostics['file_export_recovery'])
        assert not message['metadata'].get('file_errors')
        return
    assert 'unavailable' in job.status_label
    reason = 'not_published' if export_result == 'unpublished' else 'source_missing'
    assert all(item['reason'] == reason for item in diagnostics['file_export_recovery'])
    if export_result == 'unpublished':
        assert diagnostics['file_delivery_repair']['status'] == 'partial'
        assert set(diagnostics['file_delivery_repair']['paths']) == set(missing)
        assert len(message['metadata']['file_capture']['exports']) == missing_count


def test_native_downloads_save_all_verified_outputs_without_initial_citations(app_client, monkeypatch):
    main, client = app_client
    sizes_kib = (48, 96, 120, 448, 10, 12, 80, 320, 768, 2, 6144)
    extensions = ('docx', 'pdf', 'xlsx', 'zip', 'zip', 'zip', 'zip', 'zip', 'zip', 'md', 'zip')
    contents = {f'/mnt/data/result-{i}.{ext}': bytes([i]) * (size_kib * 1024)
                for i, (ext, size_kib) in enumerate(zip(extensions, sizes_kib), 1)}
    paths = list(contents)
    cid = 'cntr-live'
    exports, repair_calls, downloaded = {}, [], []
    final = response(text='\n'.join(f'[Download](sandbox:{p})' for p in paths), rid='resp-original')
    final.model_dump()['output'].insert(0, {'id': 'ci-main', 'type': 'code_interpreter_call',
                                           'status': 'completed', 'container_id': cid, 'outputs': []})

    def handler(req):
        route = req.url.path
        if req.method == 'GET' and route.endswith('/responses/resp-original'):
            return httpx.Response(200, json=final.model_dump())
        if req.method == 'GET' and route == f'/openai/v1/containers/{cid}/files':
            return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
        if req.method == 'GET' and route.endswith('/content'):
            index = int(route.split('/')[-2].removeprefix('cfile-'))
            downloaded.append(paths[index])
            return httpx.Response(200, content=contents[paths[index]])
        assert req.method == 'POST' and route == '/openai/v1/responses'
        args = json.loads(req.content)
        assert args['tools'] == [{'type': 'code_interpreter', 'container': cid}]
        assert not args.get('background')
        if args.get('previous_response_id'):
            assert args['previous_response_id'] == 'resp-original'
            assert all(p in args['input'] for p in paths)
            repair_calls.append(args['previous_response_id'])
            # Azure may cite the unique exported copy or the original.
            citations = [citation(exports[p] if i % 2 else p, cid, f'cfile-{i}') for i, p in enumerate(paths)]
            citations.append(citation(paths[0], 'cntr-unrelated', 'wrong-id'))
            return httpx.Response(200, json=result(answer(annotations=citations), rid='resp-attach'))
        prompt = args['input']
        path = next(line.removeprefix('Source file: ') for line in prompt.splitlines() if line.startswith('Source file: '))
        copy = next(line.removeprefix('Export file: ') for line in prompt.splitlines() if line.startswith('Export file: '))
        exports[path] = copy
        proof = {'source': path, 'export': copy, 'bytes': len(contents[path]),
                 'sha256': hashlib.sha256(contents[path]).hexdigest(), 'status': 'verified'}
        tool = {'type': 'code_interpreter_call', 'status': 'completed', 'container_id': cid,
                'outputs': [{'type': 'logs', 'logs': file_exports.MARKER + json.dumps(proof)}]}
        return httpx.Response(200, json=result(tool, rid=f'resp-copy-{len(exports)}'))

    connect(monkeypatch, main, handler)
    monkeypatch.setattr(main, 'FILE_EXPORT_PREFLIGHT_MODE', 'off')
    monkeypatch.setattr(main, 'stream_response', lambda **kwargs: iter([event('response.completed', response=final)]))
    monkeypatch.setattr(main, 'start_file_archive', lambda message: None)
    monkeypatch.setattr(file_exports, 'read_verified_copy', lambda *args: pytest.fail('Native downloads were available'))
    chat = client.post('/api/conversations', json={}).json()
    started = client.post(f'/api/conversations/{chat["id"]}/messages/start',
                          json={'content': 'Create the requested files.', 'model_id': 'test-model'})
    job = main._generations[started.json()['generation']['id']]
    assert job.wait(10) and job.status == 'completed'
    message = client.get(f'/api/conversations/{chat["id"]}').json()['messages'][-1]
    diagnostics = client.get(message['metadata']['diagnostics_url']).json()
    assert diagnostics['file_metadata_refresh']['citation_count'] == 0
    assert diagnostics['file_delivery_repair']['saved_count'] == len(paths)
    assert set(downloaded) == set(paths) and len(downloaded) == len(paths)
    assert repair_calls == ['resp-original']
    assert diagnostics['file_delivery']['missing_paths'] == []
    for item in message['metadata']['generated_files']:
        assert client.get(item['url']).content == contents[item['sandbox_path']]
    assert len(message['metadata']['generated_files']) == len(paths)


@pytest.mark.parametrize('outcome', ['late_id', 'wrong_bytes', 'blocked'])
def test_retry_for_existing_verified_reply_uses_its_native_file(app_client, monkeypatch, outcome):
    main, client = app_client
    path, cid = '/mnt/data/report.zip', 'cntr-live'
    body = b'a' * (6 * 1024 * 1024)
    expected_hash = hashlib.sha256(body).hexdigest()
    export = {'sandbox_path': path, 'container_id': cid, 'export_path': '/mnt/data/chat-export-0123456789ab-report.zip',
              'expected_bytes': len(body), 'expected_sha256': expected_hash, 'response_id': 'resp-copy'}
    parent = result({'type': 'code_interpreter_call', 'status': 'completed', 'container_id': cid},
                    answer(path), rid='resp-original')
    chat = client.post('/api/conversations', json={}).json()
    message = main.db.add_message(chat['id'], 'assistant', f'[Report](sandbox:{path})',
        {'response_id': 'resp-original', 'endpoint_id': 'azure-openai', 'model_id': 'test-model',
         'file_capture': {'exports': [export], 'containers': [cid]}})
    main.db.remember_response(chat['id'], message['id'], 'azure-openai', parent)
    posts = []

    def handler(req):
        if req.method == 'GET' and req.url.path.endswith('/files'):
            files = [] if outcome == 'blocked' else [{'id': 'cfile-late', 'source': 'assistant',
                'path': '/mnt/data/assistant-abc-' + export['export_path'].split('/')[-1], 'bytes': len(body)}]
            return httpx.Response(200, json={'object': 'list', 'data': files, 'has_more': False})
        if req.method == 'POST':
            posts.append(json.loads(req.content))
            assert outcome == 'blocked'
            raw = result(answer(path, [citation(path, cid, 'cfile-blocked')]))
            raw['content_filters'] = [{'blocked': True}]
            return httpx.Response(200, json=raw)
        assert outcome != 'blocked' and req.url.path.endswith('/files/cfile-late/content')
        return httpx.Response(200, content=body if outcome == 'late_id' else b'b' * len(body))

    connect(monkeypatch, main, handler)
    def missing(*args, **kwargs):
        raise FileNotFoundError('Missing original native ID')
    monkeypatch.setattr(artifacts, 'find_in_history', missing)
    monkeypatch.setattr(main, '_export_unpublished_sandbox_file', missing)
    monkeypatch.setattr(file_exports, 'read_verified_copy', lambda *args: pytest.fail('Unexpected file bytes in tool output'))
    base = f'/api/conversations/{chat["id"]}/messages/{message["id"]}/files'
    reply = client.post(base + '/recover', json={'sandbox_path': path})
    if outcome == 'late_id':
        assert reply.status_code == 200, reply.text
        assert client.get(reply.json()['url']).content == body
    else:
        assert reply.status_code >= 400
        assert not main.db.list_message_generated_files(message['id'])
    assert len(posts) == int(outcome == 'blocked')
