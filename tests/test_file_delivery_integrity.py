import hashlib
import io
import json
import time
import zipfile
from types import SimpleNamespace

import httpx
import pytest
from openai import OpenAI

from app import artifacts, file_exports, provider
from app.file_capture import ContainerKeepalive, LiveFileCapture
from app.response_stream import ResumableResponseStream
from test_file_archiving import setup_archive
from test_file_capture_recovery import answer, result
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


def test_delayed_export_survives_restart_and_is_resolved_by_get_only(app_client, monkeypatch):
    from app.db import Database
    main, client = app_client
    payload = zip_bytes()
    digest = hashlib.sha256(payload).hexdigest()
    export_path = '/mnt/data/chat-export-0123456789ab-result.zip'
    requests, listings = [], [0]

    def handler(request):
        requests.append((request.method, request.url.path))
        assert request.method == 'GET'
        if request.url.path.endswith('/responses/resp'):
            return httpx.Response(200, json=result(answer(), {
                'type': 'code_interpreter_call', 'container_id': 'cntr',
                'status': 'completed', 'outputs': []}))
        if request.url.path.endswith('/containers/cntr/files'):
            listings[0] += 1
            data = [{'id': 'not-the-export', 'path': '/mnt/data/checkpoint.zip',
                     'source': 'assistant', 'bytes': len(payload)}]
            if listings[0] >= 2:
                data.append({'id': 'late-export', 'path': '/mnt/data/assistant-abc-' + export_path.rsplit('/', 1)[-1],
                             'source': 'assistant', 'bytes': len(payload), 'created_at': time.time() + 100})
            return httpx.Response(200, json={'object': 'list', 'data': data, 'has_more': False})
        if request.url.path.endswith('/files/late-export/content'):
            return httpx.Response(200, content=payload)
        assert not request.url.path.endswith('/files/not-the-export/content')
        return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})

    chat, message, worker, _ = setup_archive(main, client, handler, monkeypatch)
    main.db.update_file_capture(message['id'], {'containers': ['cntr'], 'exports': [{
        'container_id': 'cntr', 'export_path': export_path, 'sandbox_path': '/mnt/data/result.zip',
        'expected_bytes': len(payload), 'expected_sha256': digest,
    }]})
    worker.db = Database(main.DATA_DIR / 'app.db')
    worker._run(message['id'])
    saved = main.db.get_message(message['id'])['metadata']
    assert saved['file_capture']['status'] == 'completed'
    assert saved['file_errors'] == []
    download = saved['generated_files'][0]
    assert download['sandbox_path'] == '/mnt/data/result.zip'
    assert client.get(download['url']).content == payload
    assert all(method == 'GET' for method, path in requests)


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
@pytest.mark.parametrize('verified_pending', [False, True])
def test_only_checkpoints_available_does_not_mislabel_them_as_final_delivery(
        app_client, monkeypatch, checkpoint_count, missing_count, verified_pending):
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
        if verified_pending:
            pending = {'sandbox_path': args[-1], 'container_id': 'cntr-live',
                       'export_path': '/mnt/data/chat-export-0123456789ab-pending.zip',
                       'expected_sha256': hashlib.sha256(zip_bytes()).hexdigest(),
                       'expected_bytes': len(zip_bytes())}
            raise file_exports.FileExportError('Awaiting publication', raw, pending_export=pending)
        raise file_exports.FileExportError('Source file was not created', raw, reason='source_missing')

    monkeypatch.setattr(main, '_export_unpublished_sandbox_file', unavailable)
    monkeypatch.setattr(main, '_repair_missing_sandbox_files', lambda *args: ({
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
    assert len(downloads) == checkpoint_count
    assert {item['sandbox_path'] for item in downloads} == set(paths)
    for item in downloads:
        assert client.get(item['url']).content == zip_bytes()
    diagnostics = client.get(message['metadata']['diagnostics_url']).json()
    assert diagnostics['file_delivery']['saved_requested_count'] == checkpoint_count
    assert diagnostics['file_delivery']['requested_count'] == checkpoint_count + missing_count
    assert set(diagnostics['file_delivery']['missing_paths']) == set(missing)
    assert diagnostics['saved_file_count'] == checkpoint_count
    assert 'unavailable' in job.status_label
    reason = 'not_published' if verified_pending else 'source_missing'
    assert all(item['reason'] == reason for item in diagnostics['file_export_recovery'])
    if verified_pending:
        assert 'file_delivery_repair' not in diagnostics
        assert len(message['metadata']['file_capture']['exports']) == missing_count
