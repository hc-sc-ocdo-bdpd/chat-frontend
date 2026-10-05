"""File retention through incomplete provider metadata, failures, and restarts."""
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import httpx
import pytest

from app import artifacts, provider
from app.db import Database
from app.file_capture import LiveFileCapture
from app.file_links import container_path, linked_paths
from test_artifact_recovery import message, sdk_client
from test_response_recovery import app_client, event


def citation(path='/mnt/data/result.zip', cid='cntr', fid='file'):
    return {'type': 'container_file_citation', 'container_id': cid, 'file_id': fid, 'filename': path}


def result(*items, rid='resp', status='completed'):
    return {'id': rid, 'status': status, 'output': list(items)}


def answer(path='/mnt/data/result.zip', annotations=()):
    return {'type': 'message', 'id': 'msg', 'content': [{'type': 'output_text',
        'text': f'[Download](sandbox:{path})', 'annotations': list(annotations)}]}


def connect(monkeypatch, main, handler):
    make = lambda endpoint: sdk_client(handler)
    monkeypatch.setattr(main, 'make_client', make)
    monkeypatch.setattr(artifacts, 'make_client', make)
    monkeypatch.setattr(provider, 'make_client', make)


def retain(main, chat, owner, *, path='/mnt/data/result.zip', cid='cntr', fid='file', content=b'123'):
    return artifacts.retain_sources(main.config.endpoints['azure-openai'],
        [{**citation(path, cid, fid), 'sandbox_path': path}], main.GENERATED_DIR, chat,
        lambda *args: httpx.Response(200, content=content), database=main.db, owner_id=owner)[0]


@pytest.mark.parametrize('markdown,path', [
    ('[file](sandbox:/mnt/data/report.zip)', '/mnt/data/report.zip'),
    (r'**[file]\(sandbox:/mnt/data/report.zip)**', '/mnt/data/report.zip'),
    (r'[file]\(sandbox:/mnt/data/report.zip\)', '/mnt/data/report.zip'),
    ('[file](sandbox:/mnt/data/report (final).zip)', '/mnt/data/report (final).zip'),
    (r'[file](sandbox:/mnt/data/report\(final\).zip)', '/mnt/data/report(final).zip'),
    ('[file](<sandbox:/mnt/data/report (final).zip>)', '/mnt/data/report (final).zip'),
    ('[file](sandbox:/mnt/data/report.zip "A ) title")', '/mnt/data/report.zip'),
    ('[file](sandbox:/mnt/data/report.zip "A ( title")', '/mnt/data/report.zip'),
    ('[file](/mnt/data/report%20final.zip)', '/mnt/data/report final.zip'),
    ('[file](sandbox:/mnt/data/100%25.zip)', '/mnt/data/100%.zip'),
    ('[file](sandbox:/mnt/data/a%2520b.zip)', '/mnt/data/a%20b.zip'),
    ('[file](sandbox:/mnt/data/r%C3%A9sum%C3%A9.zip)', '/mnt/data/résumé.zip'),
])
def test_sandbox_destinations(markdown, path):
    assert linked_paths(markdown) == {path}


@pytest.mark.parametrize('target', ['/etc/passwd', '/mnt/data/../../etc/passwd',
    'sandbox:/mnt/data/%2e%2e/%2e%2e/etc/passwd', '/mnt/data/a\x00.zip', '/mnt/data/a\\b.zip'])
def test_unsafe_paths_are_not_resolved(target):
    assert not container_path(target)


def test_raw_provider_paths_are_not_percent_decoded():
    assert container_path('/mnt/data/a%20b.zip') == '/mnt/data/a%20b.zip'


def test_direct_citation_works_without_a_container_listing(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    msg = message(main, chat, rid='resp')
    calls = []
    def handler(req):
        calls.append(req.url.path)
        assert req.method == 'GET'
        if req.url.path.endswith('/responses/resp'):
            return httpx.Response(200, json=result(answer(annotations=[citation()])))
        if req.url.path.endswith('/files/file/content'):
            return httpx.Response(200, content=b'correct file')
        pytest.fail(f'Citation should not require listing: {req.url.path}')
    connect(monkeypatch, main, handler)
    recovered = client.post(f'/api/conversations/{chat}/messages/{msg["id"]}/files/recover',
                            json={'sandbox_path': '/mnt/data/result.zip'})
    assert recovered.status_code == 200, recovered.text
    assert client.get(recovered.json()['url']).content == b'correct file'
    assert len(calls) == 2


def test_checkpointed_citation_survives_provider_response_expiry_and_restart(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    msg = message(main, chat, rid='resp')
    main.db.remember_response(chat, msg['id'], 'azure-openai', result(answer(annotations=[citation()])))
    main.db = Database(main.DATA_DIR / 'app.db')
    calls = []
    def handler(req):
        calls.append(req.url.path)
        if req.url.path.endswith('/files/file/content'):
            return httpx.Response(200, content=b'saved source')
        return httpx.Response(404, json={'error': {'message': 'Expired'}})
    connect(monkeypatch, main, handler)
    recovered = client.post(f'/api/conversations/{chat}/messages/{msg["id"]}/files/recover',
                            json={'sandbox_path': '/mnt/data/result.zip'})
    assert recovered.status_code == 200, recovered.text
    assert client.get(recovered.json()['url']).content == b'saved source'
    assert calls == ['/openai/v1/containers/cntr/files/file/content']


def test_partial_saved_response_is_refreshed_for_final_citations(monkeypatch):
    partial = result(rid='resp', status='in_progress')
    def handler(req):
        assert req.url.path.endswith('/responses/resp')
        return httpx.Response(200, json=result(answer(annotations=[citation()])))
    monkeypatch.setattr(artifacts, 'make_client', lambda _: sdk_client(handler))
    source = artifacts.find_in_history(None, ['resp'], '/mnt/data/result.zip', load_response=lambda _: partial)
    assert source['file_id'] == 'file'


def test_expired_container_does_not_block_other_container_files(monkeypatch):
    def handler(req):
        if '/expired/' in req.url.path:
            return httpx.Response(404, json={'error': {'message': 'Expired'}})
        return httpx.Response(200, json={'object': 'list', 'data': [
            {'id': 'available', 'path': '/mnt/data/result.zip', 'bytes': 3},
            {'id': 'upload', 'path': '/mnt/data/input.zip', 'source': 'user'}], 'has_more': False})
    errors = []
    with sdk_client(handler) as sdk:
        sources = artifacts.list_sources(sdk, ['expired', 'live'], errors=errors)
    assert len(errors) == 1
    assert [s['file_id'] for s in sources] == ['available']


def test_unlinked_files_in_a_running_tool_are_not_downloaded(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Make files')['id']
    listed = threading.Event()
    downloaded = threading.Event()
    def handler(req):
        if req.url.path.endswith('/files'):
            listed.set()
            return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
        downloaded.set()
        return httpx.Response(200, content=b'123')
    connect(monkeypatch, main, handler)
    errors = []
    capture = LiveFileCapture(lambda item: main.capture_code_files(
        main.config.endpoints['azure-openai'], item, chat, owner, errors), interval=.02)
    try:
        capture.observe({'type': 'code_interpreter_call', 'id': 'ci', 'container_id': 'cntr', 'status': 'in_progress'})
        time.sleep(.1)
        assert not listed.is_set() and not downloaded.is_set()
    finally:
        capture.close()
    rows = main.db.list_generated_files(chat)
    assert rows == [] and not errors


def test_only_a_sandbox_path_linked_in_tool_output_is_downloaded(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Make one file')['id']
    calls = []
    def handler(req):
        calls.append(req.url.path)
        if req.url.path.endswith('/files'):
            return httpx.Response(200, json={'object': 'list', 'data': [
                {'id': 'wanted', 'path': '/mnt/data/result.zip', 'bytes': 3, 'source': 'assistant'},
                {'id': 'intermediate', 'path': '/mnt/data/checkpoint.json', 'bytes': 11, 'source': 'assistant'},
            ], 'has_more': False})
        if req.url.path.endswith('/files/wanted/content'):
            return httpx.Response(200, content=b'123')
        raise AssertionError(f'An unlinked file was requested: {req.url.path}')
    connect(monkeypatch, main, handler)
    errors = []
    item = {'type': 'code_interpreter_call', 'id': 'ci', 'container_id': 'cntr',
            'outputs': [{'type': 'message', 'content': [{'type': 'output_text',
                'text': '[Download](sandbox:/mnt/data/result.zip)'}]}]}
    main.capture_code_files(main.config.endpoints['azure-openai'], item, chat, owner, errors)
    rows = main.db.list_generated_files(chat)
    assert len(rows) == 1 and rows[0]['source_file_id'] == 'wanted' and not errors
    assert calls.count('/openai/v1/containers/cntr/files/wanted/content') == 1
    assert not any(path.endswith('/checkpoint.json/content') for path in calls)


@pytest.mark.parametrize('failure', ['not_available', 'truncated'])
def test_temporarily_unavailable_or_partial_downloads_are_retried(tmp_path, monkeypatch, failure):
    attempts = []
    monkeypatch.setattr(artifacts.time, 'sleep', lambda _: None)
    def download(*args):
        attempts.append(1)
        if len(attempts) < 3:
            if failure == 'not_available':
                return httpx.Response(404, request=httpx.Request('GET', 'https://azure.test'))
            return httpx.Response(200, content=b'1')
        return httpx.Response(200, content=b'123')
    records = artifacts.retain_sources(SimpleNamespace(id='e'),
        [{**citation(), 'expected_bytes': 3}], tmp_path, 'chat', download)
    assert len(attempts) == 3 and len(records) == 1
    assert (tmp_path / records[0]['stored_name']).read_bytes() == b'123'


@pytest.mark.parametrize('damage', ['missing', 'same_size_corruption'])
def test_damaged_local_download_is_repaired_by_exact_source_id(app_client, monkeypatch, damage):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    msg = message(main, chat)
    record = retain(main, chat, msg['id'], content=b'original')
    path = main.GENERATED_DIR / record['stored_name']
    path.unlink() if damage == 'missing' else path.write_bytes(b'bad data')
    calls = []
    def download(endpoint, cid, fid):
        calls.append((cid, fid))
        return httpx.Response(200, content=b'original')
    monkeypatch.setattr(main, 'download_generated_file', download)
    url = main.generated_file_metadata(chat, record)['url']
    assert client.get(url).content == b'original'
    assert calls == [('cntr', 'file')]
    main.db = Database(main.DATA_DIR / 'app.db')
    assert client.get(url).content == b'original' and len(calls) == 1


def test_changed_remote_file_cannot_overwrite_a_saved_version(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    msg = message(main, chat)
    record = retain(main, chat, msg['id'], content=b'original')
    path = main.GENERATED_DIR / record['stored_name']
    path.unlink()
    monkeypatch.setattr(main, 'download_generated_file', lambda *args: httpx.Response(200, content=b'changed!'))
    response = client.get(main.generated_file_metadata(chat, record)['url'])
    assert response.status_code == 502 and 'different file version' in response.text
    assert not path.exists()


def test_reused_path_does_not_return_an_older_conversations_file(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    old = message(main, chat, rid='old')
    record = retain(main, chat, old['id'], cid='old-cntr', content=b'old')
    owner = main.db.add_message(chat, 'user', 'Make a new version')['id']
    final = result(answer(annotations=[citation(cid='new-cntr')]), rid='new')
    monkeypatch.setattr(main, 'download_generated_file', lambda endpoint, cid, fid: httpx.Response(200, content=cid.encode()))
    records, _ = main.persist_generated_files(main.config.endpoints['azure-openai'], final, chat, owner_id=owner)
    assert records[0]['source_container_id'] == 'new-cntr'
    assert client.get(main.generated_file_metadata(chat, record)['url']).content == b'old'


def test_new_message_recovery_prefers_its_response_to_an_older_saved_path(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    old = message(main, chat, rid='old')
    retain(main, chat, old['id'], cid='old-cntr', content=b'old')
    current = message(main, chat, rid='new')
    def handler(req):
        assert req.method == 'GET'
        if req.url.path.endswith('/responses/new'):
            return httpx.Response(200, json=result(answer(annotations=[citation(cid='new-cntr')]), rid='new'))
        assert '/new-cntr/files/file/content' in req.url.path
        return httpx.Response(200, content=b'new')
    connect(monkeypatch, main, handler)
    recovered = client.post(f'/api/conversations/{chat}/messages/{current["id"]}/files/recover',
                            json={'sandbox_path': '/mnt/data/result.zip'})
    assert recovered.status_code == 200, recovered.text
    assert client.get(recovered.json()['url']).content == b'new'


def test_older_message_cannot_resolve_a_file_created_by_a_later_turn(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    old = message(main, chat, rid='old')
    later = message(main, chat, rid='new')
    retain(main, chat, later['id'], cid='future-cntr')
    connect(monkeypatch, main, lambda req: httpx.Response(404, json={'error': {'message': 'Expired'}}))
    result = client.post(f'/api/conversations/{chat}/messages/{old["id"]}/files/recover',
                        json={'sandbox_path': '/mnt/data/result.zip'})
    assert result.status_code == 410, result.text


def test_all_versions_survive_and_latest_is_displayed(app_client):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Work')['id']
    one = retain(main, chat, owner, content=b'old')
    two = retain(main, chat, owner, content=b'new')
    job = SimpleNamespace(conversation_id=chat, user_message={'id': owner})
    records, downloads = main.finish_file_capture(job, [], [], linked=['/mnt/data/result.zip'])
    assert {r['id'] for r in records} == {one['id'], two['id']}
    assert [d['id'] for d in downloads] == [two['id']]
    assert client.get(main.generated_file_metadata(chat, one)['url']).content == b'old'
    assert client.get(main.generated_file_metadata(chat, two)['url']).content == b'new'


def test_concurrent_capture_deduplicates_complete_bytes(app_client):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Work')['id']
    barrier = threading.Barrier(4)
    def work(_):
        barrier.wait()
        return retain(main, chat, owner)
    with ThreadPoolExecutor(max_workers=4) as pool:
        records = list(pool.map(work, range(4)))
    assert len({r['id'] for r in records}) == 1
    assert len(main.db.list_generated_files(chat)) == 1
    assert not list(main.GENERATED_DIR.rglob('*.part'))


def test_terminal_only_tool_files_are_not_saved_without_a_link(app_client, monkeypatch):
    main, client = app_client
    raw = result({'id': 'ci', 'type': 'code_interpreter_call', 'container_id': 'cntr', 'status': 'completed',
                  'code': 'print("finished")', 'outputs': []})
    final = SimpleNamespace(**raw, output_text='Done.', model_dump=lambda: raw)
    def handler(req):
        raise AssertionError(f'No provider file request expected: {req.url.path}')
    connect(monkeypatch, main, handler)
    monkeypatch.setattr(main, 'stream_response', lambda **kwargs: iter([event('response.completed', response=final)]))
    chat = client.post('/api/conversations', json={}).json()['id']
    started = client.post(f'/api/conversations/{chat}/messages/start', json={'content': 'Work'}).json()
    assert main._generations[started['generation']['id']].wait(3)
    msg = main.db.list_messages(chat)[-1]
    assert msg['metadata']['provider_status'] == 'completed'
    assert msg['metadata']['generated_files'] == []
    saved = main.db.get_saved_response(chat, 'azure-openai', 'resp')
    assert saved['output'][0]['code'] == 'print("finished")'


def test_source_updates_preserve_paths_and_do_not_cross_chats(app_client):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    msg = message(main, chat)
    source = {**citation(), 'sandbox_path': '/mnt/data/result.zip', 'expected_bytes': 12}
    main.db.remember_file_sources(chat, msg['id'], 'azure-openai', [source])
    main.db.remember_file_sources(chat, msg['id'], 'azure-openai', [{**citation(), 'sandbox_path': None}])
    saved = main.db.list_file_sources(chat, 'azure-openai')[0]
    assert saved['sandbox_path'] == source['sandbox_path'] and saved['expected_bytes'] == 12
    other = client.post('/api/conversations', json={}).json()['id']
    with pytest.raises(KeyError):
        main.db.remember_response(other, msg['id'], 'azure-openai', result(citation()))


def test_branch_preserves_recovery_sources_even_if_bytes_are_missing(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    msg = message(main, chat, rid='resp')
    record = retain(main, chat, msg['id'])
    main.db.remember_response(chat, msg['id'], 'azure-openai', result(answer(annotations=[citation()])))
    main.db.attach_recovered_file(chat, msg['id'], record, main.generated_file_metadata(chat, record))
    (main.GENERATED_DIR / record['stored_name']).unlink()
    branch = client.post(f'/api/conversations/{chat}/branch/{msg["id"]}').json()
    copied = branch['messages'][0]
    assert main.db.get_saved_response(branch['id'], 'azure-openai', 'resp')
    assert main.db.list_file_sources(branch['id'], 'azure-openai')
    monkeypatch.setattr(main, 'download_generated_file', lambda *args: httpx.Response(200, content=b'123'))
    url = copied['metadata']['generated_files'][0]['url']
    assert client.get(url).content == b'123'
    assert f'/conversations/{branch["id"]}/' in url


def test_history_search_goes_beyond_thirty_responses(monkeypatch):
    requests = []
    def handler(req):
        requests.append(req.url.path)
        if req.url.path.endswith('/input_items'):
            return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
        number = int(req.url.path.rsplit('-', 1)[1])
        return httpx.Response(200, json={**result(*([answer(annotations=[citation()])] if number == 35 else []),
            rid=f'resp-{number}'), 'previous_response_id': f'resp-{number + 1}' if number < 35 else None})
    monkeypatch.setattr(artifacts, 'make_client', lambda _: sdk_client(handler))
    found = artifacts.find_in_history(None, ['resp-0'], '/mnt/data/result.zip')
    assert found['file_id'] == 'file' and any(p.endswith('resp-35') for p in requests)


def test_history_limit_is_retryable_and_does_not_claim_the_file_is_gone(monkeypatch):
    def handler(req):
        if req.url.path.endswith('/input_items'):
            return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
        number = int(req.url.path.rsplit('-', 1)[1])
        return httpx.Response(200, json={**result(rid=f'resp-{number}'), 'previous_response_id': f'resp-{number + 1}'})
    monkeypatch.setattr(artifacts, 'make_client', lambda _: sdk_client(handler))
    with pytest.raises(RuntimeError, match='did not finish'):
        artifacts.find_in_history(None, ['resp-0'], '/mnt/data/result.zip')


def test_retry_continues_past_cached_history_instead_of_repeating_the_same_limit(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    msg = message(main, chat, rid='resp-0')
    gets = []
    def handler(req):
        if req.url.path.endswith('/input_items'):
            return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
        number = int(req.url.path.rsplit('-', 1)[1])
        gets.append(number)
        items = [answer(annotations=[citation()])] if number == 205 else []
        return httpx.Response(200, json={**result(*items, rid=f'resp-{number}'),
            'previous_response_id': f'resp-{number + 1}' if number < 205 else None})
    monkeypatch.setattr(artifacts, 'make_client', lambda _: sdk_client(handler))
    def recover():
        return artifacts.find_in_history(None, ['resp-0'], '/mnt/data/result.zip',
            load_response=lambda rid: main.db.get_saved_response(chat, 'azure-openai', rid),
            save_response=lambda raw: main.db.remember_response(chat, msg['id'], 'azure-openai', raw))
    with pytest.raises(RuntimeError, match='did not finish'):
        recover()
    assert recover()['file_id'] == 'file'
    assert gets == list(range(206))


def test_legacy_download_url_uses_retained_bytes_without_provider_access(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    msg = message(main, chat)
    retain(main, chat, msg['id'])
    monkeypatch.setattr(main, 'download_generated_file', lambda *args: pytest.fail('Saved bytes must be served locally'))
    assert client.get('/api/generated/azure-openai/cntr/file').content == b'123'


def test_ambiguous_basename_citation_does_not_identify_either_path():
    raw = result({'type': 'output_text', 'text': '[A](sandbox:/mnt/data/a/report.zip) [B](sandbox:/mnt/data/b/report.zip)',
                  'annotations': [citation('report.zip')]})
    _, citations, paths = artifacts.references(raw)
    assert len(paths) == 2 and citations[0]['sandbox_path'] is None
    assert citations[0]['path_ambiguous'] is True


def test_citation_without_filename_uses_the_only_linked_path(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    owner = main.db.add_message(chat, 'user', 'Make a ZIP')['id']
    raw = result(answer(annotations=[{'type': 'container_file_citation', 'container_id': 'c', 'file_id': 'f'}]))
    monkeypatch.setattr(main, 'download_generated_file', lambda *args: httpx.Response(200, content=b'123'))
    records, downloads = main.persist_generated_files(main.config.endpoints['azure-openai'], raw, chat, owner_id=owner)
    assert len(records) == 1 and downloads[0]['filename'] == 'result.zip'
    assert downloads[0]['sandbox_path'] == '/mnt/data/result.zip'


def test_cancelling_capture_keeps_saved_bytes_and_stops_remaining_downloads(tmp_path):
    stopped = threading.Event()
    calls = []
    def download(endpoint, cid, fid):
        calls.append(fid)
        stopped.set()
        return httpx.Response(200, content=b'123')
    records = artifacts.retain_sources(SimpleNamespace(id='e'),
        [citation(fid='one'), citation(fid='two')], tmp_path, 'chat', download, cancelled=stopped.is_set)
    assert calls == ['one'] and len(records) == 1
    assert (tmp_path / records[0]['stored_name']).read_bytes() == b'123'


def test_long_unicode_download_names_do_not_overflow_local_filenames(tmp_path):
    filename = 'résumé-' * 25 + '.zip'
    records = artifacts.retain_sources(SimpleNamespace(id='e'), [citation('/mnt/data/' + filename)],
        tmp_path, 'chat', lambda *args: httpx.Response(200, content=b'123'))
    assert len(records) == 1 and records[0]['original_name'] == filename
    assert len(records[0]['stored_name']) < 60
    assert (tmp_path / records[0]['stored_name']).read_bytes() == b'123'


def test_final_citation_reuses_its_saved_file_when_the_provider_is_unavailable(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    old = message(main, chat)
    original = retain(main, chat, old['id'])
    owner = main.db.add_message(chat, 'user', 'Link that file again')['id']
    monkeypatch.setattr(artifacts.time, 'sleep', lambda _: None)
    def download(*args):
        raise httpx.ReadError('Provider unavailable')
    monkeypatch.setattr(main, 'download_generated_file', download)
    errors = []
    records, downloads = main.persist_generated_files(main.config.endpoints['azure-openai'],
        result(answer(annotations=[citation()])), chat, owner_id=owner, errors=errors)
    assert not errors and records[0]['id'] == original['id']
    assert client.get(downloads[0]['url']).content == b'123'


def test_link_recovery_preserves_the_identity_of_a_missing_saved_version(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    msg = message(main, chat)
    record = retain(main, chat, msg['id'], content=b'original')
    main.db.attach_recovered_file(chat, msg['id'], record, main.generated_file_metadata(chat, record))
    (main.GENERATED_DIR / record['stored_name']).unlink()
    monkeypatch.setattr(main, 'download_generated_file', lambda *args: httpx.Response(200, content=b'changed!'))
    recovered = client.post(f'/api/conversations/{chat}/messages/{msg["id"]}/files/recover',
                            json={'sandbox_path': '/mnt/data/result.zip'})
    assert recovered.status_code == 502 and 'different file version' in recovered.text
    assert len(main.db.list_generated_files(chat)) == 1


def test_old_link_cannot_take_a_later_file_from_a_reused_container(app_client, monkeypatch):
    main, client = app_client
    chat = client.post('/api/conversations', json={}).json()['id']
    msg = message(main, chat, rid='resp')
    def handler(req):
        if req.url.path.endswith('/responses/resp'):
            return httpx.Response(200, json=result({'type': 'code_interpreter_call', 'container_id': 'cntr'}))
        if req.url.path.endswith('/input_items'):
            return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
        if req.url.path.endswith('/files'):
            return httpx.Response(200, json={'object': 'list', 'has_more': False, 'data': [
                {'id': 'future-file', 'path': '/mnt/data/result.zip', 'created_at': msg['created_at'] + 3600}]})
        pytest.fail('A later file must not be substituted for the missing original')
    connect(monkeypatch, main, handler)
    response = client.post(f'/api/conversations/{chat}/messages/{msg["id"]}/files/recover',
                           json={'sandbox_path': '/mnt/data/result.zip'})
    assert response.status_code == 410, response.text
