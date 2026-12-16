"""Local FastAPI + real OpenAI SDK fixture. All Azure traffic is simulated."""
import io
import json
import os
import sys
import threading
import time
import zipfile
from pathlib import Path

import httpx
import uvicorn
from openai import OpenAI
from fastapi.responses import Response

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ.setdefault('AZURE_OPENAI_BASE_URL', 'https://azure.test/openai/v1/')
os.environ.setdefault('AZURE_OPENAI_API_KEY', 'fixture-only')
os.environ.setdefault('AZURE_OPENAI_DEPLOYMENT_1', 'test-model')
from app import main, artifacts, provider

buffer = io.BytesIO()
with zipfile.ZipFile(buffer, 'w') as archive:
    archive.writestr(zipfile.ZipInfo('results.csv', date_time=(2020, 1, 1, 0, 0, 0)), 'prediction,actual\n1,1\n')
FILE_BYTES = buffer.getvalue()
PATH = '/mnt/data/report.zip'
TEXT = f'**[Download report]\\(sandbox:{PATH})**'
CODE = {'id': 'ci-1', 'type': 'code_interpreter_call', 'container_id': 'cntr-existing',
        'code': 'print("fixture")', 'outputs': [], 'status': 'completed'}
CITATION = {'type': 'container_file_citation', 'container_id': 'cntr-existing',
            'file_id': 'file-zip', 'filename': PATH, 'start_index': 0, 'end_index': len(TEXT)}
FINAL = {'id': 'resp-running', 'object': 'response', 'created_at': 1, 'status': 'completed',
         'model': 'test-model', 'output': [{'id': 'msg-1', 'type': 'message', 'role': 'assistant',
         'status': 'completed', 'content': [{'type': 'output_text', 'text': TEXT, 'annotations': [CITATION]}]}],
         'usage': {'input_tokens': 10, 'output_tokens': 20, 'total_tokens': 30}}
requests = []
response_created = False
response_gets = 0
late_ready = False
WORKSPACE = {f'input-{i}.csv': f'value\n{i}\n'.encode() for i in range(50)}


class EventStream(httpx.SyncByteStream):
    def __iter__(self):
        events = [
            {'type': 'response.created', 'sequence_number': 0, 'response': {**FINAL, 'status': 'in_progress', 'output': []}},
            {'type': 'response.output_item.done', 'sequence_number': 1, 'output_index': 0, 'item': CODE},
            {'type': 'response.output_text.delta', 'sequence_number': 2, 'item_id': 'msg-1', 'output_index': 1,
             'content_index': 0, 'delta': 'Saved partial text'}]
        for event in events:
            yield ('data: ' + json.dumps(event) + '\n\n').encode()
            if event['type'] == 'response.output_text.delta':
                time.sleep(.35)
        if os.environ.get('FIXTURE_STALL') == '1':
            threading.Event().wait(45)  # Test kills this fixture process after durable checkpoint.
        yield b'data: {"type":"error","sequence_number":3,"code":"server_error","message":"Simulated broken Azure stream"}\n\n'


def handler(request):
    global response_created, response_gets
    row = {'method': request.method, 'path': request.url.path}
    requests.append(row)
    path = request.url.path
    if os.environ.get('FIXTURE_OFFLINE') == '1':
        return httpx.Response(503, json={'error': {'message': 'Provider unavailable'}})
    if os.environ.get('FIXTURE_LATE_FILE') == '1' and not late_ready:
        if '/responses/' in path and not path.endswith('/input_items'):
            output = [{'id': 'msg-late', 'type': 'message', 'role': 'assistant', 'status': 'completed',
                       'content': [{'type': 'output_text', 'text': TEXT, 'annotations': []}]}]
            return httpx.Response(200, json={**FINAL, 'id': 'resp-link', 'output': output})
        if path.endswith('/files') or path.endswith('/input_items'):
            return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
        return httpx.Response(404, json={'error': {'message': 'File not published yet'}})
    if request.method == 'POST' and path.endswith('/responses'):
        body = json.loads(request.content)
        row['stream'] = bool(body.get('stream'))
        if os.environ.get('FIXTURE_MULTIFILE') == '1':
            row['provider_file_count'] = len(next(t for t in body['tools']
                if t['type'] == 'code_interpreter')['container']['file_ids'])
            failed = {**FINAL, 'status': 'failed', 'output': [CODE], 'usage': None,
                'error': {'code': 'server_error', 'message': 'Please include the request ID wfr_fixture in your message.'}}
            events = [
                {'type': 'response.created', 'sequence_number': 0,
                 'response': {**FINAL, 'status': 'in_progress', 'output': []}},
                {'type': 'response.failed', 'sequence_number': 1, 'response': failed},
            ]
            data = ''.join('data: ' + json.dumps(event) + '\n\n' for event in events).encode()
            return httpx.Response(200, content=data, headers={'content-type': 'text/event-stream'})
        response_created = True
        response_gets = 0
        uses_files = any(tool['type'] == 'code_interpreter' for tool in body.get('tools', []))
        assert body['background'] == (not uses_files) and body['store'] and body['stream']
        return httpx.Response(200, headers={'content-type': 'text/event-stream', 'apim-request-id': 'fixture-request'}, stream=EventStream())
    if path.endswith('/responses/resp-link'):
        if os.environ.get('FIXTURE_CITATION_ONLY') == '1':
            return httpx.Response(200, json={**FINAL, 'id': 'resp-link'})
        return httpx.Response(200, json={**FINAL, 'id': 'resp-link', 'output': [], 'previous_response_id': 'resp-tools'})
    if path.endswith('/responses/resp-tools'):
        return httpx.Response(200, json={**FINAL, 'id': 'resp-tools', 'output': [CODE]})
    if path.endswith('/responses/resp-running'):
        response_gets += 1
        if request.url.params.get('stream') == 'true':
            row['stream'] = True
            return httpx.Response(200, headers={'content-type': 'text/event-stream',
                'apim-request-id': 'fixture-resume'}, stream=EventStream())
        if response_created:
            if os.environ.get('FIXTURE_STALL') == '1':
                return httpx.Response(200, json={**FINAL, 'status': 'in_progress', 'output': [CODE]})
            if response_gets == 1:
                row['http_status'] = 408
                return httpx.Response(408, json={'error': {'code': 'Timeout', 'message': 'Simulated timeout'}})
        return httpx.Response(200, json=FINAL)
    if path.endswith('/input_items'):
        return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
    if path.endswith('/containers/cntr-existing/files'):
        if os.environ.get('FIXTURE_MULTIFILE') == '1':
            return httpx.Response(200, json={'object': 'list', 'has_more': False, 'data': [
                {'id': name, 'path': '/mnt/data/' + name, 'source': 'assistant', 'bytes': len(data)}
                for name, data in {**WORKSPACE, 'report.zip': FILE_BYTES}.items()]})
        if os.environ.get('FIXTURE_CITATION_ONLY') == '1':
            return httpx.Response(200, json={'object': 'list', 'data': [], 'has_more': False})
        return httpx.Response(200, json={'object': 'list', 'data': [{'id': 'file-zip', 'path': PATH,
            'container_id': 'cntr-existing', 'source': 'assistant', 'bytes': len(FILE_BYTES)}], 'has_more': False})
    if path.endswith('/files/file-zip/content'):
        return httpx.Response(200, content=FILE_BYTES)
    if path.endswith('/content') and os.environ.get('FIXTURE_MULTIFILE') == '1':
        name = path.split('/')[-2]
        data = FILE_BYTES if name == 'report.zip' else WORKSPACE[name]
        return httpx.Response(200, content=data)
    if path.endswith('/files') and request.method == 'POST':
        return httpx.Response(200, json={'id': 'uploaded-' + str(len(requests)), 'bytes': len(FILE_BYTES), 'created_at': 1,
            'filename': 'input.zip', 'object': 'file', 'purpose': 'assistants', 'status': 'processed'})
    return httpx.Response(404, json={'error': {'message': 'Fixture route not found'}})


def client(endpoint):
    return OpenAI(api_key='fixture-only', base_url='https://azure.test/openai/v1/',
                  http_client=httpx.Client(transport=httpx.MockTransport(handler)))


main.make_client = artifacts.make_client = provider.make_client = client
if os.environ.get('FIXTURE_LATE_FILE') == '1':
    main.file_archiver().retry_seconds = .1
if not main.db.list_conversations():
    chat = main.db.create_conversation('azure-openai', 'test-model', title='Saved sandbox link')
    main.db.add_message(chat['id'], 'assistant', TEXT, {'endpoint_id': 'azure-openai', 'response_id': 'resp-link'})


@main.app.get('/test/requests')
def fixture_requests():
    return requests


@main.app.post('/test/files-ready')
def fixture_files_ready():
    global late_ready
    late_ready = True
    return {'ready': True}


@main.app.get('/test/inputs/{part}')
def fixture_inputs(part: int):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as archive:
        for name, data in list(WORKSPACE.items())[part * 25:(part + 1) * 25]:
            archive.writestr(name, data)
    return Response(buffer.getvalue(), media_type='application/zip')


@main.app.get('/test/checkpoint')
def fixture_checkpoint():
    active = main.db.list_active_generation_jobs()
    return [{'id': r['id'], 'conversation_id': r['conversation_id'], 'response_id': r['diagnostics'].get('response_id'),
             'files': len(main.db.list_generated_files(r['conversation_id']))} for r in active]


if __name__ == '__main__':
    uvicorn.run(main.app, host='127.0.0.1', port=int(sys.argv[1]), log_level='warning')
