import io
import json
import threading
import zipfile
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from openai import OpenAI

from app import provider
from app.upload_session import REASSEMBLE_SOURCE, UploadSession, UploadInterrupted
from app.file_bundles import plan_files
from app.response_stream import ResumableResponseStream
from test_file_bundles import source_files
from test_large_upload import FakeClient
from test_response_recovery import app_client, response


def setup_parts(monkeypatch, client):
    monkeypatch.setattr(provider, "LARGE_FILE_SHARD_THRESHOLD_BYTES", 40)
    monkeypatch.setattr(provider, "LARGE_FILE_SHARD_BYTES", 32)
    monkeypatch.setattr(provider, "make_client", lambda endpoint: client)


def test_interrupted_upload_resumes_and_reconstructs_with_exact_hash(tmp_path, monkeypatch):
    client = FakeClient()
    setup_parts(monkeypatch, client)
    source = tmp_path / "project.zip"
    source.write_bytes(bytes(range(200)))
    cache = tmp_path / "cache"
    endpoint = SimpleNamespace(id="test", base_url="https://endpoint.invalid/")
    original = client.files.create
    def fail_third(**kwargs):
        if len(client.files.created) == 2:
            raise RuntimeError("Disconnected")
        return original(**kwargs)
    client.files.create = fail_third
    with pytest.raises(RuntimeError):
        provider.upload_file(endpoint, source, source.name, cache_dir=cache)
    assert len(client.files.created) == 2
    client.files.create = original
    token = provider.upload_file(endpoint, source, source.name, cache_dir=cache)
    assert len(client.files.created) == 7  # First two parts were not posted again.
    metadata = provider._decode_sharded_file(token)
    container = tmp_path / "container"
    container.mkdir()
    for number, (name, content, purpose) in enumerate(client.files.created):
        # Azure can prepend a different file ID to each part's filename.
        (container / (f"assistant-{number}-" + name)).write_bytes(content)
    namespace = {}
    exec(REASSEMBLE_SOURCE, namespace)
    recovered = namespace["reassemble"](metadata["transfer_id"], str(container))
    assert recovered.read_bytes() == source.read_bytes()
    (container / ("assistant-0-" + client.files.created[0][0])).unlink()
    with pytest.raises(FileNotFoundError, match="Missing transport part"):
        namespace["reassemble"](metadata["transfer_id"], str(container))
    assert recovered.read_bytes() == source.read_bytes()  # No partial overwrite.


def test_corrupt_transport_cannot_overwrite_reconstructed_file(tmp_path):
    namespace = {}
    exec(REASSEMBLE_SOURCE, namespace)
    manifest = dict(transfer_id="abc", original_name="project.zip", sha256="incorrect",
                    size_bytes=3, part_count=1, part_index=0)
    with zipfile.ZipFile(tmp_path / "part.zip", "w") as archive:
        archive.writestr("transport.json", json.dumps(manifest))
        archive.writestr("payload.bin", b"bad")
    (tmp_path / "project.zip").write_bytes(b"existing")
    with pytest.raises(ValueError, match="SHA-256"):
        namespace["reassemble"]("abc", str(tmp_path))
    assert (tmp_path / "project.zip").read_bytes() == b"existing"


def test_file_post_retries_rewind_body_and_report_azure_request_id(monkeypatch):
    requests, progress = [], []
    def handler(request):
        requests.append(request.read())
        if len(requests) == 1:
            return httpx.Response(408, json={"error": {"code": "Timeout", "message": "Timed out"}},
                                  headers={"apim-request-id": "upload-request"})
        return httpx.Response(200, json={"id": "file-one", "object": "file", "bytes": 3,
                                      "created_at": 1, "filename": "a.zip", "purpose": "assistants"})
    client = OpenAI(api_key="test", base_url="https://example.invalid/v1/", max_retries=0,
                    http_client=httpx.Client(transport=httpx.MockTransport(handler)))
    session = UploadSession(on_progress=progress.append)
    monkeypatch.setattr(session.cancel_event, "wait", lambda seconds: False)
    handle = io.BytesIO(b"abc")
    result = session.send(lambda: client.files.create(file=("a.zip", handle), purpose="assistants"), handle)
    assert result.id == "file-one" and len(requests) == 2
    assert all(b"abc" in content for content in requests)
    assert progress[1]["failure"]["apim-request-id"] == "upload-request"
    client.close()


def test_cancel_stops_upload_before_another_post():
    cancel = threading.Event()
    cancel.set()
    session = UploadSession(cancel_event=cancel)
    with pytest.raises(UploadInterrupted):
        session.send(lambda: pytest.fail("unexpected POST"), io.BytesIO(b"a"))


def test_planner_counts_transport_parts_not_only_local_files(tmp_path):
    sources = source_files(tmp_path, 45, kind="attachment")
    def slots(item):
        if isinstance(item, list):
            return 20
        return 12 if item == sources[0] else 1
    planned = plan_files(sources, slot_cost=slots)
    assert sum(slots(item) for item in planned) <= 50
    assert [source for item in planned for source in (item if isinstance(item, list) else [item])] == sources


def test_upload_failure_never_submits_model_and_diagnostics_identify_stage(app_client, monkeypatch):
    main, client = app_client
    conversation = client.post("/api/conversations", json={}).json()
    attachment = client.post(f"/api/conversations/{conversation['id']}/attachments",
                             files={"files": ("data.zip", b"archive", "application/zip")})
    assert attachment.status_code == 200
    requests = []
    def handler(request):
        requests.append(request.url.path)
        return httpx.Response(408, json={"error": {"code": "Timeout", "message": "Timed out"}},
                              headers={"apim-request-id": "file-request"})
    def make_client(endpoint):
        return OpenAI(api_key="test", base_url="https://example.invalid/v1/",
                      http_client=httpx.Client(transport=httpx.MockTransport(handler)))
    monkeypatch.setattr(provider, "make_client", make_client)
    # Only shorten transfer backoff, never mutate the generation cancellation event.
    monkeypatch.setattr(UploadSession, "send", lambda self, op, handle, **kw: _one_attempt(self, op, handle))
    result = client.post(f"/api/conversations/{conversation['id']}/messages/start",
                         json={"content": "Read it", "model_id": "test-model", "attachment_ids": [attachment.json()[0]["id"]]})
    job = main._generations[result.json()["generation"]["id"]]
    assert job.wait(5)
    diagnostic = client.get(f"/api/generations/{job.id}/diagnostics").json()
    assert diagnostic["phase"] == "preparing_files"
    assert diagnostic["response_create_started"] is False
    assert diagnostic["failure"]["apim-request-id"] == "file-request"
    assert requests == ["/v1/files"]
    message = main.db.list_messages(conversation["id"])[-1]
    assert "No model generation was submitted" in message["content"]
    assert "unconfirmed" not in message["content"]


def _one_attempt(session, op, handle):
    session.on_progress({"operation": "file_upload", "status": "uploading", "part": 1, "parts": 1})
    handle.seek(0)
    return op()


def test_background_creation_and_get_timeout_never_repost(monkeypatch):
    requests = []
    def handle(request):
        requests.append((request.method, request.url.path))
        if request.method == "POST":
            payload = json.loads(request.content)
            assert payload["background"] and payload["store"] and payload["stream"]
            created = {"type": "response.created", "sequence_number": 0,
                       "response": response("in_progress", "").model_dump()}
            return httpx.Response(200, content=f"data: {json.dumps(created)}\n\n".encode(),
                                  headers={"content-type": "text/event-stream"})
        if len(requests) == 2:
            return httpx.Response(408, json={"error": {"code": "Timeout", "message": "Gateway timeout"}})
        return httpx.Response(200, json=response("completed", "Recovered").model_dump())
    client = OpenAI(api_key="test", base_url="https://example.invalid/v1/",
                    http_client=httpx.Client(transport=httpx.MockTransport(handle)))
    stream = ResumableResponseStream(client, {"model": "test", "input": "Task", "store": True,
                                             "background": True, "stream": True,
                                             "reasoning": {"effort": "max"}})
    monkeypatch.setattr(stream._stop, "wait", lambda seconds: False)
    assert list(stream)[-1].response.output_text == "Recovered"
    assert [method for method, _ in requests] == ["POST", "GET", "GET"]
    stream.dispose()


def test_polled_tool_files_are_captured_before_terminal_response(app_client, monkeypatch):
    main, client = app_client
    captured = threading.Event()
    calls = []
    item = {"id": "ci-one", "type": "code_interpreter_call", "status": "completed",
            "container_id": "cntr-test", "code": "", "outputs": []}
    saved = SimpleNamespace(output_text="", model_dump=lambda: {"output": [item]})
    def capture(*args, **kwargs):
        calls.append(args[1])
        captured.set()
    monkeypatch.setattr(main, "capture_code_files", capture)
    def stream(**kwargs):
        yield SimpleNamespace(type="app.status", response=saved, label="Running")
        assert captured.wait(2), "Files were not captured until the response ended"
        yield SimpleNamespace(type="app.status", response=saved, label="Running")
        yield SimpleNamespace(type="response.completed", response=response())
    monkeypatch.setattr(main, "stream_response", stream)
    conversation = client.post("/api/conversations", json={}).json()
    started = client.post(f"/api/conversations/{conversation['id']}/messages/start",
                          json={"content": "Build it", "model_id": "test-model"})
    job = main._generations[started.json()["generation"]["id"]]
    assert job.wait(5) and job.status == "completed"
    assert len(calls) == 2  # Initial capture and final scan, without a duplicate poll task.
    assert "cntr-test" in main.db.list_containers(conversation["id"], "azure-openai")
