import contextlib
import io
import json
import threading
from email.parser import BytesParser
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from openai import OpenAI

from app import file_transfers, provider
from app.upload_session import UploadSession, UploadInterrupted
from app.response_stream import ResumableResponseStream
from test_response_recovery import app_client, response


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


def _sdk_client(endpoint, handler):
    return OpenAI(api_key=endpoint.api_key, base_url=endpoint.base_url, max_retries=0,
                  http_client=httpx.Client(transport=httpx.MockTransport(handler)))


def _multipart_file(request):
    body = f"Content-Type: {request.headers['content-type']}\r\n\r\n".encode() + request.content
    message = BytesParser().parsebytes(body)
    part = next(p for p in message.walk() if p.get_param("name", header="content-disposition") == "file")
    return part.get_filename(), part.get_payload(decode=True)


def _file_result(file_id, name, data):
    return {"id": file_id, "object": "file", "filename": name, "bytes": len(data),
            "created_at": 1, "purpose": "assistants"}


@pytest.mark.parametrize("ordinary_count, upload_status, assembly", [
    (5, 500, "normal"), (49, 408, "normal"), (0, 408, "bad_part"),
    (0, 408, "late_logs"), (0, 408, "missing_logs"), (0, 408, "missing_part"),
    (0, 408, "content_filter"), (49, 408, "staged"),
])
def test_large_file_is_verified_before_use(app_client, monkeypatch, tmp_path, ordinary_count, upload_status, assembly):
    main, client = app_client
    staged = assembly == "staged"
    if not staged:
        monkeypatch.setattr(file_transfers, "WORKING_CONTAINER_FILES", 1)
    monkeypatch.setattr(main, "FILE_EXPORT_PREFLIGHT_MODE", "off")
    monkeypatch.setattr(file_transfers, "PART_BYTES", 10)
    archive_name = "dataset.zip"
    data = b"the exact bytes of the input archive"
    chat_id = client.post("/api/conversations", json={}).json()["id"]
    inputs = [("files", (f"input-{index}.zip", b"short", "application/zip")) for index in range(ordinary_count)]
    inputs.append(("files", (archive_name, data, "application/zip")))
    response_upload = client.post(f"/api/conversations/{chat_id}/attachments", files=inputs)
    assert response_upload.status_code == 200
    rows = response_upload.json()
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    requests, seed_lists, copied, file_objects = [], [], [], {}
    mounts = {}
    loaders = []
    responses = []
    stored_preparations = {}
    omitted_mounts = set()

    def mount(file_id):
        name, content = file_objects[file_id]
        path = sandbox / f"{file_id}-{name}"
        if assembly == "missing_part" and name.endswith("-002.zip") and file_id not in omitted_mounts:
            omitted_mounts.add(file_id)
        else:
            path.write_bytes(content)
        row = {"id": "cfile-" + file_id, "object": "container.file", "container_id": "cntr-test",
               "created_at": 1, "bytes": len(content), "path": "/mnt/data/" + path.name, "source": "user"}
        mounts[row["id"]] = (path, row)
        return row

    for index, row in enumerate(rows[:-1]):
        file_id = f"file-input-{index}"
        main.db.set_provider_file(row["id"], "azure-openai", file_id)
        file_objects[file_id] = (row["original_name"], b"short")

    def handle(req):
        assert req.url.host == "example-resource.openai.azure.com"
        path = req.url.path
        requests.append((req.method, path))
        if path == "/openai/v1/files" and req.method == "POST":
            name, body = _multipart_file(req)
            if name == archive_name:
                assert body == data
                return httpx.Response(upload_status, json={"error": {"code": "Timeout", "message": "Timed out"}},
                                      headers={"apim-request-id": "whole-file-timeout"})
            assert name.startswith("transport-") and name.endswith(".zip")
            file_id = f"file-part-{len(file_objects)}"
            file_objects[file_id] = (name, b"corrupt" if assembly == "bad_part" else body)
            return httpx.Response(200, json=_file_result(file_id, name, body))
        if path == "/openai/v1/containers" and req.method == "POST":
            args = json.loads(req.content)
            seed_lists.append(args["file_ids"])
            assert len(args["file_ids"]) <= 50
            for file_id in args["file_ids"]:
                mount(file_id)
            return httpx.Response(200, json={"id": "cntr-test", "object": "container", "name": args["name"],
                                              "created_at": 1, "status": "running"})
        if path == "/openai/v1/containers/cntr-test/files":
            if req.method == "POST":
                if req.headers.get("content-type", "").startswith("multipart/form-data"):
                    assert staged
                    name, code = _multipart_file(req)
                    assert name.startswith("chat-input-rebuild-") and name.endswith(".py")
                    loaders.append(name)
                    code = code.replace(b"/tmp/chat-inputs", str(tmp_path / "work" / "chat-inputs").encode())
                    file_objects["file-loader"] = (name, code.replace(b"/mnt/data", str(sandbox).encode()))
                    return httpx.Response(200, json=mount("file-loader"))
                file_id = json.loads(req.content)["file_id"]
                copied.append(file_id)
                return httpx.Response(200, json=mount(file_id))
            return httpx.Response(200, json={"object": "list", "data": [row for _, row in mounts.values()],
                                             "first_id": None, "last_id": None, "has_more": False})
        if req.method == "DELETE" and path.startswith("/openai/v1/containers/cntr-test"):
            if "/files/" in path:
                part_path, _ = mounts.pop(path.rsplit("/", 1)[-1])
                assert "transport-" in part_path.name
                part_path.unlink(missing_ok=True)
            return httpx.Response(204)
        if req.method == "GET" and path.startswith("/openai/v1/responses/"):
            rid = path.rsplit("/", 1)[-1]
            if rid in stored_preparations:
                assert any(value == "code_interpreter_call.outputs" for _, value in req.url.params.multi_items())
                return httpx.Response(200, json=stored_preparations[rid])
            return httpx.Response(200, json=response(text="Read the original file.", rid="resp-main").model_dump())
        assert path == "/openai/v1/responses" and req.method == "POST"
        body = json.loads(req.content)
        responses.append(body)
        assert body["tools"][0] == {"type": "code_interpreter", "container": "cntr-test"}
        if isinstance(body["input"], str):
            assert not staged
            script = body["input"].split("```python\n", 1)[1].split("```", 1)[0]
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                exec(script.replace("/mnt/data", str(sandbox)), {})
            filtered = assembly == "content_filter"
            rid = f"resp-prep-{len(responses)}"
            raw = response("incomplete" if filtered else "completed", "Prepared the inputs.", rid=rid,
                           reason="content_filter" if filtered else None).model_dump()
            raw["output"].insert(0, {"id": "ci-prep", "type": "code_interpreter_call", "code": script,
                "status": "completed", "container_id": "cntr-test", "outputs": [{"type": "logs", "logs": out.getvalue()}]})
            saved = json.loads(json.dumps(raw))
            if len(responses) == 1 and assembly in {"late_logs", "missing_logs"}:
                raw["output"][0]["outputs"] = None
                assert len(list(sandbox.glob("*transport-*.zip"))) == 4
            stored_preparations[rid] = raw if assembly == "missing_logs" else saved
            return httpx.Response(200, json=raw)
        assert not any(file_id in req.content.decode() for file_id in file_objects if file_id.startswith("file-part-"))
        if staged:
            assert len(loaders) == 1 and loaders[0] in body["instructions"]
            assert not (sandbox / "chat-inputs").exists()
            assert "once the input loader completes successfully" in req.content.decode()
            setup = body["instructions"].split("```python\n", 1)[1].split("```", 1)[0]
            with contextlib.redirect_stdout(io.StringIO()) as emitted:
                exec(setup.replace("/mnt/data", str(sandbox)), {})
            assert emitted.getvalue().splitlines()[-1] == "CHAT_INPUTS_READY"
        input_root = tmp_path / "work" if staged else sandbox
        restored = list((input_root / "chat-inputs").glob(f"*/{archive_name}"))
        assert len(restored) == 1 and restored[0].read_bytes() == data
        if staged:
            assert not (sandbox / "chat-inputs").exists()
            assert len(list(sandbox.glob("*transport-*.zip"))) == 4
            restored[0].unlink()
            with contextlib.redirect_stdout(io.StringIO()):
                exec(setup.replace("/mnt/data", str(sandbox)), {})
            assert restored[0].read_bytes() == data
        else:
            assert not list(sandbox.glob("*transport-*.zip"))
        provider_root = "/tmp" if staged else "/mnt/data"
        assert f"{provider_root}/{restored[0].relative_to(input_root).as_posix()}" in req.content.decode()
        final = response(text="Read the original file.", rid="resp-main").model_dump()
        if body.get("stream"):
            event = {"type": "response.completed", "sequence_number": 0, "response": final}
            return httpx.Response(200, headers={"content-type": "text/event-stream"},
                                  content=("data: " + json.dumps(event) + "\n\n").encode())
        return httpx.Response(200, json=final)

    make_client = lambda endpoint: _sdk_client(endpoint, handle)
    monkeypatch.setattr(provider, "make_client", make_client)
    monkeypatch.setattr(main, "make_client", make_client)
    started = client.post(f"/api/conversations/{chat_id}/messages/start", json={"content": "Read it",
        "model_id": "test-model", "attachment_ids": [row["id"] for row in rows]})
    assert started.status_code == 202
    job = main._generations[started.json()["generation"]["id"]]
    assert job.wait(5)
    original = main.db.get_attachment(rows[-1]["id"])
    assert (main.UPLOAD_DIR / original["stored_name"]).read_bytes() == data
    transfer = file_transfers.decode_transfer(original["provider_files"]["azure-openai"])
    assert transfer and len(transfer.file_ids) == 4
    assert len(seed_lists) == 1
    assert len(seed_lists[0]) == min(50, ordinary_count + 4)
    assert len(copied) == max(0, ordinary_count + 4 - 50) + (assembly == "missing_part")
    assert not any("/uploads" in path for _, path in requests)
    assert requests.count(("POST", "/openai/v1/files")) == 5
    diagnostic = client.get(f"/api/generations/{job.id}/diagnostics").json()
    assembly_transfers = [row for row in diagnostic["file_transfers"] if row["operation"] == "assemble_file"]
    if staged:
        assert job.status == "completed" and len(responses) == 1
        assert not assembly_transfers
        assert diagnostic["files"]["assembly_mode"] == "in_analysis"
        assert [row["status"] for row in diagnostic["file_transfers"] if row["operation"] == "stage_file"] == [
            "mounting", "staged"]
    elif assembly in {"bad_part", "content_filter"}:
        assert job.status == "failed" and len(responses) == 1
        assert ("DELETE", "/openai/v1/containers/cntr-test") in requests
        assert diagnostic["phase"] == "assembling_files" and not diagnostic["response_create_started"]
        assert assembly_transfers[-1]["reason"] == assembly
        assert assembly_transfers[-1]["response_id"] == "resp-prep-1"
        assert "not submitted for analysis" in main.db.list_messages(chat_id)[-1]["content"]
    else:
        retried = assembly in {"missing_logs", "missing_part"}
        assert job.status == "completed" and len(responses) == 2 + retried
        assert assembly_transfers[-1]["status"] == "verified"
        assert assembly_transfers[-1]["attempt"] == 1 + retried
        assert diagnostic["active_transfer"] is None
        assert requests.count(("GET", "/openai/v1/responses/resp-prep-1")) == (
            assembly in {"late_logs", "missing_logs"})
        if assembly == "missing_part":
            assert copied == [transfer.file_ids[1]]


def test_chunk_upload_reuses_completed_parts_after_failure(tmp_path, monkeypatch):
    source = tmp_path / "data.zip"
    source.write_bytes(b"archive content")
    endpoint = SimpleNamespace(id="mock", api_key="test", base_url="https://example.invalid/openai/v1/")
    monkeypatch.setattr(file_transfers, "PART_BYTES", 5)
    posted, checked = [], []
    failed = True

    def handle(req):
        if req.method == "GET":
            checked.append(req.url.path.rsplit("/", 1)[-1])
            return httpx.Response(200, json=_file_result("file-part-1", posted[0], b"first part"))
        name, body = _multipart_file(req)
        if name == source.name:
            return httpx.Response(408, json={"error": {"code": "Timeout", "message": "Timed out"}})
        if failed and len(posted) == 1:
            return httpx.Response(400, json={"error": {"code": "BadPart", "message": "Part upload rejected"}})
        posted.append(name)
        return httpx.Response(200, json=_file_result(f"file-part-{len(posted)}", name, body))

    monkeypatch.setattr(provider, "make_client", lambda endpoint: _sdk_client(endpoint, handle))
    cache = tmp_path / "parts"
    with pytest.raises(Exception, match="Part upload rejected"):
        provider.upload_file(endpoint, source, source.name, cache_dir=cache)
    failed = False
    transfer = file_transfers.decode_transfer(provider.upload_file(endpoint, source, source.name, cache_dir=cache))
    assert checked == ["file-part-1"]
    assert len(posted) == 3 and len(set(posted)) == 3
    assert transfer.file_ids == ("file-part-1", "file-part-2", "file-part-3")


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
