"""Use the real database, queue, ASGI routes and HTTP encoder with a fake Foundry."""

import io
import json
import sqlite3
import time
import uuid
import zipfile
from contextlib import contextmanager

import httpx
import pytest
from fastapi.testclient import TestClient

from app.attachments import clean
from app.config import load
from app.main import create_app

ENV = {
    "AZURE_OPENAI_BASE_URL": "https://west.openai.azure.com/openai/v1/",
    "AZURE_OPENAI_API_KEY": "must-stay-secret",
    "AZURE_OPENAI_DEPLOYMENT_1": "my-alias",
    "AZURE_OPENAI_MODEL_1": "gpt-6.3-astra",
    "AZURE_OPENAI_DEPLOYMENT_2": "gpt-6.2-sol",
    "AZURE_OPENAI_DEPLOYMENT_3": "gpt-6.1-terra",
    "AZURE_OPENAI_DEPLOYMENT_4": "unknown",
}


def answer(text="Done", annotations=None, **kwargs):
    return {
        "id": "resp_001",
        "status": "completed",
        "output": [
            {
                "type": "message",
                "role": "assistant",
                "content": [
                    {
                        "type": "output_text",
                        "text": text,
                        "annotations": annotations or [],
                    }
                ],
            }
        ],
        **kwargs,
    }


class Foundry:
    def __init__(self):
        self.created = []
        self.uploads = []
        self.gets = []
        self.cancels = 0
        self.assets = {}
        self.result = answer()
        self.stream = None
        self.wait = False
        self.fail_start = False
        self.listing = []
        self.fail_get = 0

    def __call__(self, req):
        assert req.headers["api-key"] == ENV["AZURE_OPENAI_API_KEY"]
        assert req.url.host == "west.openai.azure.com"
        path = req.url.path.removeprefix("/openai/v1/")
        if path == "responses" and req.method == "POST":
            self.created.append(json.loads(req.content))
            if self.fail_start:
                raise httpx.ReadTimeout("Request timed out")
            if self.stream is not None:
                return httpx.Response(
                    200,
                    headers={"content-type": "text/event-stream; charset=utf-8"},
                    content=self.stream,
                )
            return httpx.Response(200, json={"id": "resp_001", "status": "queued"})
        if path == "responses/resp_001/cancel" and req.method == "POST":
            self.cancels += 1
            return httpx.Response(200, json={"id": "resp_001", "status": "cancelled"})
        if path == "responses/resp_001":
            self.gets.append(path)
            if self.fail_get:
                self.fail_get -= 1
                return httpx.Response(503)
            return httpx.Response(
                200,
                json={"id": "resp_001", "status": "in_progress"}
                if self.wait
                else self.result,
            )
        if path == "files" and req.method == "POST":
            self.uploads.append(req.content)
            return httpx.Response(200, json={"id": f"file-{len(self.uploads)}"})
        if path == "containers/cntr/files":
            return httpx.Response(200, json={"data": self.listing, "has_more": False})
        if path in self.assets:
            return httpx.Response(200, content=self.assets[path])
        return httpx.Response(404, json={"error": {"message": "Not available"}})


@contextmanager
def running(tmp_path, fake, **env):
    config = load({**ENV, **env, "APP_DATA_DIR": str(tmp_path)})
    app = create_app(config, httpx.MockTransport(fake))
    with TestClient(app, headers={"X-Chat": "1"}) as client:
        app.state.runner.poll_seconds = 0.02
        app.state.runner.delays = (0, 0.02)
        yield client


@pytest.fixture
def fake():
    return Foundry()


@pytest.fixture
def client(tmp_path, fake):
    with running(tmp_path, fake) as c:
        yield c


def post(client, **changes):
    value = {
        "id": uuid.uuid4().hex,
        "prompt": "Hello",
        "model": "my-alias",
        "options": {},
        **changes,
    }
    return client.post("/api/turns", json=value)


def send(client, **data):
    r = post(client, **data)
    assert r.status_code == 200, r.text
    return r.json()["chat"]


def wait_for(client, chat, state="completed", saved=True):
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        data = client.get("/api/chats/" + chat).json()
        if data["turns"][-1]["state"] == state and (
            not saved or all(f["status"] != "saving" for f in data["files"])
        ):
            return data
        time.sleep(0.015)
    raise AssertionError(data)


def upload(c, name="input.csv", content=b"a,b\n1,2\n"):
    r = c.post("/api/files", params={"name": name}, content=content)
    assert r.status_code == 200, r.text
    return r.json()["id"]


def test_config_secret_and_legacy_overrides(client):
    r = client.get("/api/home")
    assert ENV["AZURE_OPENAI_API_KEY"] not in r.text and "west.openai" not in r.text
    astra, sol, terra, basic = r.json()["models"]
    assert astra["persistent"] and not astra["pro"]
    assert sol["pro"] and "none" not in sol["efforts"] and not sol["persistent"]
    assert "none" in terra["efforts"] and not basic["efforts"]
    dep = load(
        {
            **ENV,
            "AZURE_OPENAI_REASONING_EFFORTS_1": "auto,none,medium,high",
            "AZURE_OPENAI_BASE_URL_1": "https://test.services.ai.azure.com",
        }
    ).deployments["my-alias"]
    assert (
        dep.model.efforts == ["medium", "high"]
        and dep.url == "https://test.services.ai.azure.com/openai/v1/"
    )


@pytest.mark.parametrize(
    "model,options",
    [
        ("gpt-6.2-sol", {"persistent": True}),
        ("my-alias", {"persistent": True, "effort": "max"}),
        ("my-alias", {"pro": True}),
        ("my-alias", {"effort": "none"}),
        ("my-alias", {"limit": 128001}),
        ("unknown", {"verbosity": "high"}),
        ("unknown", {"code": True}),
        ("my-alias", {"temperature": 0.5}),
    ],
)
def test_incompatible_settings_never_sent(client, fake, model, options):
    assert post(client, model=model, options=options).status_code == 422
    assert not fake.created


def test_persistent_is_one_turn(client, fake):
    fake.result["output"].insert(
        0, {"type": "reasoning_deadline", "deadline": "2026-12-18T00:00:00Z"}
    )
    chat = send(client, options={"persistent": True})
    t = wait_for(client, chat)["turns"][0]
    assert t["deadline"] == "2026-12-18T00:00:00Z"
    body = fake.created[0]
    assert (
        body["model"] == "my-alias"
        and body["store"]
        and body["background"]
        and not body["stream"]
    )
    assert body["reasoning"] == {"experimental": {"persistent": {"deadline": "24h"}}}
    assert body["tools"] == [{"type": "clock"}]
    assert (
        not {
            "truncation",
            "max_output_tokens",
            "text",
            "conversation",
            "temperature",
            "service_tier",
        }
        & body.keys()
    )
    send(
        client,
        chat=chat,
        prompt="Follow up",
        options={"effort": "low", "verbosity": "low", "search": True, "limit": 64000},
    )
    wait_for(client, chat)
    follow = fake.created[1]
    assert follow["reasoning"] == {"effort": "low"} and follow["stream"]
    assert (
        follow["text"] == {"verbosity": "low"} and follow["max_output_tokens"] == 64000
    )
    assert follow["tools"] == [{"type": "web_search"}]
    assert (
        follow["input"][1] == {"role": "assistant", "content": "Done"}
        and "previous_response_id" not in follow
    )


def test_basic_sends_minimal_body(client, fake):
    wait_for(client, send(client, model="unknown"))
    assert set(fake.created[0]) == {
        "model",
        "input",
        "store",
        "background",
        "stream",
        "instructions",
    }


def test_pro_profile(client, fake):
    wait_for(
        client,
        send(client, model="gpt-6.2-sol", options={"effort": "high", "pro": True}),
    )
    assert fake.created[0]["reasoning"] == {"effort": "high", "mode": "pro"}


def test_dropped_stream_recovers_by_get_only(client, fake):
    fake.stream = b':ping\r\n\r\ndata: {"type":"response.created","response":{"id":"resp_001","status":"in_progress"}}\r\n\r\ndata: {"type":"response.output_text.delta","delta":"A"}\n\n'
    fake.fail_get = 2
    fake.result = answer("A complete answer")
    key = uuid.uuid4().hex
    chat = send(client, id=key)
    assert send(client, id=key) == chat
    result = wait_for(client, chat)
    assert result["turns"][0]["answer"] == "A complete answer"
    assert len(fake.created) == 1 and len(fake.gets) == 3


def test_incomplete_is_not_success(client, fake):
    fake.result = answer(
        "Partial",
        status="incomplete",
        incomplete_details={"reason": "max_output_tokens"},
    )
    data = wait_for(client, send(client), "incomplete")
    assert "output limit" in data["turns"][0]["error"]
    assert data["turns"][0]["answer"] == "Partial" and len(fake.created) == 1


def test_ambiguous_submit_is_not_retried(client, fake):
    fake.fail_start = True
    data = wait_for(client, send(client), "interrupted")
    assert len(fake.created) == 1 and not data["turns"][0]["recoverable"]
    assert "No second request" in data["turns"][0]["error"]


def test_stop_guards_and_cancels(client, fake):
    fake.wait = True
    chat = send(client)
    t = wait_for(client, chat, "running")["turns"][0]
    assert post(client, chat=chat).status_code == 409
    assert client.delete("/api/chats/" + chat).status_code == 409
    client.post("/api/turns/" + t["id"] + "/stop").raise_for_status()
    wait_for(client, chat, "cancelled")
    assert fake.cancels == 1 and len(fake.created) == 1


def test_restart_continues_same_response(tmp_path, fake):
    fake.wait = True
    with running(tmp_path, fake) as c:
        chat = send(c, options={"persistent": True})
        wait_for(c, chat, "running")
    fake.wait = False
    with running(tmp_path, fake) as c:
        assert wait_for(c, chat)["turns"][0]["answer"] == "Done"
    assert len(fake.created) == 1


def test_files_routing_limits_and_history(client, fake):
    files = [
        upload(client, n)
        for n in ["demo.png", "book.pdf", "table.xlsx", "project.zip", "script.rs"]
    ]
    chat = send(client, files=files, options={"code": True})
    wait_for(client, chat)
    req = fake.created[0]
    assert all(b"assistants" in f for f in fake.uploads)
    assert [p["type"] for p in req["input"][-1]["content"]] == [
        "input_image",
        "input_file",
        "input_text",
        "input_text",
        "input_text",
    ]
    ids = req["tools"][0]["container"]["file_ids"]
    assert ids == ["file-3", "file-4", "file-5"]
    assert b"attachments.zip" in fake.uploads[4]
    assert client.get("/api/files/" + files[0]).content == b"a,b\n1,2\n"
    assert post(client, files=[files[0]]).status_code == 400
    client.patch("/api/files/" + files[2], json={"active": False}).raise_for_status()
    wait_for(client, send(client, chat=chat, options={"code": True}))
    assert "file-3" not in fake.created[1]["tools"][0]["container"]["file_ids"]
    assert client.delete("/api/chats/" + chat).is_success
    assert not client.get("/api/library").json()


def test_large_batch_is_bundled(client, fake):
    ids = [upload(client, "test.csv") for _ in range(51)]
    wait_for(client, send(client, options={"code": True}, files=ids))
    assert len(fake.uploads) == 1 and b"test (51).csv" in fake.uploads[0]
    assert fake.created[0]["tools"][0]["container"]["file_ids"] == ["file-1"]


def test_project_context_and_search(client, fake):
    file = upload(client, "notes.txt", b"project-file")
    project = client.post(
        "/api/projects",
        json={"name": "Project", "instructions": "Use bullet points", "files": [file]},
    ).json()["id"]
    chat = send(client, project=project, prompt="Find this")
    wait_for(client, chat)
    assert "Use bullet points" in fake.created[0]["instructions"]
    assert "project-file" in str(fake.created[0]["input"])
    assert client.get("/api/search?q=find").json()[0]["id"] == chat
    assert client.delete("/api/projects/" + project).is_success
    assert client.get("/api/chats/" + chat).json()["project"] is None


def test_retain_cited_and_uncited_without_external_download(client, fake):
    fake.result = answer(
        "[A](sandbox:/mnt/data/a.csv) [B](sandbox:/mnt/data/report%20two.pdf)",
        [
            {
                "type": "container_file_citation",
                "filename": "a.csv",
                "container_id": "cntr",
                "file_id": "cfile_1",
            },
            {"type": "url_citation", "title": "Source", "url": "https://example.org"},
        ],
    )
    fake.assets = {
        "containers/cntr/files/cfile_1/content": b"one",
        "containers/cntr/files/cfile_2/content": b"two",
    }
    fake.listing = [
        {
            "id": "cfile_2",
            "path": "/mnt/data/report two.pdf",
            "source": "assistant",
            "bytes": 3,
        }
    ]
    chat = send(client, options={"code": True})
    data = wait_for(client, chat)
    assert len(data["files"]) == 2 and len(data["turns"][0]["refs"]) == 1
    fake.assets.clear()
    archive = client.get("/api/turns/" + data["turns"][0]["id"] + "/archive")
    with zipfile.ZipFile(io.BytesIO(archive.content)) as zip:
        assert zip.read("a.csv") == b"one"
        assert zip.read("report two.pdf") == b"two"


def test_retry_file_never_regenerates(client, fake):
    fake.result = answer(
        "File",
        [
            {
                "type": "container_file_citation",
                "filename": "test.bin",
                "container_id": "cntr",
                "file_id": "out",
            }
        ],
    )
    chat = send(client, options={"code": True})
    file = wait_for(client, chat)["files"][0]
    assert file["status"] == "failed"
    fake.assets["containers/cntr/files/out/content"] = b"real data"
    client.post("/api/files/" + file["id"] + "/retry").raise_for_status()
    wait_for(client, chat)
    assert client.get("/api/files/" + file["id"]).content == b"real data"
    assert len(fake.created) == 1


def test_security_boundaries(client):
    assert (
        client.post(
            "/api/files?name=x",
            headers={"Origin": "https://other.example"},
            content=b"x",
        ).status_code
        == 403
    )
    assert (
        client.post(
            "/api/files?name=x", headers={"X-Chat": "0"}, content=b"x"
        ).status_code
        == 403
    )
    assert clean("../bad\\file\r\n.html") == "file.html"
    id = upload(client, "../../file.html", b"<script>bad</script>")
    r = client.get("/api/files/" + id + "?preview=true")
    assert (
        "attachment" in r.headers["content-disposition"]
        and r.headers["x-content-type-options"] == "nosniff"
    )


def test_legacy_import_once_preserves_old_files(tmp_path, fake):
    (tmp_path / "uploads").mkdir()
    (tmp_path / "uploads" / "file").write_text("test")
    with sqlite3.connect(tmp_path / "app.db") as old:
        old.executescript("""
          CREATE TABLE conversations(id,title,model_id,updated_at,created_at);
          INSERT INTO conversations VALUES('chat','Original','my-alias',2,1);
          CREATE TABLE messages(id,conversation_id,role,content,metadata_json,created_at);
          INSERT INTO messages VALUES('u','chat','user','question','{"attachment_ids":["f"]}',1);
          INSERT INTO messages VALUES('a','chat','assistant','result','{}',2);
          CREATE TABLE attachments(id,conversation_id,stored_name,original_name,size_bytes,created_at);
          INSERT INTO attachments VALUES('f','chat','file','test.txt',4,1);
        """)
    with running(tmp_path, fake) as c:
        data = c.get("/api/chats/chat").json()
        assert (
            data["turns"][0]["answer"] == "result"
            and c.get("/api/files/f").content == b"test"
        )
        c.delete("/api/chats/chat").raise_for_status()
    with running(tmp_path, fake) as c:
        assert not c.get("/api/home").json()["chats"]
    assert (tmp_path / "uploads" / "file").is_file()


def test_late_file_annotation_uses_same_stored_response(client, fake):
    initial = answer("[Notes](sandbox:/mnt/data/notes.txt)")
    fake.stream = (
        "data: "
        + json.dumps({"type": "response.completed", "response": initial})
        + "\n\n"
    ).encode()
    fake.result = answer(
        "[Notes](sandbox:/mnt/data/notes.txt)",
        [
            {
                "type": "container_file_citation",
                "file_id": "out",
                "container_id": "cntr",
                "filename": "notes.txt",
            }
        ],
    )
    fake.assets["containers/cntr/files/out/content"] = b"test"
    file = wait_for(client, send(client, options={"code": True}))["files"][0]
    assert (
        file["status"] == "ready"
        and len(fake.created) == 1
        and fake.gets == ["responses/resp_001"]
    )


def test_wrong_size_is_never_served(client, fake):
    fake.result = answer("[Notes](sandbox:/mnt/data/notes.txt)")
    fake.result["output"].insert(
        0, {"type": "code_interpreter_call", "container_id": "cntr"}
    )
    fake.listing = [
        {
            "id": "out",
            "path": "/mnt/data/out-notes.txt",
            "source": "assistant",
            "bytes": 12,
        }
    ]
    fake.assets["containers/cntr/files/out/content"] = b"short"
    file = wait_for(client, send(client, options={"code": True}))["files"][0]
    assert file["status"] == "failed" and "ended early" in file["error"]
    assert client.get("/api/files/" + file["id"]).status_code == 409


def test_empty_completion_is_reported(client, fake):
    fake.stream = b'data: {"type":"response.completed","response":{"id":"resp_001","status":"completed","output":[]}}\n\n'
    data = wait_for(client, send(client), "incomplete")
    assert "without a visible answer" in data["turns"][0]["error"]


def test_custom_alias_saved_and_locked_when_explicit(tmp_path, fake):
    mapping = {"model": "unknown", "family": "gpt-6.3-astra"}
    with running(tmp_path, fake) as client:
        data = client.post("/api/profile", json=mapping).json()
        assert data["persistent"] and data["id"] == "unknown"
        assert (
            client.post(
                "/api/profile", json={**mapping, "model": "gpt-6.2-sol"}
            ).status_code
            == 422
        )
        assert (
            client.post("/api/profile", json={**mapping, "family": "xyz"}).status_code
            == 422
        )
    with running(tmp_path, fake) as client:
        wait_for(client, send(client, model="unknown", options={"persistent": True}))
        assert fake.created[0]["model"] == "unknown"
    with running(tmp_path, fake, AZURE_OPENAI_MODEL_4="gpt-6.2-sol") as client:
        assert (
            post(client, model="unknown", options={"persistent": True}).status_code
            == 422
        )


def test_upload_validation_and_atomic_cleanup(tmp_path, fake):
    with running(tmp_path, fake, APP_MAX_UPLOAD_MB="1") as client:
        assert client.post("/api/files?name=test", content=b"").status_code == 400
        assert (
            client.post(
                "/api/files?name=test", content=b"x" * (1024**2 + 1)
            ).status_code
            == 413
        )
        assert not list((tmp_path / "files-v2").iterdir())
        file = upload(client, content=b"x" * 1024**2)
        assert client.get("/api/files/" + file).content == b"x" * 1024**2


def test_sse_failure_is_terminal_and_api_key_redacted(client, fake):
    fake.stream = (
        "data: "
        + json.dumps(
            {
                "type": "response.failed",
                "response": {
                    "id": "resp_001",
                    "status": "failed",
                    "error": {"message": "Invalid " + ENV["AZURE_OPENAI_API_KEY"]},
                },
            }
        )
        + "\n\n"
    ).encode()
    data = wait_for(client, send(client), "failed")
    assert ENV["AZURE_OPENAI_API_KEY"] not in str(data)
    assert len(fake.created) == 1 and not fake.gets


def test_untrusted_connection_gives_actionable_message(tmp_path):
    def untrusted(req):
        raise httpx.ConnectError("[SSL: CERTIFICATE_VERIFY_FAILED]", request=req)

    with running(tmp_path, untrusted) as client:
        info = wait_for(client, send(client), "failed")
        message = info["turns"][0]["error"]
        assert "certs/organization.pem" in message
        assert "No response ID" not in message
