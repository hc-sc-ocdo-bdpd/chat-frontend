"""Use the real database, queue, ASGI routes and HTTP encoder with a fake Foundry."""

import json
import time
import uuid
from contextlib import contextmanager

import httpx
from fastapi.testclient import TestClient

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
                json=(
                    {"id": "resp_001", "status": "in_progress"}
                    if self.wait
                    else self.result
                ),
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
