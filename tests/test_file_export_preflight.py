import json
from pathlib import Path
from types import SimpleNamespace
from contextlib import nullcontext

import httpx
import pytest

from app.provider import build_response_arguments
from test_file_capture_recovery import connect
from test_response_recovery import app_client, response


class PreflightClient:
    def __init__(self):
        self.probe_path = None
        self.containers = SimpleNamespace(
            create=self._create_container,
            files=SimpleNamespace(list=self._list_files),
        )
        self.responses = SimpleNamespace(create=self._create_response)

    def with_options(self, **_kwargs):
        return self

    def close(self):
        pass

    def _create_container(self, **kwargs):
        assert kwargs["file_ids"] == ["file-a", "file-b"]
        return SimpleNamespace(id="cntr-preflight")

    def _create_response(self, **kwargs):
        assert "background" not in kwargs
        assert "stream" not in kwargs
        assert kwargs["tools"] == [{"type": "code_interpreter", "container": "cntr-preflight"}]
        assert kwargs["tool_choice"] == {"type": "code_interpreter"}
        marker = "Write exactly this ASCII text to "
        start = kwargs["input"].index(marker) + len(marker)
        self.probe_path = kwargs["input"][start:].split(":", 1)[0]
        raw = {
            "id": "resp-probe",
            "status": "completed",
            "output": [
                {"type": "code_interpreter_call", "container_id": "cntr-preflight", "status": "completed"},
                {"type": "message", "content": [{"type": "output_text", "text": f"[probe](sandbox:{self.probe_path})", "annotations": [
                    {"type": "container_file_citation", "container_id": "cntr-preflight", "file_id": "cfile-probe", "filename": Path(self.probe_path).name}
                ]}]},
            ],
        }
        return SimpleNamespace(id="resp-probe", model_dump=lambda: raw)

    def _list_files(self, container_id, **_kwargs):
        assert container_id == "cntr-preflight"
        rows = [
            SimpleNamespace(id="file-a", path="/mnt/data/input-a.zip", source="user", bytes=10, created_at=1),
            SimpleNamespace(id="file-b", path="/mnt/data/input-b.zip", source="user", bytes=10, created_at=1),
        ]
        if self.probe_path:
            rows.append(SimpleNamespace(id="cfile-probe", path=self.probe_path, source="assistant", bytes=33, created_at=2))
        return rows


def test_build_response_arguments_can_pin_explicit_container():
    args = build_response_arguments(
        model=SimpleNamespace(deployment="model"),
        input_payload="hello",
        instructions="help",
        reasoning_effort="medium",
        verbosity="medium",
        max_output_tokens=1024,
        use_code_interpreter=True,
        provider_file_ids=["file-a"],
        use_web_search=False,
        research_depth="thorough",
        web_allowed_domains=[],
        web_blocked_domains=[],
        previous_response_id=None,
        stream=True,
        container_id="cntr-fixed",
    )
    assert args["tools"][0] == {"type": "code_interpreter", "container": "cntr-fixed"}
    assert args["background"] is False
    assert args["stream"] is True


def test_preflight_proves_real_download_before_expensive_response(app_client, monkeypatch):
    main, _client = app_client
    fake = PreflightClient()
    monkeypatch.setattr(main, "make_client", lambda _endpoint: fake)

    def download(_endpoint, container_id, file_id):
        assert container_id == "cntr-preflight"
        assert file_id == "cfile-probe"
        # Extract the nonce from the generated path/prompt convention. The helper
        # only requires that the downloaded bytes contain the nonce.
        nonce = Path(fake.probe_path).stem.rsplit("_", 1)[-1]
        # probe_path uses the first 12 chars; recover the full nonce from response
        # isn't necessary for this mock, so inspect helper by returning the text
        # captured from its prompt instead.
        raise AssertionError("download should be patched below")

    # Patch at the helper boundary and return the nonce found in the prompt via
    # a lightweight response object after response creation.
    def verified_download(_endpoint, container_id, file_id):
        assert container_id == "cntr-preflight" and file_id == "cfile-probe"
        # The helper's response prompt contains a 32-char nonce. Find it from the
        # fake's last generated response path prefix is insufficient, so return a
        # body containing every hex string would be overbroad. Capture it by
        # wrapping response creation instead.
        return httpx.Response(200, content=fake.nonce.encode("ascii") + b"\n")

    original_create = fake._create_response
    def capture_create(**kwargs):
        import re
        fake.nonce = re.search(r"ASCII text to .*?: ([0-9a-f]{32})\\n", kwargs["input"]).group(1)
        return original_create(**kwargs)
    fake.responses.create = capture_create
    monkeypatch.setattr(main, "download_generated_file", verified_download)

    endpoint, model = main.get_endpoint_and_model("azure-openai", "test-model")
    result = main._preflight_code_interpreter_container(
        endpoint, model, ["file-a", "file-b"], "generation-123"
    )
    assert result["status"] == "passed"
    assert result["container_id"] == "cntr-preflight"
    assert result["probe_file_id"] == "cfile-probe"
    assert {"file-a", "file-b", "cfile-probe"}.issubset(set(result["baseline_file_ids"]))


@pytest.mark.parametrize("mode,fresh,with_input", [
    ("auto", False, False),
    ("auto", True, False),
    ("off", True, True),
])
def test_followup_skips_optional_download_probe(app_client, monkeypatch, mode, fresh, with_input):
    main, client = app_client
    monkeypatch.setattr(main, "FILE_EXPORT_PREFLIGHT_MODE", mode)
    calls = []
    terminal = response(text="42", rid="resp-followup").model_dump()
    terminal["output"].insert(0, {
        "type": "code_interpreter_call", "id": "ci-followup", "status": "completed",
        "container_id": "cntr-followup", "code": "print(2 * 21)",
        "outputs": [{"type": "logs", "logs": "42\n"}],
    })

    def azure(request):
        if request.method == "GET" and request.url.path.endswith("/responses/resp-followup"):
            return httpx.Response(200, json=terminal)
        if request.method != "POST" or not request.url.path.endswith("/responses"):
            raise httpx.ConnectError("Connection error during download probe", request=request)
        body = json.loads(request.content)
        if not body.get("stream"):
            raise httpx.ConnectError("Connection error during download probe", request=request)
        calls.append(body)
        event = {"type": "response.completed", "sequence_number": 0, "response": terminal}
        return httpx.Response(200, headers={"content-type": "text/event-stream"},
                              content=f"data: {json.dumps(event)}\n\n")

    connect(monkeypatch, main, azure)
    chat_id = client.post("/api/conversations", json={}).json()["id"]
    main.db.add_message(chat_id, "assistant", "The previous total was 21.", {})
    main.db.update_conversation(chat_id, previous_response_id="resp-previous",
                                previous_endpoint_id="azure-openai", previous_model_id="test-model")
    attachment_ids = []
    if with_input:
        uploaded = client.post(f"/api/conversations/{chat_id}/attachments",
                               files={"files": ("totals.txt", b"21", "text/plain")})
        assert uploaded.status_code == 200
        attachment_ids = [uploaded.json()[0]["id"]]
        main.db.set_provider_file(attachment_ids[0], "azure-openai", "file-totals")
    started = client.post(f"/api/conversations/{chat_id}/messages/start", json={
        "content": "Double the previous total.",
        "model_id": "test-model", "reasoning_effort": "max", "verbosity": "high",
        "max_output_tokens": 128000, "use_code_interpreter": True, "use_web_search": True,
        "fresh_code_interpreter": fresh,
        "attachment_ids": attachment_ids,
    })
    assert started.status_code == 202
    job = main._generations[started.json()["generation"]["id"]]
    assert job.wait(5) and job.status == "completed"
    assert len(calls) == 1
    request = calls[0]
    assert request.get("previous_response_id") == (None if fresh else "resp-previous")
    container = {"type": "auto", "memory_limit": "4g"}
    if with_input:
        container["file_ids"] = ["file-totals"]
    assert request["tools"][0] == {"type": "code_interpreter", "container": container}
    assert request["reasoning"]["effort"] == "max"
    assert request["max_output_tokens"] == 128000
    reply = client.get(f"/api/conversations/{chat_id}").json()["messages"][-1]
    assert reply["content"] == "42"
    diagnostics = client.get(reply["metadata"]["diagnostics_url"]).json()
    assert "file_export_preflight" not in diagnostics
    assert diagnostics["response_id"] == "resp-followup"
