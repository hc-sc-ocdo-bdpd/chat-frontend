import re
from pathlib import Path
from types import SimpleNamespace

import httpx

from test_response_recovery import app_client, event


class ExportClient:
    def __init__(self):
        self.create_calls = []
        self.export_path = None
        self.closed = False
        self.responses = SimpleNamespace(create=self._create)
        self.containers = SimpleNamespace(files=SimpleNamespace(list=self._list))

    def with_options(self, **_kwargs):
        return self

    def close(self):
        self.closed = True

    def _create(self, **kwargs):
        self.create_calls.append(kwargs)
        assert "background" not in kwargs
        assert "stream" not in kwargs
        assert kwargs["tool_choice"] == "required"
        assert kwargs["tools"] == [{"type": "code_interpreter", "container": "cntr-live"}]
        match = re.search(r"^Export file: (.+)$", kwargs["input"], re.MULTILINE)
        assert match
        self.export_path = match.group(1).strip()
        filename = Path(self.export_path).name
        raw = {
            "id": "resp-export",
            "status": "completed",
            "output": [
                {
                    "id": "ci-export",
                    "type": "code_interpreter_call",
                    "container_id": "cntr-live",
                    "status": "completed",
                    "code": "copy bytes",
                    "outputs": [],
                },
                {
                    "type": "message",
                    "content": [
                        {
                            "type": "output_text",
                            "text": f"[Download](sandbox:{self.export_path})",
                            "annotations": [
                                {
                                    "type": "container_file_citation",
                                    "container_id": "cntr-live",
                                    "file_id": "cfile-export",
                                    "filename": filename,
                                }
                            ],
                        }
                    ],
                },
            ],
        }
        return SimpleNamespace(id="resp-export", model_dump=lambda: raw)

    def _list(self, container_id, **_kwargs):
        assert container_id == "cntr-live"
        if not self.export_path:
            return []
        return [
            SimpleNamespace(
                id="cfile-export",
                path=self.export_path,
                source="assistant",
                bytes=7,
            )
        ]


def terminal_response(text="[Download](sandbox:/mnt/data/result.zip)"):
    raw = {
        "id": "resp-main",
        "status": "completed",
        "output": [
            {
                "id": "ci-main",
                "type": "code_interpreter_call",
                "container_id": "cntr-live",
                "status": "completed",
                "code": "make file",
                "outputs": [],
            },
            {
                "type": "message",
                "role": "assistant",
                "content": [
                    {
                        "type": "output_text",
                        "text": text,
                        "annotations": [],
                    }
                ],
            },
        ],
    }
    return SimpleNamespace(
        id="resp-main",
        status="completed",
        output_text=text,
        model="test-model",
        created_at=1,
        usage=None,
        model_dump=lambda: raw,
    )


def test_forced_export_uses_non_background_response_and_maps_original_path(app_client, monkeypatch):
    main, _client = app_client
    fake = ExportClient()
    monkeypatch.setattr(main, "make_client", lambda _endpoint: fake)
    endpoint, model = main.get_endpoint_and_model("azure-openai", "test-model")

    source, raw = main._export_unpublished_sandbox_file(
        endpoint, model, "cntr-live", "/mnt/data/result.zip"
    )

    assert raw["id"] == "resp-export"
    assert source["container_id"] == "cntr-live"
    assert source["file_id"] == "cfile-export"
    assert source["sandbox_path"] == "/mnt/data/result.zip"
    assert source["filename"] == "result.zip"
    assert len(fake.create_calls) == 1


def test_existing_broken_link_click_forces_export_and_persists(app_client, monkeypatch):
    main, client = app_client
    fake = ExportClient()
    monkeypatch.setattr(main, "make_client", lambda _endpoint: fake)
    monkeypatch.setattr(
        main.artifacts,
        "find_in_history",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(FileNotFoundError("not published")),
    )
    monkeypatch.setattr(
        main,
        "download_generated_file",
        lambda *_args: httpx.Response(200, content=b"ZIPDATA", headers={"content-type": "application/zip"}),
    )

    conversation = client.post("/api/conversations", json={}).json()
    message = main.db.add_message(
        conversation["id"],
        "assistant",
        "[Download](sandbox:/mnt/data/result.zip)",
        {
            "endpoint_id": "azure-openai",
            "model_id": "test-model",
            "response_id": "resp-main",
            "file_capture": {"containers": ["cntr-live"]},
            "generated_files": [],
        },
    )

    result = client.post(
        f"/api/conversations/{conversation['id']}/messages/{message['id']}/files/recover",
        json={"sandbox_path": "/mnt/data/result.zip"},
    )
    assert result.status_code == 200, result.text
    download = result.json()
    assert download["filename"] == "result.zip"
    assert download["sandbox_path"] == "/mnt/data/result.zip"
    assert client.get(download["url"]).content == b"ZIPDATA"
    assert len(fake.create_calls) == 1


def test_future_generation_auto_exports_unpublished_link(app_client, monkeypatch):
    main, client = app_client
    fake = ExportClient()
    monkeypatch.setattr(main, "make_client", lambda _endpoint: fake)
    monkeypatch.setattr(
        main.artifacts,
        "find_in_history",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(FileNotFoundError("not published")),
    )
    monkeypatch.setattr(
        main,
        "download_generated_file",
        lambda *_args: httpx.Response(200, content=b"ZIPDATA", headers={"content-type": "application/zip"}),
    )
    final = terminal_response()
    monkeypatch.setattr(
        main,
        "stream_response",
        lambda **_kwargs: iter([event("response.completed", response=final)]),
    )

    conversation = client.post("/api/conversations", json={}).json()
    started = client.post(
        f"/api/conversations/{conversation['id']}/messages/start",
        json={"content": "Create a downloadable zip", "model_id": "test-model"},
    )
    assert started.status_code == 202
    job = main._generations[started.json()["generation"]["id"]]
    assert job.wait(5)
    assert job.status == "completed"

    message = client.get(f"/api/conversations/{conversation['id']}").json()["messages"][-1]
    generated = message["metadata"]["generated_files"]
    assert len(generated) == 1
    assert generated[0]["filename"] == "result.zip"
    assert generated[0]["sandbox_path"] == "/mnt/data/result.zip"
    assert client.get(generated[0]["url"]).content == b"ZIPDATA"
    assert len(fake.create_calls) == 1
    diagnostics = client.get(message["metadata"]["diagnostics_url"]).json()
    assert diagnostics["file_export_recovery"][0]["status"] == "saved"
