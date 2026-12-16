import json
from types import SimpleNamespace

import pytest

import app.provider as provider
from app.file_bundles import upload_bundle
from app.schemas import MessageCreate
from app.upload_session import UploadSession
from test_file_bundles import source_files
from test_response_recovery import app_client


class FakeFiles:
    def __init__(self):
        self.created = []

    def create(self, *, file, purpose):
        filename, handle = file
        self.created.append((filename, handle.read(), purpose))
        return SimpleNamespace(id=f"file-{len(self.created)}")


class FakeClient:
    def __init__(self):
        self.files = FakeFiles()
        self.options = []
        self.closed = False

    def with_options(self, **kwargs):
        self.options.append(kwargs)
        return self

    def close(self):
        self.closed = True


@pytest.mark.parametrize("name", ["project.zip", "report.csv"])
def test_large_file_uses_one_whole_upload(tmp_path, monkeypatch, name):
    source = tmp_path / name
    content = bytes(range(256)) * (33 * 1024 * 4)
    source.write_bytes(content)
    client = FakeClient()
    monkeypatch.setattr(provider, "make_client", lambda _endpoint: client)
    # Obsolete settings in an existing .env cannot re-enable splitting.
    monkeypatch.setenv("APP_LARGE_FILE_SHARD_THRESHOLD_MB", "1")
    monkeypatch.setenv("APP_LARGE_FILE_SHARD_MB", "1")

    assert provider.upload_file(SimpleNamespace(), source, name) == "file-1"
    assert client.files.created == [(name, content, "assistants")]
    assert client.options == [{"max_retries": 0}]
    assert client.closed


@pytest.mark.parametrize("extra", [0, 1])
def test_files_api_size_boundary_keeps_original_file(tmp_path, monkeypatch, extra):
    source = tmp_path / "large.zip"
    size = 512 * 1024 * 1024 + extra
    with source.open("wb") as handle:
        handle.truncate(size)
    client = FakeClient()
    uploaded = []

    def create(*, file, purpose):
        name, handle = file
        assert handle.read(1) == b"\0"
        uploaded.append((name, handle.seek(0, 2), purpose))
        return SimpleNamespace(id="file-whole")

    client.files.create = create
    monkeypatch.setattr(provider, "make_client", lambda _endpoint: client)
    if extra:
        with pytest.raises(ValueError, match="512 MB"):
            provider.upload_file(SimpleNamespace(), source, source.name)
        assert uploaded == []
    else:
        assert provider.upload_file(SimpleNamespace(), source, source.name) == "file-whole"
        assert uploaded == [(source.name, size, "assistants")]
        assert client.closed
    assert source.stat().st_size == size


def test_exhausted_retries_keep_the_whole_file_and_never_split(tmp_path, monkeypatch):
    source = tmp_path / "project.zip"
    source.write_bytes(b"original archive")
    client = FakeClient()
    attempts = []

    def create(*, file, purpose):
        attempts.append((file[0], file[1].read(), purpose))
        raise TimeoutError("upload timed out")

    client.files.create = create
    monkeypatch.setattr(provider, "make_client", lambda _endpoint: client)
    cancel = SimpleNamespace(is_set=lambda: False, wait=lambda seconds: False)
    with pytest.raises(TimeoutError, match="upload timed out"):
        provider.upload_file(SimpleNamespace(), source, source.name, cancel_event=cancel)
    assert attempts == [(source.name, source.read_bytes(), "assistants")] * 3
    assert client.closed


@pytest.mark.parametrize("count,size_mb", [(18, 64), (50, 500), (50, 512)])
def test_preparation_counts_original_files_once(app_client, monkeypatch, count, size_mb):
    main, _client = app_client
    sources = source_files(main.UPLOAD_DIR, count, kind="attachment", name="project.zip")
    for source in sources:
        with source.path.open("wb") as handle:
            handle.truncate(size_mb * 1024 * 1024)
        source.row["size_bytes"] = source.path.stat().st_size
    uploaded, cached = [], []

    def upload(endpoint, path, name, **kwargs):
        uploaded.append((path.stat().st_size, name))
        return f"file-{len(uploaded)}"

    monkeypatch.setattr(main, "upload_file", upload)
    monkeypatch.setattr(main.db, "set_provider_file", lambda *args: cached.append(args))
    ids, named = main.prepare_provider_files(
        SimpleNamespace(id="azure-openai"), [source.row for source in sources], [], [])
    assert len(ids) == len(uploaded) == len(cached) == count
    assert [row for row, _file_id in named] == [source.row for source in sources]
    assert all(size == size_mb * 1024 * 1024 for size, _name in uploaded)
    assert all(not row.get("bundle_count") for row, _file_id in named)


@pytest.mark.parametrize("kind", ["attachment", "project", "generated"])
def test_old_split_cache_is_replaced_and_whole_cache_is_reused(app_client, monkeypatch, kind):
    main, _client = app_client
    directory = main.GENERATED_DIR if kind == "generated" else main.UPLOAD_DIR
    sources = source_files(directory, 2, kind=kind)
    sources[0].row["provider_files"] = {"azure-openai": "chat-shards-v1:legacy"}
    sources[1].row["provider_files"] = {"azure-openai": "file-existing"}
    saved, uploaded = [], []

    def upload(endpoint, path, name, **kwargs):
        uploaded.append(path)
        return "file-whole"

    setter = {"attachment": "set_provider_file", "project": "set_project_provider_file",
              "generated": "set_generated_provider_file"}[kind]
    monkeypatch.setattr(main, "upload_file", upload)
    monkeypatch.setattr(main.db, setter, lambda *args: saved.append(args))
    rows = [source.row for source in sources]
    ids, _named = main.prepare_provider_files(
        SimpleNamespace(id="azure-openai"), rows if kind == "attachment" else [],
        rows if kind == "project" else [], rows if kind == "generated" else [])
    assert ids == ["file-whole", "file-existing"]
    assert uploaded == [sources[0].path]
    assert saved == [(sources[0].row["id"], "azure-openai", "file-whole")]


def test_old_split_bundle_cache_is_replaced(tmp_path):
    sources = source_files(tmp_path / "sources", 2)
    endpoint = SimpleNamespace(id="azure-openai", base_url="https://example.invalid/")
    cache = tmp_path / "cache"
    uploaded = []

    def upload(_endpoint, path, name):
        uploaded.append(path.read_bytes())
        return f"file-{len(uploaded)}"

    upload_bundle(endpoint, sources, cache, upload)
    cache_file = next(cache.glob("*.json"))
    cache_file.write_text(json.dumps({"file_id": "chat-shards-v1:legacy"}))
    assert upload_bundle(endpoint, sources, cache, upload)[1] == "file-2"
    assert upload_bundle(endpoint, sources, cache, upload)[1] == "file-2"
    assert len(uploaded) == 2
    assert all(source.path.is_file() for source in sources)


@pytest.mark.parametrize("sizes,expected", [
    ([30, 30, 500, 20], ["file-0", "file-3"]),
    ([50, 512], []),
    ([1, 2], ["file-0", "file-1"]),
])
def test_direct_input_budget_keeps_all_original_ids_in_code_interpreter(app_client, sizes, expected):
    main, client = app_client
    conversation = client.post("/api/conversations", json={}).json()
    payload = MessageCreate(content="Analyze the files", model_id="test-model")
    named = [({"original_name": f"report-{index}.pdf", "size_bytes": size * 1024 * 1024}, f"file-{index}")
             for index, size in enumerate(sizes)]
    inputs, _previous = main.build_input_payload(
        conversation=conversation, payload=payload, named_provider_files=named)
    assert [item["file_id"] for item in inputs[-1]["content"] if item["type"] == "input_file"] == expected
    ids = [file_id for _row, file_id in named]
    arguments = provider.build_response_arguments(
        model=SimpleNamespace(deployment="test-model"), input_payload=inputs,
        instructions="Analyze the files", reasoning_effort="medium", verbosity="medium",
        max_output_tokens=1024, use_code_interpreter=True, provider_file_ids=ids,
        use_web_search=False, research_depth="quick", web_allowed_domains=[],
        web_blocked_domains=[], previous_response_id=None)
    assert arguments["tools"][0]["container"]["file_ids"] == ids
    assert arguments["instructions"] == "Analyze the files"


def test_browser_upload_size_error_cleans_up_partial_file(app_client, monkeypatch):
    main, client = app_client
    assert main.MAX_UPLOAD_BYTES == 512 * 1024 * 1024
    monkeypatch.setattr(main, "MAX_UPLOAD_BYTES", 3)
    conversation = client.post("/api/conversations", json={}).json()
    result = client.post(f"/api/conversations/{conversation['id']}/attachments",
                         files={"files": ("large.zip", b"four", "application/zip")})
    assert result.status_code == 413
    assert main.db.list_attachments(conversation["id"]) == []
    assert list(main.UPLOAD_DIR.iterdir()) == []
