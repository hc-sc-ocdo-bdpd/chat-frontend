from contextlib import nullcontext
from types import SimpleNamespace

from app.provider import extract_generated_files


def _response(output):
    return SimpleNamespace(model_dump=lambda: {"output": output})


def test_terminal_response_sweeps_uncited_assistant_files(monkeypatch):
    """Unlinked workspace files are not copied into chat downloads."""
    response = _response([
        {
            "id": "ci_1",
            "type": "code_interpreter_call",
            "container_id": "cntr_1",
            "status": "completed",
        },
        {
            "type": "message",
            "content": [
                {
                    "type": "output_text",
                    "text": "The archive is ready.",
                    "annotations": [],
                }
            ],
        },
    ])

    files = [
        SimpleNamespace(
            id="cfile_generated",
            path="/mnt/data/redaction_lab.zip",
            source="assistant",
            bytes=1234,
        ),
        SimpleNamespace(
            id="cfile_input",
            path="/mnt/data/input.zip",
            source="user",
            bytes=5678,
        ),
    ]
    api = SimpleNamespace(
        containers=SimpleNamespace(
            files=SimpleNamespace(list=lambda *_args, **_kwargs: files)
        )
    )
    fake_client = SimpleNamespace(
        with_options=lambda **_kwargs: nullcontext(api)
    )
    monkeypatch.setattr("app.provider.make_client", lambda _endpoint: fake_client)

    result = extract_generated_files(response, endpoint=SimpleNamespace())
    assert result == []


def test_terminal_container_listing_gets_short_visibility_retry(monkeypatch):
    """An uncited file never triggers broad workspace enumeration."""
    response = _response([
        {
            "id": "ci_1",
            "type": "code_interpreter_call",
            "container_id": "cntr_1",
            "status": "completed",
        }
    ])

    calls = 0

    def list_files(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            return []
        return [
            SimpleNamespace(
                id="cfile_late",
                path="/mnt/data/late.zip",
                source="assistant",
                bytes=42,
            )
        ]

    api = SimpleNamespace(
        containers=SimpleNamespace(files=SimpleNamespace(list=list_files))
    )
    fake_client = SimpleNamespace(
        with_options=lambda **_kwargs: nullcontext(api)
    )
    monkeypatch.setattr("app.provider.make_client", lambda _endpoint: fake_client)
    result = extract_generated_files(response, endpoint=SimpleNamespace())
    assert calls == 0
    assert result == []
