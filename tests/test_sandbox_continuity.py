from types import SimpleNamespace

import pytest

from app.schemas import MessageCreate
from test_response_recovery import app_client, event


def _saved_response(container_id, *, status="incomplete", text="Work is in progress.", logs=""):
    output = [
        {
            "id": "ci_previous",
            "type": "code_interpreter_call",
            "container_id": container_id,
            "status": "completed",
            "outputs": [{"type": "logs", "logs": logs}] if logs else [],
        },
        {
            "id": "msg_previous",
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": text}],
        },
    ]
    return {"id": "resp_previous", "status": status, "output": output}


@pytest.mark.parametrize("status, text, logs", [
    ("incomplete", "Work is in progress.", ""),
    ("completed", "[Download report](sandbox:/mnt/data/report.zip)", ""),
    ("completed", "[Download report](sandbox:/mnt/data/report.zip)", "Recovered from MemoryError"),
])
def test_followup_reuses_exact_live_container(app_client, monkeypatch, status, text, logs):
    main, client = app_client
    conversation = client.post("/api/conversations", json={}).json()
    owner = main.db.add_message(conversation["id"], "user", "Build the project", {})
    saved = _saved_response("cntr_live", status=status, text=text, logs=logs)
    main.db.remember_response(conversation["id"], owner["id"], "azure-openai", saved)
    main.db.update_conversation(
        conversation["id"], previous_response_id="resp_previous",
        previous_endpoint_id="azure-openai", previous_model_id="test-model",
    )
    monkeypatch.setattr(main, "_probe_code_container", lambda *_args: {
        "usable": True, "status": "active", "memory_limit": "4g"
    })
    monkeypatch.setattr(main, "_container_file_ids", lambda *_args: [])
    monkeypatch.setattr(main, "FILE_EXPORT_PREFLIGHT_MODE", "always")
    calls = []

    def stream(**kwargs):
        calls.append(kwargs)
        final = SimpleNamespace(
            id="resp_finished", status="completed", output_text="Finished.",
            model_dump=lambda: {"id": "resp_finished", "status": "completed", "output": []},
        )
        return iter([event("response.completed", response=final)])

    monkeypatch.setattr(main, "stream_response", stream)
    started = client.post(
        f"/api/conversations/{conversation['id']}/messages/start",
        json={"content": "Continue", "model_id": "test-model"},
    ).json()
    job = main._generations[started["generation"]["id"]]
    assert job.wait(5) and job.status == "completed"
    assert calls[0]["container_id"] == "cntr_live"
    assert calls[0]["previous_response_id"] == "resp_previous"


def test_crashed_sandbox_forces_rehydrated_history(app_client, monkeypatch):
    main, client = app_client
    conversation = client.post("/api/conversations", json={}).json()
    owner = main.db.add_message(conversation["id"], "user", "Build the project", {})
    saved = _saved_response(
        "cntr_crashed", status="completed",
        text="The execution environment crashed and is no longer accepting code.",
    )
    main.db.remember_response(conversation["id"], owner["id"], "azure-openai", saved)
    main.db.update_conversation(
        conversation["id"], previous_response_id="resp_previous",
        previous_endpoint_id="azure-openai", previous_model_id="test-model",
    )
    payload = MessageCreate(content="Continue", model_id="test-model", endpoint_id="azure-openai")
    endpoint, model = main.get_endpoint_and_model("azure-openai", "test-model")
    decision = main._select_code_container(main.db.get_conversation(conversation["id"]), endpoint, model, payload)
    assert decision["fresh"] is True
    assert decision["reason"] == "previous_execution_failed"
    input_payload, previous = main.build_input_payload(
        conversation=main.db.get_conversation(conversation["id"]), payload=payload,
        named_provider_files=[], allow_previous_response=False,
    )
    assert previous is None
    assert any(item.get("role") == "user" for item in input_payload)


def test_transient_container_probe_does_not_discard_workspace(app_client, monkeypatch):
    main, client = app_client
    conversation = client.post("/api/conversations", json={}).json()
    owner = main.db.add_message(conversation["id"], "user", "Build", {})
    main.db.remember_response(
        conversation["id"], owner["id"], "azure-openai", _saved_response("cntr_live")
    )
    main.db.update_conversation(
        conversation["id"], previous_response_id="resp_previous",
        previous_endpoint_id="azure-openai", previous_model_id="test-model",
    )
    monkeypatch.setattr(main, "_probe_code_container", lambda *_args: (_ for _ in ()).throw(
        RuntimeError("Could not verify the existing Code Interpreter sandbox. No new generation was submitted.")
    ))
    payload = MessageCreate(content="Continue", model_id="test-model", endpoint_id="azure-openai")
    endpoint, model = main.get_endpoint_and_model("azure-openai", "test-model")
    try:
        main._select_code_container(main.db.get_conversation(conversation["id"]), endpoint, model, payload)
    except RuntimeError as exc:
        assert "No new generation was submitted" in str(exc)
    else:
        raise AssertionError("A transient probe failure must not silently replace the sandbox")
