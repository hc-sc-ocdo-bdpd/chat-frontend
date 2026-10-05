import json

import httpx
import pytest
from openai import OpenAI

from app import response_stream
from app.response_stream import ResumableResponseStream
from test_response_recovery import Client, Stream, created, response


def sdk_client(handler):
    return OpenAI(
        api_key="test",
        base_url="https://example.invalid/v1/",
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
    )


def fast_wait(monkeypatch, stream):
    monkeypatch.setattr(stream._stop, "wait", lambda seconds: stream._stop.is_set())


@pytest.mark.parametrize("tool_type", ["code_interpreter", "web_search", "web_search_preview"])
def test_tool_tasks_get_durable_id_without_high_reasoning(monkeypatch, tool_type):
    monkeypatch.setenv("APP_DURABLE_START_MODE", "auto")
    client = Client([Stream([
        created(),
        type("Event", (), {"type": "response.output_text.delta", "sequence_number": 1, "delta": "Finished"})(),
        type("Event", (), {"type": "response.completed", "sequence_number": 2, "response": response()})(),
    ])])
    checkpoints = []
    stream = ResumableResponseStream(client, {
        "model": "test", "stream": True, "background": True,
        "reasoning": {"effort": "medium"}, "max_output_tokens": 4096,
        "tools": [{"type": tool_type}],
    }, on_diagnostics=checkpoints.append)
    fast_wait(monkeypatch, stream)
    assert list(stream)[-1].type == "response.completed"
    assert len(client.creates) == 1
    assert client.creates[0]["stream"] is True
    assert client.creates[0]["store"] is True
    assert any(row.get("response_id") == "resp-1"
               and row["responses"][0]["status"] == "in_progress" for row in checkpoints)


@pytest.mark.parametrize("status_code", [400, 404, 422])
def test_rejected_stream_resume_keeps_polling_healthy_response(monkeypatch, status_code):
    monkeypatch.setenv("APP_DURABLE_START_MODE", "auto")
    requests = []

    def handler(request):
        requests.append(request)
        if request.method == "POST":
            data = {"type": "response.created", "sequence_number": 0,
                    "response": response("in_progress", "").model_dump()}
            # A stream that ends before its terminal event needs reconnection.
            return httpx.Response(200, content=f"data: {json.dumps(data)}\n\n".encode(),
                                  headers={"content-type": "text/event-stream"})
        if request.url.params.get("stream") == "true":
            return httpx.Response(status_code, json={"error": {
                "code": "invalid_stream_cursor", "message": "Stream cannot be resumed",
            }})
        saved = response("in_progress", "") if len(requests) == 2 else response(text="Saved answer")
        return httpx.Response(200, json=saved.model_dump())

    with sdk_client(handler) as client:
        stream = ResumableResponseStream(client, {
            "model": "test", "stream": True, "background": True, "store": True,
        })
        fast_wait(monkeypatch, stream)
        events = list(stream)

    assert events[-1].response.output_text == "Saved answer"
    assert [request.method for request in requests] == ["POST", "GET", "GET", "GET"]
    assert all(request.url.path == "/v1/responses/resp-1" for request in requests[1:])
    assert stream.diagnostics()["transport_errors"][-1]["http_status"] == status_code


def test_healthy_status_resets_connection_failure_budget(monkeypatch):
    monkeypatch.setenv("APP_DURABLE_START_MODE", "auto")
    retrievals = []
    for _ in range(4):
        retrievals.extend([response("in_progress", ""), Stream([created()])])
    retrievals.append(response(text="Finished after reconnects"))
    client = Client([Stream([created()])], retrievals)
    stream = ResumableResponseStream(client, {"model": "test", "stream": True, "background": True})
    stream.max_resume_attempts = 2
    fast_wait(monkeypatch, stream)
    assert list(stream)[-1].response.output_text == "Finished after reconnects"
    assert len(client.creates) == 1
    assert stream.diagnostics()["reconnects"] == 4


def test_two_hour_background_job_survives_timeouts_and_restart(monkeypatch):
    """Advance virtual time, exercising real SDK requests without a two-hour wait."""
    monkeypatch.setenv("APP_DURABLE_START_MODE", "auto")

    class Clock:
        elapsed = 0.0

        def monotonic(self):
            return self.elapsed

        def time(self):
            return 1_700_000_000 + self.elapsed

        def attach(self, stream):
            def wait(seconds):
                self.elapsed += seconds
                return stream._stop.is_set()
            monkeypatch.setattr(stream._stop, "wait", wait)

    clock = Clock()
    monkeypatch.setattr(response_stream, "time", clock)
    requests, checkpoints = [], []
    errors = [408, 500, 429, "disconnect"]

    def handler(request):
        requests.append((request.method, str(request.url)))
        if request.method == "POST":
            payload = json.loads(request.content)
            assert payload["background"] is True and payload["store"] is True
            assert payload["stream"] is True
            assert payload["reasoning"]["effort"] == "max"
            assert payload["max_output_tokens"] == 128000
            data = {"type": "response.created", "sequence_number": 0,
                    "response": response("in_progress", "").model_dump()}
            return httpx.Response(200, content=f"data: {json.dumps(data)}\n\n".encode(),
                                  headers={"content-type": "text/event-stream"})
        assert request.method == "GET"
        assert request.url.path == "/v1/responses/resp-1"
        if request.url.params.get("stream") == "true":
            return httpx.Response(422, json={"error": {
                "code": "stream_unavailable", "message": "Polling-only test fixture",
            }})
        if clock.elapsed >= 3600 and errors:
            failure = errors.pop(0)
            if failure == "disconnect":
                raise httpx.ReadError("Connection lost", request=request)
            return httpx.Response(failure, json={"error": {"code": "Timeout", "message": "Unavailable"}})
        saved = (response(text="Complete answer") if clock.elapsed >= 7200
                 else response("in_progress", "Useful partial answer"))
        return httpx.Response(200, json=saved.model_dump())

    first = ResumableResponseStream(sdk_client(handler), {
        "model": "test", "stream": True, "background": True, "store": True,
        "reasoning": {"effort": "max"}, "max_output_tokens": 128000,
    }, on_diagnostics=checkpoints.append)
    clock.attach(first)
    while clock.elapsed < 3660:
        assert next(first).type in {"response.created", "app.snapshot", "app.status"}
    saved_diagnostics = checkpoints[-1]
    assert saved_diagnostics["response_id"] == "resp-1"
    assert len([row for row in saved_diagnostics["transport_errors"]
                if row.get("http_status") in {408, 429, 500} or row.get("type") == "ReadError"]) >= 3
    first.dispose()

    # A fresh client restores only durable diagnostics, not a live connection.
    restored = ResumableResponseStream.resume_existing(
        sdk_client(handler), saved_diagnostics["response_id"], diagnostics=saved_diagnostics,
    )
    clock.attach(restored)
    try:
        final = list(restored)[-1]
    finally:
        restored.dispose()

    assert clock.elapsed >= 7200
    assert final.type == "response.completed"
    assert final.response.output_text == "Complete answer"
    assert len([method for method, _ in requests if method == "POST"]) == 1
    assert all(method == "GET" for method, _ in requests[1:])
    assert restored.diagnostics()["usage"]["responses_total"] == 1
