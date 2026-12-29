"""Failures between stream frames, cancellation receipts and process lifetimes."""

import asyncio
import json
import sqlite3
import uuid

import httpx
import pytest
from fake_foundry import answer, running, send, wait_for

START = {
    "type": "response.created",
    "response": {"id": "resp_001", "status": "in_progress"},
}
END = {"type": "response.completed", "response": answer(output=[])}
DELTA = "response.output_text.delta"


def frames(*events):
    return "".join(f"data: {json.dumps(ev)}\n\n" for ev in events).encode()


def test_authoritative_part_and_message_boundaries(client, fake):
    fake.stream = frames(
        START,
        {"type": DELTA, "delta": "Total: 1"},
        {"type": DELTA, "delta": "00"},
        {"type": "response.output_text.done", "text": "Total: 100 USD."},
        {
            "type": "response.output_item.added",
            "item": {"type": "message"},
            "output_index": 2,
        },
        {"type": DELTA, "delta": "Another"},
        {
            "type": "response.output_item.done",
            "item": {"type": "message", "content": [{"text": "Another line."}]},
        },
        END,
    )
    data = wait_for(client, send(client))
    assert data["turns"][0]["answer"] == "Total: 100 USD.\n\nAnother line."
    assert len(fake.created) == 1 and not fake.gets


@pytest.mark.parametrize("confirmed", [False, True])
def test_sparse_completion_never_claims_unconfirmed_prefix(client, fake, confirmed):
    fake.stream = frames(
        START, {"type": DELTA, "delta": "Total: 1"}, {"type": DELTA, "delta": "00"}, END
    )
    fake.result = answer("Total: 100 USD.") if confirmed else answer(output=[])
    state = "completed" if confirmed else "interrupted"
    turn = wait_for(client, send(client), state)["turns"][0]
    assert turn["answer"] == ("Total: 100 USD." if confirmed else "Total: 100")
    assert len(fake.created) == len(fake.gets) == 1
    if not confirmed:
        assert turn["recoverable"] and "partial" in turn["error"]
        fake.result = answer("Total: 100 USD.")
        client.post("/api/turns/" + turn["id"] + "/resume").raise_for_status()
        assert wait_for(client, turn["chat"])["turns"][0]["answer"] == "Total: 100 USD."
        assert len(fake.created) == 1 and len(fake.gets) == 2


def test_corrupt_stream_and_failed_poll_can_be_checked_without_resubmitting(
    tmp_path, fake
):
    fake.stream = (
        frames(
            START,
            {"type": DELTA, "delta": "Partial "},
            {"type": DELTA, "delta": "receipt"},
        )
        + b"data: {broken\n\n"
    )

    def offline(req):
        if req.method == "GET":
            return httpx.Response(403)
        return fake(req)

    with running(tmp_path, offline) as client:
        chat = send(client)
        turn = wait_for(client, chat, "interrupted")["turns"][0]
        assert turn["recoverable"] and turn["answer"] == "Partial receipt"
    fake.result = answer("Verified result")
    with running(tmp_path, fake) as client:
        client.post("/api/turns/" + turn["id"] + "/resume").raise_for_status()
        assert wait_for(client, chat)["turns"][0]["answer"] == "Verified result"
    assert len(fake.created) == len(fake.gets) == 1


def test_bad_stream_payload_does_not_lose_id(client, fake):
    # ID and unreadable output arrive together in the first frame.
    fake.stream = frames(
        {"type": "response.completed", "response": answer(output=[None])}
    )
    fake.result = answer("Stored answer")
    assert wait_for(client, send(client))["turns"][0]["answer"] == "Stored answer"
    assert len(fake.created) == len(fake.gets) == 1


def test_stalled_stream_switches_to_get(tmp_path, fake):
    class Stall(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield frames(START, {"type": DELTA, "delta": "Working"})
            while True:
                yield b": heartbeat\n\n"
                await asyncio.sleep(0.01)

    def handler(req):
        if req.method == "POST":
            fake.created.append(json.loads(req.content))
            return httpx.Response(
                200, stream=Stall(), headers={"content-type": "text/event-stream"}
            )
        return fake(req)

    with running(tmp_path, handler) as client:
        client.app.state.runner.stream_idle = 0.05
        assert wait_for(client, send(client))["turns"][0]["answer"] == "Done"
    assert len(fake.created) == len(fake.gets) == 1


@pytest.mark.parametrize("persistent", [True, False])
def test_long_offline_period_does_not_abandon_known_job(client, fake, persistent):
    client.app.state.runner.poll_seconds = 0.00001
    fake.fail_get = 18
    chat = send(client, options={"persistent": persistent})
    assert wait_for(client, chat)["turns"][0]["answer"] == "Done"
    assert len(fake.created) == 1 and len(fake.gets) == 19


def test_restart_in_post_before_id_is_never_a_second_post(tmp_path, fake):
    async def blocked(req):
        fake.created.append(json.loads(req.content))
        await asyncio.sleep(300)

    key = uuid.uuid4().hex
    with running(tmp_path, blocked) as client:
        chat = send(client, id=key, options={"persistent": True})
        wait_for(client, chat, "submitting")
        assert len(fake.created) == 1
    with running(tmp_path, fake) as client:
        t = wait_for(client, chat, "interrupted")["turns"][0]
        assert not t["recoverable"] and "No second request" in t["error"]
        assert send(client, id=key, options={"persistent": True}) == chat
        assert client.post("/api/turns/" + key + "/resume").status_code == 409
    assert len(fake.created) == 1 and not fake.gets


def test_missing_cancel_receipt_is_checked_by_get(tmp_path, fake):
    def lost_ack(req):
        if req.url.path.endswith("/cancel"):
            fake.cancels += 1
            fake.wait = False
            fake.result = answer(output=[], status="cancelled")
            raise httpx.ReadTimeout("Receipt lost")
        return fake(req)

    fake.wait = True
    with running(tmp_path, lost_ack) as client:
        client.app.state.runner.poll_seconds = 0.001
        chat = send(client)
        turn = wait_for(client, chat, "running")["turns"][0]
        client.post("/api/turns/" + turn["id"] + "/stop").raise_for_status()
        wait_for(client, chat, "cancelled")
    assert fake.cancels == len(fake.created) == 1


def test_recovery_uses_original_id_and_resource(tmp_path, fake):
    fake.wait = True
    with running(tmp_path, fake) as client:
        chat = send(client)
        wait_for(client, chat, "running")
    calls = len(fake.gets)
    with running(
        tmp_path, fake, AZURE_OPENAI_BASE_URL="https://other.example"
    ) as client:
        turn = wait_for(client, chat, "interrupted")["turns"][0]
        assert turn["recoverable"] and len(fake.gets) == calls
    fake.wait = False
    fake.result = answer("Different job", id="resp_other")
    with running(tmp_path, fake) as client:
        check = "/api/turns/" + turn["id"] + "/resume"
        client.post(check).raise_for_status()
        assert not wait_for(client, chat, "interrupted")["turns"][0]["answer"]
        fake.result = answer("Restored")
        client.post(check).raise_for_status()
        assert wait_for(client, chat)["turns"][0]["answer"] == "Restored"
    assert len(fake.created) == 1


def test_sparse_stream_preserves_final_annotation(client, fake):
    source = {
        "type": "url_citation",
        "url": "https://example.org/facts",
        "title": "Source",
    }
    fake.stream = frames(
        START,
        {"type": "response.output_text.done", "text": "Cited", "annotations": [source]},
        END,
    )
    data = wait_for(client, send(client))
    assert data["turns"][0]["refs"] == [{"title": "Source", "url": source["url"]}]


def test_transient_recovery_remains_bounded_for_old_job(tmp_path, fake):
    fake.wait = True
    with running(tmp_path, fake) as client:
        client.app.state.runner.poll_seconds = 0.00001
        chat = send(client, options={"persistent": True})
        wait_for(client, chat, "running")
        with sqlite3.connect(tmp_path / "chat-v2.sqlite3") as db:
            db.execute(
                "UPDATE turns SET started=started-? WHERE chat=?", (26 * 3600, chat)
            )
        fake.fail_get = 32
        turn = wait_for(client, chat, "interrupted")["turns"][0]
        assert turn["recoverable"] and fake.fail_get == 16
        fake.wait = False
        fake.fail_get = 0
        client.post("/api/turns/" + turn["id"] + "/resume").raise_for_status()
        wait_for(client, chat)
    assert len(fake.created) == 1
