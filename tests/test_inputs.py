"""Attachment validation, context selection, upload reuse and file search."""

import json
import sqlite3
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from fake_foundry import answer, post, running, send, upload, wait_for

from app import inputs


def test_preflight_preserves_staging_and_one_turn_choices(client, fake):
    ids = [upload(client, "spec.pdf"), upload(client, "costs.xlsx")]
    key = uuid.uuid4().hex
    draft = {"id": key, "files": ids, "options": {"persistent": True}}
    rejected = post(client, **draft)
    assert rejected.status_code == 422
    assert "costs.xlsx" in rejected.text and "Response settings" in rejected.text
    assert not client.get("/api/home").json()["chats"]
    assert not client.get("/api/library").json()
    assert not fake.created and not fake.uploads

    draft["options"]["code"] = True
    chat = send(client, **draft)
    wait_for(client, chat)
    assert len(fake.created) == 1 and len(fake.uploads) == 2
    assert fake.created[0]["reasoning"] == {
        "experimental": {"persistent": {"deadline": "24h"}}
    }
    assert send(client, **draft) == chat
    assert post(client, **draft, prompt="A different question").status_code == 409
    assert len(fake.created) == 1


@pytest.mark.parametrize(
    "name,body",
    [
        ("results.csv", b"\xef\xbb\xbfcolumn,value\r\nMarch,100"),
        ("results.tsv", "column\tvalue\r\nMarch\t100".encode("utf-16")),
    ],
)
def test_small_plain_table_on_profile_without_tools(client, fake, name, body):
    fid = upload(client, name, body)
    chat = send(client, files=[fid], model="unknown")
    wait_for(client, chat)
    request = fake.created[0]
    assert not fake.uploads and "tools" not in request
    parts = request["input"][-1]["content"]
    assert "March" in parts[0]["text"] and "100" in parts[0]["text"]
    assert client.get("/api/files/" + fid).content == body


@pytest.mark.parametrize(
    "body", [b"\x00\x01\x02", b"\xff\xbc\x00", b"a" * (32 * 1024 + 1)]
)
def test_non_text_or_large_table_is_never_inlined(client, fake, body):
    fid = upload(client, "report.csv", body)
    rejected = post(client, files=[fid], model="unknown")
    assert rejected.status_code == 422 and "Choose a deployment" in rejected.text
    assert not fake.uploads and not fake.created


def test_changing_deployment_can_fix_inherited_incompatible_files(client, fake):
    fid = upload(client, "private.xlsx")
    chat = send(client, files=[fid], options={"code": True})
    wait_for(client, chat)
    rejected = post(client, prompt="Follow up", chat=chat, model="unknown")
    assert rejected.status_code == 422 and "Chat files" in rejected.text
    assert len(fake.created) == 1
    current = client.get("/api/chats/" + chat).json()
    assert len(current["turns"]) == 1 and current["model"] == "my-alias"
    client.patch("/api/files/" + fid, json={"active": False}).raise_for_status()
    wait_for(client, send(client, prompt="Follow up", chat=chat, model="unknown"))
    assert "tools" not in fake.created[1] and "private.xlsx" not in str(fake.created[1])


def test_bad_project_file_checks_the_right_context_before_upload(client, fake):
    fid = upload(client, "plan.zip")
    proj = client.post("/api/projects", json={"name": "Design", "files": [fid]}).json()
    rejected = post(client, project=proj["id"], model="unknown")
    assert rejected.status_code == 422 and "project files" in rejected.text
    assert not fake.created and not fake.uploads


def test_file_only_history_and_distinct_origins_survive_followup(client, fake):
    first = upload(client, "sales.csv", b"value\n12")
    second = upload(client, "sales.csv", b"value\n55")
    project = client.post("/api/projects", json={"name": "Q2", "files": [first]}).json()
    params = {"project": project["id"], "options": {"code": True}}
    chat = send(client, **params, prompt="", files=[second])
    wait_for(client, chat)
    prompt = fake.created[0]["input"][-1]["content"]
    assert '"Project files":["sales.csv"]' in prompt[0]["text"]
    assert '"Attached to this message":["sales (2).csv"]' in prompt[0]["text"]
    wait_for(client, send(client, **params, chat=chat, prompt="Compare"))
    assert len(fake.uploads) == 2 and b"sales (2).csv" in fake.uploads[1]
    request = fake.created[1]
    assert request["input"][0] == {"role": "user", "content": inputs.REVIEW}
    assert '"Earlier uploads":["sales (2).csv"]' in str(request["input"][-1])
    assert request["tools"][0]["container"]["file_ids"] == ["file-1", "file-2"]


def test_reuse_exact_archive_only_and_revalidate_after_restart(tmp_path, fake):
    options = {"code": True}
    with running(tmp_path, fake) as client:
        files = [upload(client, name) for name in ("one.rs", "two.yaml")]
        chat = send(client, options=options, files=files)
        wait_for(client, chat)
        wait_for(client, send(client, options=options, chat=chat))
        assert len(fake.uploads) == 1
        assert b"two.yaml" in fake.uploads[0]
        client.patch(
            "/api/files/" + files[1], json={"active": False}
        ).raise_for_status()
        wait_for(client, send(client, options=options, chat=chat))
        assert len(fake.uploads) == 2 and b"two.yaml" not in fake.uploads[1]
        assert "two.yaml" not in json.dumps(fake.created[-1])

    with sqlite3.connect(tmp_path / "chat-v2.sqlite3") as db:
        db.execute("UPDATE upload_variants SET checked=0")
    with running(tmp_path, fake) as client:
        # The simulated provider returns 404 for expired file IDs.
        wait_for(client, send(client, options=options, chat=chat))
        assert len(fake.uploads) == 3
        assert fake.created[-1]["tools"][0]["container"]["file_ids"] == ["file-3"]
        client.delete("/api/chats/" + chat).raise_for_status()
    with sqlite3.connect(tmp_path / "chat-v2.sqlite3") as db:
        assert not db.execute("SELECT * FROM upload_variants").fetchall()


def test_concurrent_preflight_cannot_double_submit(client, fake, monkeypatch):
    gate = threading.Barrier(2)
    original = inputs.plan

    def delayed(*args, **kwargs):
        if kwargs.get("preview"):
            gate.wait(timeout=4)
        return original(*args, **kwargs)

    monkeypatch.setattr(inputs, "plan", delayed)
    draft = {"id": uuid.uuid4().hex, "files": [upload(client, "memo.txt")]}
    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = [pool.submit(send, client, **draft) for _ in range(2)]
        chat = a.result()
        assert b.result() == chat
    wait_for(client, chat)
    assert len(fake.created) == 1


def test_search_chat_by_filename_project_or_unicode(client, fake):
    fid = upload(client, "März.csv")
    project = client.post("/api/projects", json={"name": "Forecast"}).json()["id"]
    fake.result = answer(
        "Result",
        [
            {
                "type": "container_file_citation",
                "file_id": "report",
                "container_id": "cntr",
                "filename": "täglich.csv",
            }
        ],
    )
    fake.assets["containers/cntr/files/report/content"] = b"final"
    chat = send(
        client, files=[fid], project=project, prompt="Prüfen", options={"code": True}
    )
    assert wait_for(client, chat)["title"] == "März.csv · Prüfen"
    client.patch("/api/chats/" + chat, json={"title": "Report"}).raise_for_status()
    for query in ["MA\u0308RZ", "TÄGLICH", "forecast", "PRÜFEN", "report"]:
        results = client.get("/api/search", params={"q": query}).json()
        assert [hit["id"] for hit in results] == [chat]
    assert client.get("/api/library", params={"q": "MÄRZ"}).json()[0]["id"] == fid
    upload(client, "staged.txt")
    assert not client.get("/api/search?q=staged").json()


def test_selection_changed_during_preflight_keeps_draft(client, fake, monkeypatch):
    fid = upload(client, "plan.txt")
    chat = send(client, files=[fid])
    wait_for(client, chat)
    entered, proceed = threading.Event(), threading.Event()
    original = inputs.plan

    def delayed(*args, **kwargs):
        if kwargs.get("preview"):
            entered.set()
            assert proceed.wait(timeout=4)
        return original(*args, **kwargs)

    monkeypatch.setattr(inputs, "plan", delayed)
    with ThreadPoolExecutor(max_workers=1) as pool:
        request = pool.submit(post, client, chat=chat, prompt="Summarize")
        assert entered.wait(timeout=4)
        try:
            client.patch("/api/files/" + fid, json={"active": False}).raise_for_status()
        finally:
            proceed.set()
        assert request.result().status_code == 409
    assert len(fake.created) == 1 and not fake.uploads


def test_model_switch_never_reuses_archive_ids_across_resources(tmp_path, fake):
    east = []

    def provider(req):
        if req.url.host != "east.example":
            return fake(req)
        assert req.headers["api-key"] == "fixture-east"
        if req.url.path.endswith("/files"):
            assert b"attachments.zip" in req.content
            return httpx.Response(200, json={"id": "file-east"})
        east.append(json.loads(req.content))
        return httpx.Response(200, json=answer("East", id="resp_east"))

    with running(
        tmp_path,
        provider,
        AZURE_OPENAI_BASE_URL_2="https://east.example",
        AZURE_OPENAI_API_KEY_2="fixture-east",
    ) as client:
        fid = upload(client, "notes.yaml")
        chat = send(client, files=[fid], options={"code": True, "persistent": True})
        wait_for(client, chat)
        wait_for(
            client,
            send(
                client,
                chat=chat,
                model="gpt-6.2-sol",
                options={"code": True, "pro": True, "effort": "high"},
            ),
        )
        wait_for(client, send(client, chat=chat, options={"code": True}))
    assert len(fake.created) == 2 and len(fake.uploads) == 1
    assert east[0]["reasoning"] == {"mode": "pro", "effort": "high"}
    assert east[0]["tools"][0]["container"]["file_ids"] == ["file-east"]
    assert fake.created[1]["tools"][0]["container"]["file_ids"] == ["file-1"]
    assert "reasoning" not in fake.created[1]
