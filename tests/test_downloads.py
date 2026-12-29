"""Public Markdown targets, file cards and ZIPs must all refer to the same bytes."""

import io
import json
import re
import sqlite3
import zipfile
from urllib.parse import unquote

import pytest
from fake_foundry import answer, running, send, wait_for

from app import sandbox

PAIR = (
    "[Before](sandbox:/mnt/data/before/report.csv) "
    "[After](sandbox:/mnt/data/after/report.csv)"
)
BEFORE = b"value\n12\n"
AFTER = b"value\n375\n"


def pair(fake, text=PAIR, annotations=None):
    fake.result = answer(text, annotations)
    fake.result["output"].insert(
        0, {"type": "code_interpreter_call", "container_id": "cntr"}
    )
    for folder, data in (("after", AFTER), ("before", BEFORE)):
        fake.assets[f"containers/cntr/files/{folder}/content"] = data
        fake.listing.append(
            {
                "id": folder,
                "path": f"/mnt/data/{folder}/report.csv",
                "bytes": len(data),
                "source": "assistant",
            }
        )


def inline(data):
    """Apply the shipped Markdown.tsx local() lookup, not file order."""
    turn = data["turns"][0]
    files = [
        f
        for f in data["files"]
        if f["turn"] == turn["id"] and f["kind"] == "output" and f["status"] == "ready"
    ]
    for url in re.findall(r"\]\(((?:sandbox:)?/mnt/data/[^)]+)\)", turn["answer"]):
        name = unquote(url).split("/")[-1]
        matches = [f for f in files if f["name"] == name]
        yield matches[0]["id"] if len(matches) == 1 else None


@pytest.mark.parametrize(
    "text",
    [
        PAIR,
        "sandbox:/mnt/data/before/report.csv and sandbox:/mnt/data/after/report.csv.",
    ],
)
def test_same_basename_survives_expiry_and_restart(tmp_path, fake, text):
    pair(fake, text)
    with running(tmp_path, fake) as c:
        chat = send(c, options={"code": True})
        data = wait_for(c, chat)
        assert len(data["files"]) == 2
        assert all(f["active"] for f in data["files"])
        turn = data["turns"][0]
        assert len(set(inline(data))) == 2
        event = c.get("/api/turns/" + turn["id"] + "/events").text
        assert json.loads(event.removeprefix("data: "))["answer"] == turn["answer"]
    with sqlite3.connect(tmp_path / "chat-v2.sqlite3") as db:
        assert db.execute("SELECT answer FROM turns").fetchone()[0] == text

    def expired(req):
        raise AssertionError("Local review must not contact Foundry")

    fake.assets.clear()
    fake.listing.clear()
    with running(tmp_path, expired) as c:
        saved = c.get("/api/chats/" + chat).json()
        assert [c.get("/api/files/" + fid).content for fid in inline(saved)] == [
            BEFORE,
            AFTER,
        ]
        archive = c.get("/api/turns/" + turn["id"] + "/archive")
        archive.raise_for_status()
        with zipfile.ZipFile(io.BytesIO(archive.content)) as z:
            assert z.testzip() is None
            assert set(z.namelist()) == {"before - report.csv", "after - report.csv"}
            assert z.read("before - report.csv") == BEFORE
            assert z.read("after - report.csv") == AFTER
    assert len(fake.created) == 1


def test_ambiguous_listing_never_falls_back_to_ready_sibling(client, fake):
    pair(fake)
    fake.listing.append({**fake.listing[0], "id": "duplicate"})
    fake.assets["containers/cntr/files/duplicate/content"] = b"not the answer"
    chat = send(client, options={"code": True})
    data = wait_for(client, chat)
    first, second = data["files"]
    assert list(inline(data)) == [first["id"], None]
    assert second["status"] == "failed" and "No file was substituted" in second["error"]
    assert client.get("/api/files/" + second["id"]).status_code == 409
    assert client.get("/api/turns/" + first["turn"] + "/archive").status_code == 409
    fake.listing.pop()
    client.post("/api/files/" + second["id"] + "/retry").raise_for_status()
    saved = wait_for(client, chat)
    assert [client.get("/api/files/" + fid).content for fid in inline(saved)] == [
        BEFORE,
        AFTER,
    ]
    assert len(fake.created) == 1


def test_unqualified_listing_and_late_citation_cannot_guess_directory(client, fake):
    pair(fake)
    fake.listing = [{"filename": "report.csv", "id": "before"}]
    data = wait_for(client, send(client, options={"code": True}))
    assert list(inline(data)) == [None, None]
    assert all(f["status"] == "failed" for f in data["files"])

    # A delayed annotation would formerly satisfy *either* link by basename.
    fake.listing.clear()
    fake.stream = (
        "data: "
        + json.dumps({"type": "response.completed", "response": fake.result})
        + "\n\n"
    ).encode()
    fake.result = answer(PAIR, [citation("before")])
    data = wait_for(client, send(client, options={"code": True}))
    assert list(inline(data)) == [None, None]
    assert len(fake.created) == 2


def citation(fid):
    return {
        "type": "container_file_citation",
        "container_id": "cntr",
        "file_id": fid,
        "filename": "report.csv",
    }


def test_mixed_cited_and_uncited_with_same_name(client, fake):
    # Listing confirms the bare citation belongs to the SECOND link.
    pair(
        fake,
        PAIR + " [Again](sandbox:/mnt/data/before/report.csv)",
        [citation("after")],
    )
    data = wait_for(client, send(client, options={"code": True}))
    assert len(data["files"]) == 2
    assert [client.get("/api/files/" + fid).content for fid in inline(data)] == [
        BEFORE,
        AFTER,
        BEFORE,
    ]


def test_legacy_collisions_and_traversal_are_inert():
    old = {
        "name": "report.csv",
        "source": json.dumps({"path": "/mnt/data/before/report.csv"}),
    }
    visible = sandbox.present(PAIR, [old])
    assert "before/report.csv" in visible and "[After](#file-unavailable)" in visible
    assert "sandbox:" not in sandbox.present(PAIR, [old, old])
    assert not list(sandbox.links("[bad](sandbox:/mnt/data/a/%2e%2e/report.csv)"))
    assert list(
        sandbox.links("[a](</mnt/data/b/a%20b.csv>)[b](sandbox:/mnt/data/b/x(1).csv)")
    ) == ["/mnt/data/b/a b.csv", "/mnt/data/b/x(1).csv"]


def test_prefixed_paths_in_other_folders_and_user_files_are_not_substitutes(
    client, fake
):
    pair(fake)
    fake.listing[0]["path"] = "/mnt/data/other/after-report.csv"
    fake.listing[1]["source"] = "user"
    data = wait_for(client, send(client, options={"code": True}))
    assert list(inline(data)) == [None, None]
    assert all(f["status"] == "failed" for f in data["files"])


def test_early_id_can_gain_a_name_without_a_second_file(client, fake):
    ann = citation("out")
    fake.assets["containers/cntr/files/out/content"] = BEFORE
    complete = answer("[Report](sandbox:/mnt/data/report.csv)", [ann])
    first = {key: value for key, value in ann.items() if key != "filename"}
    fake.stream = "".join(
        "data: " + json.dumps(event) + "\n\n"
        for event in [
            {"type": "response.output_text.annotation.added", "annotation": first},
            {"type": "response.completed", "response": complete},
        ]
    ).encode()
    data = wait_for(client, send(client, options={"code": True}))
    assert len(data["files"]) == 1 and data["files"][0]["name"] == "report.csv"
    assert list(inline(data)) == [data["files"][0]["id"]]
    assert not fake.gets and len(fake.created) == 1


def test_annotation_offsets_must_enclose_a_unique_link(client, fake):
    split = PAIR.index("[After]")
    anns = [
        dict(citation("after"), start_index=split, end_index=len(PAIR)),
        dict(citation("before"), start_index=0, end_index=split),
    ]
    pair(fake, annotations=anns)
    fake.listing.clear()
    data = wait_for(client, send(client, options={"code": True}))
    assert [client.get("/api/files/" + fid).content for fid in inline(data)] == [
        BEFORE,
        AFTER,
    ]
    assert len(data["files"]) == 2


def test_follow_up_keeps_both_results_and_names_after_expiry(client, fake):
    pair(fake)
    chat = send(client, options={"code": True})
    data = wait_for(client, chat)
    assert len(data["files"]) == 2
    fake.assets.clear()
    fake.listing.clear()
    fake.result = answer("Compared")
    wait_for(client, send(client, chat=chat, prompt="Compare", options={"code": True}))
    body = fake.created[-1]
    assert body["input"][1]["content"] == PAIR
    assert body["tools"][0]["container"]["file_ids"] == ["file-1", "file-2"]
    for raw, folder, value in zip(
        fake.uploads, ["before", "after"], [BEFORE, AFTER], strict=True
    ):
        assert (folder + " - report.csv").encode() in raw and value in raw
        assert f"/mnt/data/{folder}/report.csv" in str(body["input"][-1])


def test_conflicting_paths_for_same_container_id_are_ambiguous(client, fake):
    pair(fake)
    fake.listing[0]["id"] = "before"
    data = wait_for(client, send(client, options={"code": True}))
    assert list(inline(data)) == [None, None]
    assert all(f["status"] == "failed" for f in data["files"])


def test_code_examples_are_not_downloads_or_rewritten():
    code = "```\n[Sample](sandbox:/mnt/data/example.csv)\n```"
    assert not list(sandbox.links(code))
    assert sandbox.present(code, [{"name": "example.csv", "source": None}]) == code


def test_unsaved_replacement_does_not_silently_supply_an_older_version(client, fake):
    def result(fid):
        return answer("[Report](sandbox:/mnt/data/report.csv)", [citation(fid)])

    options = {"code": True}
    fake.assets["containers/cntr/files/old/content"] = BEFORE
    fake.result = result("old")
    chat = send(client, prompt="Generate", options=options)
    old = wait_for(client, chat)["files"][0]
    assert old["active"]
    fake.result = result("new")
    wait_for(client, send(client, chat=chat, prompt="Update", options=options))
    current = client.get("/api/chats/" + chat).json()
    assert current["files"][-1]["status"] == "failed"
    assert not current["files"][0]["active"]
    assert client.get("/api/files/" + old["id"]).content == BEFORE

    fake.result = answer("OK")
    wait_for(client, send(client, chat=chat, prompt="Review latest", options=options))
    assert "file_ids" not in fake.created[-1]["tools"][0]["container"]
    # Deliberately re-enabling the older version still works.
    client.patch("/api/files/" + old["id"], json={"active": True}).raise_for_status()
    wait_for(client, send(client, chat=chat, prompt="Review original", options=options))
    assert fake.created[-1]["tools"][0]["container"]["file_ids"] == ["file-1"]


def test_reference_destinations_and_url_labels():
    text = (
        "[Old][1] [New][2]\n\n"
        "[1]: /mnt/data/before/report.csv\n"
        "[2]: sandbox:/mnt/data/after/report.csv"
    )
    assert list(sandbox.links(text)) == list(sandbox.links(PAIR))
    old = {
        "name": "report.csv",
        "source": json.dumps({"path": "/mnt/data/before/report.csv"}),
    }
    assert "[2]: #file-unavailable" in sandbox.present(text, [old])
    assert list(
        sandbox.links("[sandbox:/mnt/data/a.csv](sandbox:/mnt/data/b.csv)")
    ) == ["/mnt/data/b.csv"]
