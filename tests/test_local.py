"""Local byte integrity and deployment configuration failures."""

import sqlite3

import httpx
import pytest
from fake_foundry import ENV, answer, post, running, send, upload, wait_for

from app.config import load


def output(tmp_path, fake):
    fake.result = answer(
        "[Receipt](sandbox:/mnt/data/receipt.csv)",
        [
            {
                "type": "container_file_citation",
                "container_id": "cntr",
                "file_id": "out",
                "filename": "receipt.csv",
            }
        ],
    )
    fake.assets = {"containers/cntr/files/out/content": b"value,100"}
    with running(tmp_path, fake) as client:
        data = wait_for(client, send(client, options={"code": True}))
    return data["files"][0]


@pytest.mark.parametrize("replacement", [None, b"short", b"value,999"])
def test_damaged_bytes_cannot_be_served_zipped_or_reused(tmp_path, fake, replacement):
    f = output(tmp_path, fake)
    with running(tmp_path, fake) as client:
        path = tmp_path / "files-v2" / f["id"]
        url = "/api/files/" + f["id"]
        assert client.get(url).content == b"value,100"
        if replacement is not None:
            path.write_bytes(replacement)
        else:
            path.unlink()
        assert client.get(url).status_code == 410
        assert client.get("/api/turns/" + f["turn"] + "/archive").status_code == 410
        assert not list(path.parent.glob("*.part"))
        rejected = post(client, chat=f["chat"], prompt="Edit", options={"code": True})
        assert rejected.status_code == 422 and "receipt.csv" in rejected.text
        assert not fake.uploads and len(fake.created) == 1


def test_large_damaged_file_stops_before_any_upload(client, tmp_path, fake):
    files = [upload(client, "report.pdf"), upload(client, "large.zip", b"a" * 500000)]
    (tmp_path / "files-v2" / files[-1]).write_bytes(b"b" * 500000)
    chat = send(client, files=files, options={"code": True})
    t = wait_for(client, chat, "failed")["turns"][0]
    assert "large.zip" in t["error"] and not fake.uploads and not fake.created


@pytest.mark.parametrize("renamed", [False, True])
def test_restart_on_either_side_of_atomic_rename_needs_no_remote(
    tmp_path, fake, renamed
):
    f = output(tmp_path, fake)
    path = tmp_path / "files-v2" / f["id"]
    if not renamed:
        path.replace(path.with_suffix(".part"))
    path.with_name("abandoned.part").write_bytes(b"junk")
    with sqlite3.connect(tmp_path / "chat-v2.sqlite3") as db:
        # Simulate exit after committing the final length and digest, before ready.
        db.execute("UPDATE files SET status='saving',active=0")
    contacted = []

    def expired(req):
        contacted.append(req.url.path)
        return httpx.Response(410)

    with running(tmp_path, expired) as client:
        saved = wait_for(client, f["chat"])["files"][0]
        assert saved["status"] == "ready" and saved["active"]
        assert client.get("/api/files/" + f["id"]).content == b"value,100"
        assert not list(path.parent.glob("*.part"))
    assert not contacted and len(fake.created) == 1


def test_restart_never_promotes_a_partial_or_changed_file(tmp_path, fake):
    f = output(tmp_path, fake)
    path = tmp_path / "files-v2" / f["id"]
    path.unlink()
    path.with_suffix(".part").write_bytes(b"value,999")
    with sqlite3.connect(tmp_path / "chat-v2.sqlite3") as db:
        db.execute("UPDATE files SET status='saving',active=0")
    with running(tmp_path, lambda req: httpx.Response(410)) as client:
        assert wait_for(client, f["chat"])["files"][0]["status"] == "failed"
        assert client.get("/api/files/" + f["id"]).status_code == 409
    assert not path.exists() and not path.with_suffix(".part").exists()


@pytest.mark.parametrize(
    "key,value",
    [
        ("MAX_OUTPUT_TOKENS", "not-a-number"),
        ("MAX_OUTPUT_TOKENS", "10"),
        ("STREAM", "sometimes"),
        ("BASE_URL", "https://[broken"),
        ("BASE_URL", "https://test.example:invalid/"),
    ],
)
def test_bad_setting_is_isolated_and_secret_free(tmp_path, fake, key, value):
    with running(tmp_path, fake) as client:
        chat = send(client)
        wait_for(client, chat)
    with running(tmp_path, fake, **{f"AZURE_OPENAI_{key}_2": value}) as client:
        home = client.get("/api/home").json()
        assert home["issues"] and {m["id"] for m in home["models"]} == {
            "my-alias",
            "gpt-6.1-terra",
            "unknown",
        }
        assert value not in str(home["issues"]) and ENV[
            "AZURE_OPENAI_API_KEY"
        ] not in str(home)
        assert client.get("/api/chats/" + chat).json()["turns"][0]["answer"] == "Done"
        assert post(client, model="gpt-6.2-sol").status_code == 400
        assert len(fake.created) == 1


def test_blank_upload_limit_and_duplicate_names_do_not_break_startup():
    settings = load(
        {**ENV, "APP_MAX_UPLOAD_MB": "", "AZURE_OPENAI_DEPLOYMENT_5": "my-alias"}
    )
    assert settings.issues and settings.max_upload == 512 * 1024**2
    assert "my-alias" not in settings.deployments
    assert "gpt-6.2-sol" in settings.deployments
    invalid = load({**ENV, "APP_MAX_UPLOAD_MB": "500MB"})
    assert invalid.issues and invalid.max_upload == 1024**2


def test_original_env_and_numbered_restrictions():
    env = {
        "AZURE_OPENAI_BASE_URL": "https://test.services.ai.azure.com/",
        "AZURE_OPENAI_DEPLOYMENT": "gpt-6.3-astra",
        "AZURE_OPENAI_API_KEY": "fixture",
        "AZURE_OPENAI_PERSISTENT_1": "off",
        "AZURE_OPENAI_STREAM_1": "no",
        "AZURE_OPENAI_REASONING_EFFORTS_1": "low,high",
        "AZURE_OPENAI_DEFAULT_REASONING_EFFORT_1": "high",
        "AZURE_OPENAI_MAX_OUTPUT_TOKENS_1": "8192",
    }
    dep = load(env).deployments["gpt-6.3-astra"]
    assert dep.url == "https://test.services.ai.azure.com/openai/v1/"
    assert not dep.stream and not dep.model.persistent
    assert dep.model.efforts == ["low", "high"]
    assert dep.model.defaults.limit == 8192 and dep.model.defaults.effort == "high"


def test_equal_model_labels_remain_distinguishable_across_profile_switch(
    tmp_path, fake
):
    with running(
        tmp_path,
        fake,
        AZURE_OPENAI_LABEL_4="West",
        AZURE_OPENAI_DEPLOYMENT_5="production",
        AZURE_OPENAI_LABEL_5="West",
        AZURE_OPENAI_DEPLOYMENT_6="gpt-6.3-astra-2026-09-01",
        AZURE_OPENAI_DEPLOYMENT_7="gpt-6.3-astra-2026-12-01",
    ) as client:
        models = client.get("/api/home").json()["models"]
        assert len({m["label"] for m in models}) == len(models)
        assert [m["label"] for m in models[3:]] == [
            "West · unknown",
            "West · production",
            "GPT-6.3 Astra · 2026-09-01",
            "GPT-6.3 Astra · 2026-12-01",
        ]
        result = client.post(
            "/api/profile", json={"model": "production", "family": "gpt-6.3-astra"}
        ).json()
        assert result["label"] == "West · production" and result["persistent"]
        wait_for(client, send(client, model=result["id"], options={"persistent": True}))
        assert fake.created[0]["model"] == "production"


def test_clean_startup_without_credentials_is_local_and_versioned(tmp_path, fake):
    from fastapi.testclient import TestClient

    from app import __version__
    from app.main import create_app

    app = create_app(load({"APP_DATA_DIR": str(tmp_path)}), httpx.MockTransport(fake))
    with TestClient(app) as client:
        result = client.get("/api/health").json()
        assert result == {"ok": True, "configured": False, "version": __version__}
        assert (
            "AZURE_OPENAI_DEPLOYMENT_1" in client.get("/api/home").json()["issues"][0]
        )
        assert client.get("/").is_success and not fake.created
