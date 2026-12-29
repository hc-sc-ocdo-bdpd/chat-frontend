from __future__ import annotations

import asyncio
import json
import re
import time
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit
from zipfile import ZipFile

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field
from starlette.background import BackgroundTask

from . import __version__, attachments, inputs
from .config import ROOT, Options, load
from .runner import Runner
from .store import ACTIVE, Store, pack, public_file, public_turn, uid


class Form(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class Send(Form):
    id: str = Field(pattern=r"^[a-f0-9]{32}$")
    chat: str | None = None
    project: str | None = None
    prompt: str = Field(max_length=2_000_000)
    model: str
    options: Options
    files: list[str] = Field(default_factory=list, max_length=300)


class Project(Form):
    name: str = Field(min_length=1, max_length=100)
    instructions: str = Field("", max_length=30000)
    model: str | None = None
    files: list[str] = Field(default_factory=list, max_length=300)


class Changes(Form):
    title: str | None = Field(None, min_length=1, max_length=160)
    pinned: bool | None = None
    project: str | None = None
    unread: bool | None = None


class Profile(Form):
    model: str
    family: str


class Toggle(Form):
    active: bool


def require(ok, message, status=400):
    if not ok:
        raise HTTPException(status, message)


def create_app(settings=None, transport=None):
    @asynccontextmanager
    async def lifespan(app):
        nonlocal db, runner, config
        if settings is None:
            load_dotenv(ROOT / ".env")
        config = settings or load()
        db = Store(config.data)
        for name, dep in config.deployments.items():
            if dep.choices:
                binding = db.one(
                    "SELECT value FROM meta WHERE key=?", dep.preference_key
                )
                if binding and binding["value"] in dep.choices:
                    config.deployments[name] = replace(
                        dep, model=dep.choices[binding["value"]]
                    )
        runner = Runner(db, config, transport)
        app.state.runner = runner
        runner.recover()
        try:
            yield
        finally:
            await runner.shutdown()
            db.db.close()

    db = runner = config = None
    app = FastAPI(
        version=__version__,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )

    def row(table, id):
        r = db.row(table, id)
        require(r, "Item not found.", 404)
        return r

    @app.middleware("http")
    async def security(request: Request, call_next):
        origin = request.headers.get("origin")
        if request.url.path.startswith("/api/"):
            if request.headers.get("sec-fetch-site") == "cross-site" or (
                origin and urlsplit(origin).netloc != request.headers.get("host")
            ):
                return JSONResponse(
                    {"detail": "Use the local app to access this resource."}, 403
                )
            if (
                request.method not in ("GET", "HEAD")
                and request.headers.get("x-chat") != "1"
            ):
                return JSONResponse({"detail": "Missing local request header."}, 403)
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; frame-ancestors 'none'; object-src 'none'; img-src 'self' data: blob:; font-src 'self' data:; style-src 'self' 'unsafe-inline'; base-uri 'none'; form-action 'self'"
        )
        if not request.url.path.startswith("/assets/"):
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.get("/api/health")
    async def health():
        return {
            "ok": True,
            "configured": bool(config.deployments),
            "version": __version__,
        }

    @app.get("/api/home")
    async def home():
        projects = db.all("SELECT * FROM projects ORDER BY updated DESC")
        for p in projects:
            p["files"] = [
                public_file(f)
                for f in db.all(
                    "SELECT * FROM files WHERE project=? ORDER BY created", p["id"]
                )
            ]
        return {
            "models": [d.model for d in config.deployments.values()],
            "issues": config.issues,
            "projects": projects,
            "chats": db.listing(),
            "maxUpload": config.max_upload,
        }

    @app.post("/api/profile")
    async def bind_profile(binding: Profile):
        dep = config.deployments.get(binding.model)
        require(
            dep and binding.family in dep.choices,
            "Select a valid model for this alias.",
            422,
        )
        require(
            not db.one(
                "SELECT 1 FROM turns WHERE model=? AND state IN (?,?,?,?)",
                binding.model,
                *ACTIVE,
            ),
            "Wait for the active reply on this deployment before changing its profile.",
            409,
        )
        mapped = dep.choices[binding.family]
        with db.db:
            db.db.execute(
                "INSERT OR REPLACE INTO meta VALUES(?,?)",
                (dep.preference_key, binding.family),
            )
        config.deployments[binding.model] = replace(dep, model=mapped)
        return mapped

    @app.get("/api/library")
    async def library(q: str = ""):
        return [
            public_file(f)
            for f in db.all(
                """SELECT * FROM files
          WHERE (chat IS NOT NULL OR project IS NOT NULL) AND instr(fold(name),fold(?))
          ORDER BY created DESC LIMIT 300""",
                q.strip(),
            )
        ]

    @app.get("/api/search")
    async def search(q: str):
        return db.listing(q.strip())

    @app.get("/api/chats/{id}")
    async def chat(id: str):
        row("chats", id)
        return db.detail(id)

    @app.patch("/api/chats/{id}")
    async def change_chat(id: str, changes: Changes):
        row("chats", id)
        values = changes.model_dump(exclude_unset=True)
        for k in ["title", "pinned", "unread"]:
            require(k not in values or values[k] is not None, "Invalid chat property.")
        if "project" in values:
            require(
                not db.busy(chat=id),
                "Stop the current reply before moving this chat.",
                409,
            )
            if values["project"]:
                row("projects", values["project"])
        if values:
            with db.db:
                db.update("chats", id, **values)
        return {"ok": True}

    @app.delete("/api/chats/{id}")
    async def delete_chat(id: str):
        row("chats", id)
        require(not db.busy(chat=id), "Stop the reply before deleting this chat.", 409)
        files = db.all("SELECT * FROM files WHERE chat=?", id)
        with db.db:
            db.db.execute("DELETE FROM chats WHERE id=?", (id,))
        for f in files:
            task = runner.transfers.get(f["id"])
            if task:
                task.cancel()
        db.forget(files)
        return {"ok": True}

    @app.post("/api/projects")
    async def save_project(data: Project, id: str | None = None):
        require(
            not data.model or data.model in config.deployments,
            "Select a configured deployment.",
        )
        new = id is None
        if not new:
            row("projects", id)
            require(
                not db.busy(project=id),
                "Wait for this project’s replies before editing it.",
                409,
            )
        id = id or uid()
        for fid in data.files:
            f = row("files", fid)
            require(
                not f["chat"] and f["project"] in (None, id),
                "This file belongs to another chat or project.",
            )
        removed = [
            f
            for f in db.all("SELECT * FROM files WHERE project=?", id)
            if f["id"] not in data.files
        ]
        with db.db:
            fields = {
                "name": data.name,
                "instructions": data.instructions,
                "model": data.model,
                "updated": time.time(),
            }
            if new:
                db.insert("projects", id=id, **fields)
            else:
                db.update("projects", id, **fields)
            for fid in data.files:
                db.update("files", fid, kind="project", project=id)
            for f in removed:
                db.db.execute("DELETE FROM files WHERE id=?", (f["id"],))
        db.forget(removed)
        return {"id": id}

    @app.delete("/api/projects/{id}")
    async def delete_project(id: str):
        row("projects", id)
        require(
            not db.busy(project=id),
            "Wait for this project’s replies before deleting it.",
            409,
        )
        files = db.all("SELECT * FROM files WHERE project=?", id)
        with db.db:
            db.db.execute("DELETE FROM projects WHERE id=?", (id,))
        db.forget(files)
        return {"ok": True}

    @app.post("/api/files")
    async def upload(name: str, request: Request):
        require(len(name) <= 512 and name.strip(), "Invalid filename.")
        length = request.headers.get("content-length")
        expected = int(length) if length and length.isdecimal() else None
        if expected is not None:
            require(
                expected <= config.max_upload,
                "File exceeds the configured upload limit.",
                413,
            )
        id = uid()
        try:
            size, digest = await attachments.save_bytes(
                db.blobs / id, request.stream(), config.max_upload, expected
            )
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        with db.db:
            db.insert(
                "files",
                id=id,
                name=attachments.clean(name),
                size=size,
                sha=digest,
                path="files-v2/" + id,
                kind="input",
                created=time.time(),
            )
        return public_file(row("files", id))

    @app.get("/api/files/{id}")
    async def download(id: str, preview: bool = False):
        f = row("files", id)
        require(f["status"] == "ready", "This file isn’t available yet.", 409)
        path = db.path(f)
        try:
            await asyncio.to_thread(attachments.checked, path, f)
        except ValueError as exc:
            raise HTTPException(410, str(exc)) from exc
        mime = {
            ".jpg": "image/jpeg",
            ".jpeg": "image/jpeg",
            ".png": "image/png",
            ".webp": "image/webp",
            ".gif": "image/gif",
        }.get(Path(f["name"]).suffix.lower())
        return FileResponse(
            path,
            filename=attachments.clean(f["name"]),
            media_type=mime or "application/octet-stream",
            content_disposition_type="inline" if preview and mime else "attachment",
        )

    @app.patch("/api/files/{id}")
    async def toggle(id: str, body: Toggle):
        f = row("files", id)
        require(f["chat"] and f["status"] == "ready", "Select a saved chat file.")
        with db.db:
            db.update("files", id, active=int(body.active))
        return {"ok": True}

    @app.delete("/api/files/{id}")
    async def unstage(id: str):
        f = row("files", id)
        require(
            not f["chat"] and not f["project"],
            "This file has already been attached.",
            409,
        )
        with db.db:
            db.db.execute("DELETE FROM files WHERE id=?", (id,))
        db.forget([f])
        return {"ok": True}

    @app.post("/api/files/{id}/retry")
    async def retry_file(id: str):
        f = row("files", id)
        require(
            f["source"] and f["status"] == "failed",
            "No failed transfer for this file.",
            409,
        )
        with db.db:
            db.update("files", id, status="saving", error=None)
        runner.start_file(id)
        return {"ok": True}

    @app.get("/api/turns/{id}/archive")
    async def zip_files(id: str):
        files = db.all(
            "SELECT * FROM files WHERE turn=? AND kind='output' ORDER BY created,rowid",
            id,
        )
        require(
            files and all(f["status"] == "ready" for f in files),
            "Some files have not been saved.",
            409,
        )

        def create():
            used = set()
            with NamedTemporaryFile(dir=db.blobs, suffix=".part", delete=False) as tmp:
                try:
                    with ZipFile(tmp, "w") as z:
                        for f in files:
                            z.write(
                                attachments.checked(db.path(f), f),
                                attachments.unique_name(f["name"], used),
                            )
                    return Path(tmp.name)
                except Exception:
                    Path(tmp.name).unlink(missing_ok=True)
                    raise

        try:
            path = await asyncio.to_thread(create)
        except ValueError as exc:
            raise HTTPException(410, str(exc)) from exc
        return FileResponse(
            path,
            filename="downloads.zip",
            media_type="application/zip",
            background=BackgroundTask(path.unlink, missing_ok=True),
        )

    @app.post("/api/turns")
    async def send(data: Send):
        # A lost acknowledgement is safe to replay. Never acknowledge a
        # different draft just because it reused the same client key.
        def receipt():
            existing = db.row("turns", data.id)
            if existing:
                require(
                    (not data.chat or existing["chat"] == data.chat)
                    and existing["prompt"] == data.prompt
                    and existing["model"] == data.model
                    and json.loads(existing["inputs"]) == data.files
                    and json.loads(existing["options"]) == data.options.model_dump(),
                    "This send ID already belongs to a different message. Refresh this chat.",
                    409,
                )
                return {"chat": existing["chat"], "id": data.id}

        if previous := receipt():
            return previous
        require(data.prompt or data.files, "Write a message or attach a file.")
        require(data.model in config.deployments, "Choose a configured deployment.")
        dep = config.deployments[data.model]
        try:
            dep.model.validate_options(data.options)
        except ValueError as e:
            raise HTTPException(422, str(e)) from e
        chat = data.chat or uid()

        def selection():
            revision = None
            if data.chat:
                c = row("chats", chat)
                require(not db.busy(chat=chat), "A reply is already running here.", 409)
                require(
                    c["project"] == data.project,
                    "Project changed. Refresh this chat.",
                    409,
                )
                revision = c["updated"]
            project = row("projects", data.project) if data.project else None
            files = {
                f["id"]: f
                for f in db.all(
                    """SELECT * FROM files WHERE (chat=? OR project=?)
                       AND active=1 AND status='ready' ORDER BY created,rowid""",
                    chat,
                    data.project,
                )
            }
            for fid in data.files:
                f = files.get(fid) or db.row("files", fid)
                require(
                    f,
                    "An attachment is missing or expired. Remove it and attach it again.",
                    404,
                )
                require(
                    not f["project"]
                    and f["chat"] in (None, chat)
                    and f["status"] == "ready",
                    f"“{f['name']}” is unavailable in this chat.",
                )
                files[fid] = f
            return revision, project, files

        snapshot = selection()
        _, project, files = snapshot
        if files:
            # Reject predictable failures *before* clearing the browser draft,
            # binding any uploads or starting the paid job. No SQL in the worker.
            try:
                await asyncio.to_thread(
                    inputs.plan,
                    db,
                    list(files.values()),
                    data.options,
                    dep.model,
                    preview=True,
                )
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc
            if previous := receipt():
                return previous
            require(
                config.deployments.get(data.model) is dep and selection() == snapshot,
                "The model or chat files changed. Refresh and check them before sending.",
                409,
            )
        now = time.time()
        with db.db:
            if not data.chat:
                title = re.sub(r"\s+", " ", data.prompt)
                if data.files:
                    first = files[data.files[0]]["name"]
                    if len(first) > 42 and title:
                        first = first[:28] + "…" + first[-12:]
                    if len(data.files) > 1:
                        first += f" +{len(data.files) - 1}"
                    title = f"{first} · {title}" if title else first
                title = title[:80]
                db.insert(
                    "chats",
                    id=chat,
                    title=title,
                    project=data.project,
                    model=data.model,
                    updated=now,
                )
            else:
                db.update("chats", chat, model=data.model, updated=now, unread=0)
            for fid in data.files:
                db.update("files", fid, chat=chat, active=1)
            db.insert(
                "turns",
                id=data.id,
                chat=chat,
                prompt=data.prompt,
                model=data.model,
                resource=dep.url,
                options=data.options.model_dump_json(),
                inputs=pack(data.files),
                context=pack(list(files)),
                instructions=project["instructions"] if project else "",
                state="preparing",
                stage="Preparing",
                started=now,
            )
        runner.start(data.id)
        return {"id": data.id, "chat": chat}

    @app.post("/api/turns/{id}/stop")
    async def stop(id: str):
        turn = row("turns", id)
        if turn["state"] == "interrupted":
            require(
                not db.busy(chat=turn["chat"]),
                "Stop the active reply in this chat first.",
                409,
            )
        runner.stop(id)
        return {"ok": True}

    @app.post("/api/turns/{id}/resume")
    async def reconnect(id: str):
        t = row("turns", id)
        require(
            t["state"] == "interrupted" and t["response"],
            "No saved response to check.",
            409,
        )
        require(not db.busy(chat=t["chat"]), "A reply is already running here.", 409)
        db.checkpoint(id, state="running", stage="Reconnecting", ended=None, error=None)
        runner.start(id)
        return {"ok": True}

    @app.get("/api/turns/{id}/events")
    async def observe(id: str):
        row("turns", id)

        async def stream():
            previous = None
            previous_answer = ""
            last = 0
            while True:
                t = db.row("turns", id)
                if not t:
                    return
                if t != previous:
                    # Every new SSE connection gets a full snapshot. On that
                    # connection append only new tokens, replacing on correction.
                    outputs = (
                        db.all(
                            "SELECT name,source FROM files WHERE turn=? AND kind='output'",
                            id,
                        )
                        if "/mnt/data/" in t["answer"]
                        else ()
                    )
                    data = public_turn(t, outputs)
                    answer = data["answer"]
                    if (
                        previous
                        and answer.startswith(previous_answer)
                        and t["state"] in ACTIVE
                    ):
                        data["append"] = data.pop("answer")[len(previous_answer) :]
                    previous_answer = answer
                    yield "data: " + pack(data) + "\n\n"
                    previous = t
                    last = time.monotonic()
                elif time.monotonic() - last > 12:
                    yield ": ping\n\n"
                    last = time.monotonic()
                if t["state"] not in ACTIVE:
                    return
                await asyncio.sleep(0.15 if t["stage"] == "Writing" else 0.5)

        return StreamingResponse(
            stream(),
            media_type="text/event-stream",
            headers={"X-Accel-Buffering": "no"},
        )

    dist = ROOT / "vendor/ui"
    if dist.exists():
        app.mount("/", StaticFiles(directory=dist, html=True), name="web")
    return app


app = create_app()
