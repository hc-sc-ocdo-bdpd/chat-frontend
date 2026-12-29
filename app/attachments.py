"""Keep original bytes on local disk. Never open a path supplied by a model."""

from __future__ import annotations

import asyncio
import json
import re
import time
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote
from zipfile import ZipFile

from .azure import ProviderError
from .store import pack, uid

MB = 1024**2
IMAGES = {".png", ".jpg", ".jpeg", ".gif", ".webp"}
DOCUMENTS = {".pdf", ".doc", ".docx", ".ppt", ".pptx", ".rtf", ".odt"}
# Spreadsheets and archives need Python access to the full file.
CODE_TYPES = {
    ".c",
    ".cs",
    ".cpp",
    ".csv",
    ".doc",
    ".docx",
    ".html",
    ".java",
    ".json",
    ".md",
    ".pdf",
    ".php",
    ".pptx",
    ".py",
    ".rb",
    ".tex",
    ".txt",
    ".css",
    ".js",
    ".sh",
    ".ts",
    ".jpeg",
    ".jpg",
    ".gif",
    ".pkl",
    ".png",
    ".tar",
    ".xlsx",
    ".xml",
    ".zip",
}
TEXT_TYPES = {
    ".json",
    ".md",
    ".markdown",
    ".txt",
    ".xml",
    ".yml",
    ".yaml",
    ".toml",
    ".html",
    ".css",
    ".js",
    ".ts",
    ".jsx",
    ".tsx",
    ".py",
    ".sh",
    ".ps1",
    ".go",
    ".kt",
    ".java",
    ".c",
    ".cs",
    ".cpp",
    ".h",
    ".rb",
    ".rs",
    ".swift",
    ".sql",
    ".log",
    ".tex",
    ".rst",
    ".r",
    ".diff",
    ".patch",
    ".svg",
    ".vue",
    ".ini",
    ".mjs",
    ".svelte",
}


def clean(name):
    result = re.sub(
        r"[\x00-\x1f\x7f\u202a-\u202e\u2066-\u2069]",
        "",
        name.replace("\\", "/").split("/")[-1],
    ).strip(" .")
    return result[-200:] or "attachment"


def unique_name(name, used):
    candidate = clean(name)
    base = Path(candidate)
    n = 2
    while candidate.casefold() in used:
        candidate = f"{base.stem} ({n}){base.suffix}"
        n += 1
    used.add(candidate.casefold())
    return candidate


async def save_bytes(path, stream, maximum, expected=None):
    size = 0
    digest = sha256()
    tmp = path.with_suffix(".part")
    try:
        with tmp.open("wb") as out:
            async for block in stream:
                size += len(block)
                if size > maximum:
                    raise ValueError(f"File exceeds the {maximum // MB} MB limit.")
                digest.update(block)
                await asyncio.to_thread(out.write, block)
        if expected is not None and size != expected:
            raise ValueError("File transfer ended early. Try again.")
        if not size:
            raise ValueError("This file is empty.")
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)
    return size, digest.hexdigest()


def bundle(path, members):
    used = set()
    with ZipFile(path, "w") as archive:
        for name, source in members:
            archive.write(source, unique_name(name, used))
    if path.stat().st_size > 512 * MB:
        raise ValueError(
            "The combined archive exceeds 512 MB. Send fewer files at once."
        )


async def upload_cached(db, api, resource, f, path, name):
    cached = db.one(
        "SELECT * FROM uploads WHERE file=? AND resource=?", f["id"], resource
    )
    if cached and name == f["name"]:
        if time.time() - cached["checked"] < 300:
            return cached["remote"]
        try:
            await api.get("files/" + cached["remote"])
        except ProviderError as err:
            if err.status not in (404, 410):
                raise
        else:
            with db.db:
                db.db.execute(
                    "UPDATE uploads SET checked=? WHERE file=? AND resource=?",
                    (time.time(), f["id"], resource),
                )
            return cached["remote"]
    remote = await api.upload(path, name)
    if name == f["name"]:
        with db.db:
            db.db.execute(
                "INSERT OR REPLACE INTO uploads VALUES(?,?,?,?)",
                (f["id"], resource, remote, time.time()),
            )
    return remote


async def prepare(db, api, turn, options):
    files = [db.row("files", i) for i in json.loads(turn["context"])]
    parts = []
    ids = []
    descriptions = []
    used = set()
    inline_budget = 384 * 1024
    file_budget = 49 * MB
    with TemporaryDirectory(dir=db.data) as tmp:
        grouped = []
        for i, f in enumerate(files):
            if not f or f["status"] != "ready" or not db.path(f).is_file():
                raise ValueError(
                    "A selected file is missing. Check the files in this chat."
                )
            path = db.path(f)
            name = unique_name(f["name"], used)
            ext = Path(name).suffix.lower()
            db.checkpoint(
                turn["id"], stage=f"Preparing {i + 1} of {len(files)} · {name}"
            )
            if len(files) > 50:
                grouped.append((name, path))
                continue
            if ext in TEXT_TYPES and f["size"] <= inline_budget:
                try:
                    text = path.read_text("utf-8-sig")
                    if "\x00" not in text:
                        parts.append(
                            {
                                "type": "input_text",
                                "text": f"Attached text file {json.dumps(name)}:\n{text}\n[End of file]",
                            }
                        )
                        inline_budget -= f["size"]
                        if not options.code:
                            continue
                except UnicodeError:
                    pass
            direct = ext in IMAGES | DOCUMENTS and f["size"] < file_budget
            if not direct and not options.code:
                raise ValueError(
                    f"Enable Code Interpreter to use {name}, or exclude it from this chat."
                )
            if not direct and ext not in CODE_TYPES:
                grouped.append((name, path))
                continue
            try:
                remote = await upload_cached(db, api, turn["resource"], f, path, name)
            except ProviderError as exc:
                if (
                    options.code
                    and exc.status == 400
                    and "extension" in str(exc).lower()
                ):
                    grouped.append((name, path))
                    continue
                raise
            if direct:
                file_budget -= f["size"]
                parts.append(
                    {
                        "type": "input_image" if ext in IMAGES else "input_file",
                        "file_id": remote,
                    }
                )
            else:
                ids.append(remote)
                descriptions.append(name)
        if grouped:
            if not options.code:
                raise ValueError("Enable Code Interpreter for this group of files.")
            name = unique_name("attachments.zip", used)
            db.checkpoint(
                turn["id"], stage=f"Packing {len(grouped)} files for analysis"
            )
            path = Path(tmp) / name
            await asyncio.to_thread(bundle, path, grouped)
            ids.append(await api.upload(path, name))
            descriptions.append(
                name + " containing " + ", ".join(n for n, _ in grouped)
            )
    if descriptions:
        parts.append(
            {
                "type": "input_text",
                "text": "Files available in Code Interpreter: "
                + json.dumps(descriptions, ensure_ascii=False),
            }
        )
    parts.append(
        {
            "type": "input_text",
            "text": turn["prompt"] or "Please review the attached files.",
        }
    )
    return parts, ids


def links(text):
    # Only parse sandbox destinations. Ignore arbitrary absolute paths in prose or code.
    for match in re.finditer(
        r"(?:sandbox:|\]\(<?)(/mnt/data/[^\n<>]+?)(?=\)(?:[\s.,;:!?*]|$)|>|\n|$)",
        text or "",
    ):
        path = unquote(match[1]).rstrip(" .")
        if ".." not in Path(path).parts and path != "/mnt/data/":
            yield path


def extract(response):
    answers, summaries, refs, citations, containers = [], [], [], [], []
    deadline = None
    for item in response.get("output") or []:
        kind = item.get("type")
        if kind == "reasoning_deadline":
            deadline = item.get("deadline")
        if kind == "reasoning":
            summaries.extend(
                s["text"] for s in item.get("summary") or [] if s.get("text")
            )
        if kind == "code_interpreter_call" and item.get("container_id"):
            containers.append(item["container_id"])
        if kind != "message":
            continue
        for block in item.get("content", []):
            if not isinstance(block, dict):
                continue
            text = block.get("text") or block.get("refusal")
            if text:
                answers.append(text)
            for ann in block.get("annotations", []):
                if ann.get("type") == "url_citation" and re.match(
                    "^https?://", ann.get("url", "")
                ):
                    refs.append(
                        {"url": ann["url"], "title": ann.get("title") or ann["url"]}
                    )
                if ann.get("type") in (
                    "container_file_citation",
                    "file_path",
                ) and ann.get("file_id"):
                    cid = ann.get("container_id")
                    if cid and cid not in containers:
                        containers.append(cid)
                    targets = list(links(text))
                    name = ann.get("filename") or ann.get("path")
                    if not name and len(targets) == 1:
                        name = targets[0]
                    citations.append(
                        {
                            "cid": cid,
                            "fid": ann["file_id"],
                            "name": clean(unquote(name or ann["file_id"])),
                        }
                    )
    return {
        "answer": "\n\n".join(answers),
        "summary": "\n\n".join(summaries),
        "refs": pack(refs),
        "deadline": deadline,
        "containers": pack(list(dict.fromkeys(containers))),
    }, citations


def register_outputs(db, turn, citations, final):
    """Record exact citation IDs before any I/O. Resolve uncited paths only in this response."""
    existing = [
        (f, json.loads(f["source"]))
        for f in db.all(
            "SELECT * FROM files WHERE turn=? AND kind='output' AND source IS NOT NULL",
            turn["id"],
        )
    ]
    candidates = list(citations)
    containers = json.loads(turn["containers"])
    if final and json.loads(turn["options"]).get("code"):
        for path in dict.fromkeys(links(turn["answer"])):
            name = clean(path)
            matching = [
                c for c in candidates + [s for _, s in existing] if c["name"] == name
            ]
            if not matching:
                candidates.append(
                    {"name": name, "path": path, "containers": containers}
                )
    with db.db:
        for source in candidates:
            if any(
                (
                    source.get("fid")
                    and (s.get("fid"), s.get("cid"))
                    == (source["fid"], source.get("cid"))
                )
                or (source.get("path") and source["path"] == s.get("path"))
                for _, s in existing
            ):
                continue
            id = uid()
            db.insert(
                "files",
                id=id,
                chat=turn["chat"],
                turn=turn["id"],
                kind="output",
                status="saving",
                name=source["name"],
                path="files-v2/" + id,
                source=pack(source),
                size=0,
                active=0,
                created=time.time(),
            )
            existing.append((db.row("files", id), source))
    return [f["id"] for f, _ in existing if f["status"] == "saving"]


async def listed_file(api, source):
    matches = []
    for cid in source.get("containers") or []:
        async for item in api.listing(cid):
            path = unquote(item.get("path") or item.get("filename") or "")
            if item.get("source") == "user" or not path:
                continue
            # Azure may prefix a published path with the ID of that specific file.
            candidate = Path(path)
            name = candidate.name.removeprefix(item["id"] + "-")
            if not name:
                continue
            path = str(candidate.with_name(name))
            if path == source.get("path") or (
                "/" not in path and name == source["name"]
            ):
                matches.append(
                    dict(source, cid=cid, fid=item["id"], expected=item.get("bytes"))
                )
    if len(matches) == 1:
        return matches[0]
    if matches:
        raise ValueError(
            "More than one file matches this link. No file was substituted."
        )


async def resolve(api, source, turn):
    if source.get("fid"):
        return source
    match = await listed_file(api, source)
    if match:
        return match
    # In some streams the annotations are published after response.completed.
    # Query only the already billed response. Do not ask a model to recreate bytes.
    if turn["response"]:
        saved = await api.get("responses/" + turn["response"])
        fields, citations = extract(saved)
        matches = [c for c in citations if c["name"] == source["name"]]
        if len(matches) == 1:
            return {**source, **matches[0]}
        if not source["containers"] and fields["containers"] != "[]":
            match = await listed_file(
                api, {**source, "containers": json.loads(fields["containers"])}
            )
            if match:
                return match
    raise ValueError(
        "Foundry hasn’t published this download. Its temporary container may have expired."
    )


async def archive(db, api, id):
    f = db.row("files", id)
    turn = db.row("turns", f["turn"])
    source = await resolve(api, json.loads(f["source"]), turn)

    async def download(src):
        with db.db:
            db.update("files", id, source=pack(src))
        return await save_bytes(
            db.path(f),
            api.download(src.get("cid"), src["fid"]),
            512 * MB,
            src.get("expected"),
        )

    try:
        size, digest = await download(source)
    except ProviderError as exc:
        if exc.status != 404 or not source.get("cid"):
            raise
        # A transient citation ID can be replaced when Azure publishes a file.
        # Require a single exact path in this response's own container.
        paths = [p for p in links(turn["answer"]) if clean(p) == source["name"]]
        if len(paths) != 1:
            raise
        alt = await listed_file(
            api,
            {"name": source["name"], "path": paths[0], "containers": [source["cid"]]},
        )
        if not alt or alt["fid"] == source["fid"]:
            raise
        size, digest = await download(alt)
    with db.db:
        # Only the latest output of a given name is included on the next turn.
        db.db.execute(
            "UPDATE files SET active=0 WHERE chat=? AND name=? AND kind='output' AND created<?",
            (f["chat"], f["name"], f["created"]),
        )
        newer = db.one(
            "SELECT 1 FROM files WHERE chat=? AND name=? AND kind='output' AND created>? AND status='ready'",
            f["chat"],
            f["name"],
            f["created"],
        )
        db.update(
            "files",
            id,
            status="ready",
            size=size,
            sha=digest,
            error=None,
            active=0 if newer else 1,
        )
