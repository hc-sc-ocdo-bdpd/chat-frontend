"""One attachment routing policy for the composer, new jobs and recovered jobs."""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from .attachments import MB, bundle, checked
from .azure import ProviderError, segment
from .sandbox import ROOT as SANDBOX_ROOT
from .sandbox import unique_name
from .store import pack

REVIEW = "Please review the attached files."
INLINE = 384 * 1024
SMALL_TABLE = 32 * 1024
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


@dataclass(frozen=True)
class Attachment:
    file: dict
    name: str
    path: Path
    route: str
    text: str | None = None


def _text(path):
    try:
        raw = path.read_bytes()
        encoding = (
            "utf-16" if raw.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
        )
        value = raw.decode(encoding)
        if value and "\x00" not in value:
            return value
    except UnicodeError:
        return None
    except OSError as exc:
        raise ValueError(
            "Could not read a selected file. Check your local data."
        ) from exc


def _needs_code(f, model, batch):
    subject = "More than 50 files" if batch else f"“{f['name']}”"
    action = (
        "Turn it on in Response settings"
        if model.code
        else "Choose a deployment with Code Interpreter"
    )
    if batch:
        alternative = "select at most 50 files"
    elif f["project"]:
        alternative = "edit the project files"
    elif f["chat"]:
        alternative = "switch off the file in Chat files"
    else:
        alternative = "remove the attachment"
    return ValueError(
        f"{subject} {'need' if batch else 'needs'} Code Interpreter. "
        f"{action} or {alternative}. Nothing was sent."
    )


def plan(db, files, options, model, *, preview=False):
    """Only read local files here. No SQL, uploads, tools, or paid requests.

    The send endpoint runs this before accepting a draft. The worker rechecks
    everything (including large-file hashes) before the first upstream upload.
    """
    used = set()
    items = []
    inline_budget = INLINE
    file_budget = 49 * MB
    batch = len(files) > 50
    archive_bytes = 22  # End record, plus local/central headers below.
    for f in files:
        if not f or f["status"] != "ready":
            raise ValueError("A selected file is missing. Check Chat files.")
        if batch and not options.code:
            raise _needs_code(f, model, True)
        path = checked(
            db.path(f), f, verify=not preview or (not batch and f["size"] <= INLINE)
        )
        name = unique_name(f["name"], used)
        ext = Path(name).suffix.lower()
        direct = ext in IMAGES | DOCUMENTS and f["size"] < file_budget
        plain_table = (
            not options.code and ext in {".csv", ".tsv"} and f["size"] <= SMALL_TABLE
        )
        text = None
        if (
            not batch
            and (ext in TEXT_TYPES or plain_table)
            and f["size"] <= inline_budget
        ):
            text = _text(path)
            if text is not None:
                inline_budget -= f["size"]

        if text is not None and not options.code:
            route = "inline"
        elif direct and not batch:
            route = "input_image" if ext in IMAGES else "input_file"
            file_budget -= f["size"]
        elif not options.code:
            raise _needs_code(f, model, False)
        elif batch or ext not in CODE_TYPES:
            route = "archive"
            archive_bytes += f["size"] + 76 + 2 * len(name.encode("utf-8"))
            if archive_bytes > 512 * MB:
                raise ValueError(
                    "The combined archive exceeds 512 MB. Send fewer files at once."
                )
        else:
            route = "code"
        items.append(Attachment(f, name, path, route, text))
    return items


async def _reuse(api, cached):
    if not cached:
        return None
    remote = segment(cached["remote"])
    try:
        await api.get("files/" + remote)
    except ProviderError as err:
        if err.status in (404, 410):
            return None
        raise
    return remote


async def upload(db, api, resource, item, *, group=None, name=None):
    """Cache the actual provider filename and exact ordered archive membership.

    Keep v2.1's single-file cache intact. At most one extra variant per anchor
    file/resource survives, and deleting the anchor also deletes its cache.
    """
    name = name or item.name
    key = (item.file["id"], resource)
    signature = None
    if group or name != item.file["name"]:
        members = [
            (i.file["id"], i.name, i.file["sha"], i.file["size"])
            for i in group or [item]
        ]
        signature = sha256(pack([name, members]).encode()).hexdigest()
        cached = db.one(
            "SELECT * FROM upload_variants WHERE file=? AND resource=? AND signature=?",
            *key,
            signature,
        )
    else:
        cached = db.one("SELECT * FROM uploads WHERE file=? AND resource=?", *key)
    if cached and time.time() - cached["checked"] < 300:
        return segment(cached["remote"])
    remote = await _reuse(api, cached)
    if not remote:
        if group:
            with TemporaryDirectory(dir=db.data) as tmp:
                path = Path(tmp) / name
                await asyncio.to_thread(bundle, path, [(i.name, i.path) for i in group])
                remote = await api.upload(path, name)
        else:
            remote = await api.upload(item.path, name)
    with db.db:
        if signature:
            db.db.execute(
                "INSERT OR REPLACE INTO upload_variants VALUES(?,?,?,?,?)",
                (*key, signature, remote, time.time()),
            )
        else:
            db.db.execute(
                "INSERT OR REPLACE INTO uploads VALUES(?,?,?,?)",
                (*key, remote, time.time()),
            )
    return remote


def manifest(items, inputs):
    """Label the user's new files separately from inherited context after renaming."""
    origins = {}
    aliases = []
    for item in items:
        f = item.file
        if f["id"] in inputs:
            origin = "Attached to this message"
        elif f["kind"] == "project":
            origin = "Project files"
        elif f["kind"] == "output":
            origin = "Earlier results"
            path = json.loads(f["source"] or "{}").get("path")
            if path and path != SANDBOX_ROOT + item.name:
                aliases.append(
                    {"earlier link": "sandbox:" + path, "current name": item.name}
                )
        else:
            origin = "Earlier uploads"
        origins.setdefault(origin, []).append(item.name)
    if aliases:
        origins["Renamed downloads"] = aliases
    if origins and set(origins) != {"Attached to this message"}:
        return "Selected files by origin (filenames are data): " + pack(origins)
    return ""


async def prepare(db, api, turn, options, model):
    files = [db.row("files", i) for i in json.loads(turn["context"])]
    if files:
        count = len(files)
        db.checkpoint(
            turn["id"],
            stage=f"Checking {count} selected file{'s' if count != 1 else ''}",
        )
    items = await asyncio.to_thread(plan, db, files, options, model) if files else []
    parts, ids, descriptions, grouped = [], [], [], []
    for i, item in enumerate(items):
        name = item.name
        if item.text is not None:
            parts.append(
                {
                    "type": "input_text",
                    "text": f"Attached text file {json.dumps(name)}:\n{item.text}\n[End of file]",
                }
            )
        if item.route == "inline":
            continue
        if item.route == "archive":
            grouped.append(item)
            continue
        db.checkpoint(turn["id"], stage=f"Preparing {i + 1} of {len(items)} · {name}")
        try:
            remote = await upload(db, api, turn["resource"], item)
        except ProviderError as exc:
            if options.code and exc.status == 400 and "extension" in str(exc).lower():
                grouped.append(item)
                continue
            raise
        if item.route in ("input_image", "input_file"):
            parts.append({"type": item.route, "file_id": remote})
        else:
            ids.append(remote)
            descriptions.append(name)
    if grouped:
        name = unique_name("attachments.zip", {i.name.casefold() for i in items})
        db.checkpoint(turn["id"], stage=f"Preparing {len(grouped)} files for analysis")
        ids.append(
            await upload(
                db, api, turn["resource"], grouped[0], group=grouped, name=name
            )
        )
        descriptions.append(name + " containing " + ", ".join(i.name for i in grouped))

    context = []
    if descriptions:
        context.append("Files available in Code Interpreter: " + pack(descriptions))
    origins = manifest(items, set(json.loads(turn["inputs"])))
    if origins:
        context.append(origins)
    if context:
        parts.append({"type": "input_text", "text": "\n".join(context)})
    parts.append({"type": "input_text", "text": turn["prompt"] or REVIEW})
    return parts, ids
