"""Keep original bytes on local disk. Never open a path supplied by a model."""

from __future__ import annotations

import asyncio
import json
import re
import time
from functools import lru_cache
from hashlib import file_digest, sha256
from urllib.parse import unquote
from zipfile import ZipFile

from . import sandbox
from .azure import ProviderError, segment
from .sandbox import clean, links, unique_name
from .store import pack, uid

MB = 1024**2


@lru_cache(maxsize=1024)
def _digest(path, stamp):
    # Reuse a verification only for the same local file and filesystem stamp.
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def checked(path, f, *, verify=True):
    """Run in a worker, including for cache hits and archives. Old imports may lack SHA."""
    try:
        stat = path.stat()
        if path.is_file() and stat.st_size == f["size"]:
            stamp = (
                stat.st_dev,
                stat.st_ino,
                stat.st_size,
                stat.st_mtime_ns,
                stat.st_ctime_ns,
            )
            if not verify or not f["sha"] or _digest(path, stamp) == f["sha"].lower():
                return path
    except OSError:
        pass
    raise ValueError(
        f"Local file “{f['name']}” is missing or changed. Restore it from backup "
        "or exclude it before sending."
    )


async def save_bytes(path, stream, maximum, expected=None, *, completed=None):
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
        checksum = digest.hexdigest()
        if completed:
            completed(size, checksum)
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)
    return size, checksum


def bundle(path, members):
    used = set()
    with ZipFile(path, "w") as archive:
        for name, source in members:
            archive.write(source, unique_name(name, used))
    if path.stat().st_size > 512 * MB:
        raise ValueError(
            "The combined archive exceeds 512 MB. Send fewer files at once."
        )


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
        for block in item.get("content") or []:
            if not isinstance(block, dict):
                continue
            text = block.get("text") or block.get("refusal")
            if text:
                answers.append(text)
            for ann in block.get("annotations") or []:
                if not isinstance(ann, dict):
                    continue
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
                    raw = ann.get("path") or ann.get("filename") or ""
                    name = clean(unquote(raw)) if raw else None
                    if not name:
                        targets = set(links(text))
                        if len(targets) == 1:
                            name = clean(next(iter(targets)))
                    source = {
                        "cid": cid,
                        "fid": ann["file_id"],
                        "name": name or clean(ann["file_id"]),
                    }
                    start, end = ann.get("start_index"), ann.get("end_index")
                    if "/" in raw:
                        path = sandbox.address(raw, relative=True)
                        if path:
                            source["path"] = path
                        else:
                            # A contradictory path is not a bare filename hint.
                            source["unbound"] = True
                    elif text and isinstance(start, int) and isinstance(end, int):
                        # Only use offsets that actually enclose a unique target.
                        enclosed = {
                            p
                            for a, b, p, _ in sandbox.destinations(text)
                            if p and 0 <= start <= a and b <= end <= len(text)
                        }
                        if len(enclosed) == 1:
                            path = enclosed.pop()
                            if not name or clean(path) == name:
                                source.update(path=path, name=clean(path))
                    citations.append(source)
    return {
        "answer": "\n\n".join(answers),
        "summary": "\n\n".join(summaries),
        "refs": pack(refs),
        "deadline": deadline,
        "containers": pack(list(dict.fromkeys(containers))),
    }, citations


def _outputs(db, turn_id):
    for row in db.all(
        """SELECT * FROM files WHERE turn=? AND kind='output'
           AND source IS NOT NULL ORDER BY created,rowid""",
        turn_id,
    ):
        yield row, json.loads(row["source"])


def _key(source):
    return source.get("cid"), source.get("fid")


def register_outputs(db, turn, citations, final):
    """IDs identify citations; full paths identify uncited links. Never zip by order."""
    entries = list(_outputs(db, turn["id"]))
    cited = {_key(s): s for _, s in entries if s.get("fid")}
    for citation in citations:
        key = _key(citation)
        if key not in cited:
            cited[key] = dict(citation)
            entries.append((None, cited[key]))
        elif not cited[key].get("path") and (
            citation.get("path") or cited[key]["name"] == clean(citation["fid"])
        ):
            # Annotation-added events can carry just the provider ID; later
            # item/completion frames supply the usable name for that same ID.
            cited[key].update(citation)

    paths = dict.fromkeys(links(turn["answer"])) if final else {}
    groups = sandbox.by_name(paths)
    if paths:
        # A sole, unqualified citation can identify a sole root link. Nested
        # paths or conflicting names require path evidence from the container.
        claimed = {s["path"] for _, s in entries if s.get("path")}
        containers = json.loads(turn["containers"])
        for path in paths:
            if path in claimed:
                continue
            name = clean(path)
            matches = [s for s in cited.values() if s["name"] == name]
            strict = path != sandbox.ROOT + name or len(groups[name]) > 1
            if (
                not strict
                and len(matches) == 1
                and not matches[0].get("path")
                and not matches[0].get("unbound")
            ):
                matches[0]["path"] = path
            elif json.loads(turn["options"]).get("code"):
                source = {
                    "name": name,
                    "path": path,
                    "containers": containers,
                    "strict": strict or bool(matches),
                }
                entries.append((None, source))

    used = {f["name"].casefold() for f, _ in entries if f}
    saving = []
    with db.db:
        for f, source in entries:
            if f:
                if pack(source) != f["source"]:
                    used.discard(f["name"].casefold())
                    db.update(
                        "files",
                        f["id"],
                        source=pack(source),
                        name=sandbox.download_name(source, groups, used),
                    )
                if f["status"] == "saving":
                    saving.append(f["id"])
                continue
            file_id = uid()
            db.insert(
                "files",
                id=file_id,
                chat=turn["chat"],
                turn=turn["id"],
                kind="output",
                status="saving",
                name=sandbox.download_name(source, groups, used),
                path="files-v2/" + file_id,
                source=pack(source),
                size=0,
                active=0,
                created=time.time(),
            )
            saving.append(file_id)
        if final and entries:
            # Never silently supply yesterday's result under today's name while
            # its replacement is pending or failed. Originals and the user's
            # ability to explicitly include the older copy are unaffected.
            db.db.execute(
                """UPDATE files SET active=0 WHERE chat=? AND kind='output'
                   AND active=1 AND turn IS NOT ? AND EXISTS (
                     SELECT 1 FROM files newer WHERE newer.turn=? AND newer.kind='output'
                     AND newer.name=files.name AND newer.created>files.created
                   )""",
                (turn["chat"], turn["id"], turn["id"]),
            )
    return saving


class AmbiguousLink(ValueError):
    """Only a manual recheck should retry contradictory evidence."""


AMBIGUOUS = "More than one file could match this link. No file was substituted."


async def listed_file(api, source, targets):
    matches = {}
    claims = {}
    unresolved = set()
    wanted = source["path"]
    root = sandbox.ROOT + source["name"]
    strict = (
        source.get("strict")
        or wanted != root
        or len(sandbox.by_name(targets)[source["name"]]) > 1
    )
    for cid in dict.fromkeys(source.get("containers") or []):
        async for item in api.listing(cid):
            if item.get("source") == "user":
                continue
            raw = item.get("path") or item.get("filename") or ""
            path = sandbox.address(raw, relative=True)
            if not path:
                continue
            fid = segment(item["id"])
            # Azure sometimes prefixes the final component with this exact ID.
            prefix, _, name = path.rpartition("/")
            plain = prefix + "/" + name.removeprefix(fid + "-")
            claims.setdefault((cid, fid), set()).update({path, plain} & targets)
            if "/" not in raw and strict and root in (path, plain):
                unresolved.add((cid, fid))
                continue
            if wanted not in (path, plain):
                continue
            matches[cid, fid] = dict(
                source, cid=cid, fid=fid, expected=item.get("bytes")
            )
    if (
        len(matches) > 1
        or unresolved.difference(matches)
        or any(len(claims[key]) > 1 for key in matches)
    ):
        raise AmbiguousLink(AMBIGUOUS)
    return next(iter(matches.values()), None)


async def resolve(api, source, turn):
    if source.get("fid"):
        return source
    targets = set(links(turn["answer"]))
    try:
        match = await listed_file(api, source, targets)
    except ProviderError as exc:
        if exc.status not in {404, 410} or not turn["response"]:
            raise
        # A late exact citation may still be available without a listing.
        match = None
    if match:
        return match
    # Late annotations must refer to the same stored response, not just a
    # similarly named file. In particular a bare name cannot resolve siblings.
    if turn["response"]:
        saved = await api.get("responses/" + segment(turn["response"]))
        if saved.get("id") and saved["id"] != turn["response"]:
            raise ProviderError("Response identifier changed during recovery.")
        fields, citations = extract(saved)
        targets.update(links(fields["answer"]))
        matches = {_key(c): c for c in citations if c.get("path") == source["path"]}
        same_name = [c for c in citations if c["name"] == source["name"]]
        if (
            not matches
            and not source.get("strict")
            and (
                source["path"] == sandbox.ROOT + source["name"]
                and sandbox.by_name(targets)[source["name"]] == {source["path"]}
                and all(not c.get("path") and not c.get("unbound") for c in same_name)
            )
        ):
            matches = {_key(c): c for c in same_name}
        if len(matches) == 1:
            return {**source, **next(iter(matches.values()))}
        if matches:
            raise AmbiguousLink(AMBIGUOUS)
        known = source.get("containers", [])
        containers = list(dict.fromkeys(known + json.loads(fields["containers"])))
        if containers != known:
            match = await listed_file(
                api, {**source, "containers": containers}, targets
            )
            if match:
                return match
    raise ValueError(
        "Foundry hasn’t published this download. Its temporary container may have expired."
    )


def _join_citation(db, f, source):
    """A listing can prove that a path is an already archived early citation."""
    for other, src in _outputs(db, f["turn"]):
        if f["id"] == other["id"] or _key(src) != _key(source):
            continue
        if src.get("path") and src["path"] != source["path"]:
            raise AmbiguousLink(AMBIGUOUS)
        if other["status"] == "ready" and source.get("expected") not in (
            None,
            other["size"],
        ):
            raise AmbiguousLink(AMBIGUOUS)
        with db.db:
            db.update("files", other["id"], source=pack(source), name=f["name"])
            db.db.execute("DELETE FROM files WHERE id=?", (f["id"],))
        return True
    return False


async def archive(db, api, id):
    f = db.row("files", id)
    turn = db.row("turns", f["turn"])
    original = json.loads(f["source"])
    source = await resolve(api, original, turn)
    if not original.get("fid") and _join_citation(db, f, source):
        return

    def record(size, checksum):
        # Commit evidence of the fully received bytes BEFORE the rename.
        # Recovery can then validate either side of that atomic operation.
        latest = db.row("files", id)
        if not latest or json.loads(latest["source"]).get("expected") not in (
            None,
            size,
        ):
            raise ValueError("File transfer ended early. Try again.")
        if f["sha"] and f["sha"] != checksum:
            raise ValueError("The published file changed. No file was substituted.")
        with db.db:
            db.update("files", id, size=size, sha=checksum)

    async def download(src):
        with db.db:
            db.update("files", id, source=pack(src))
        return await save_bytes(
            db.path(f),
            api.download(src.get("cid"), src["fid"]),
            512 * MB,
            src.get("expected"),
            completed=record,
        )

    try:
        await download(source)
    except ProviderError as exc:
        if exc.status != 404 or not source.get("cid") or "expected" in source:
            raise
        # A transient citation ID can change at publication. Never replace
        # an ID already resolved by listing, or guess across directories.
        paths = set(links(turn["answer"]))
        path = source.get("path")
        if not path or path not in paths:
            raise
        alt = await listed_file(
            api,
            {"name": source["name"], "path": path, "containers": [source["cid"]]},
            paths,
        )
        if not alt or alt["fid"] == source["fid"]:
            raise
        await download(alt)
    finish_output(db, id)


async def recover_output(db, f):
    """A process exit between the last block and 'ready' need not lose a file."""
    if not f["sha"] or not f["size"]:
        return False
    path = db.path(f)
    tmp = path.with_suffix(".part")
    for candidate in (path, tmp):
        try:
            await asyncio.to_thread(checked, candidate, f)
        except ValueError:
            continue
        if not db.row("files", f["id"]):
            return True
        if candidate == tmp:
            tmp.replace(path)
        else:
            tmp.unlink(missing_ok=True)
        finish_output(db, f["id"])
        return True
    tmp.unlink(missing_ok=True)
    return False


def finish_output(db, id):
    f = db.row("files", id)
    if not f:
        return
    with db.db:
        # Only the latest output of a given name is included on the next turn.
        db.db.execute(
            "UPDATE files SET active=0 WHERE chat=? AND name=? AND kind='output' AND created<?",
            (f["chat"], f["name"], f["created"]),
        )
        newer = db.one(
            "SELECT 1 FROM files WHERE chat=? AND name=? AND kind='output' AND created>?",
            f["chat"],
            f["name"],
            f["created"],
        )
        db.update(
            "files",
            id,
            status="ready",
            error=None,
            active=0 if newer else 1,
        )
