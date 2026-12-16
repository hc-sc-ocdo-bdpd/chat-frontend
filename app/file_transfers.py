"""Move large inputs through the Files API and rebuild them in Code Interpreter."""
from __future__ import annotations

import base64
import hashlib
import io
import json
import re
import uuid
import zipfile
from contextlib import suppress
from dataclasses import asdict, dataclass
from pathlib import PurePath

from . import file_exports
from .diagnostics import error_details, field
from .upload_session import UploadSession

MAX_CONTAINER_FILES = 50
WORKING_CONTAINER_FILES = 700
MAX_FILE_BYTES = 512 * 1024 * 1024
PART_BYTES = 16 * 1024 * 1024
SHARDED_FILE_PREFIX = "chat-shards-v1:"
VERIFY_MARKER = "CHAT_INPUT_VERIFIED "
FAILURE_MARKER = "CHAT_INPUT_FAILURE "
_ASSEMBLY_FAILURES = {
    "missing_part": "an upload part was missing from the sandbox",
    "ambiguous_part": "the sandbox contained multiple copies of an upload part",
    "bad_part": "an upload part could not be read as a valid ZIP",
    "checksum_mismatch": "the rebuilt bytes did not match the original file",
    "disk_full": "the sandbox ran out of disk space",
    "io_error": "the sandbox could not read or write the file",
    "content_filter": "Azure filtered the file preparation response",
    "unverified": "Azure did not return a successful verification from Code Interpreter",
}


@dataclass(frozen=True)
class FileTransfer:
    original_name: str
    file_ids: tuple[str, ...]
    shard_names: tuple[str, ...]
    transfer_id: str
    sha256: str
    size_bytes: int

    def input_path(self, *, staged=False):
        root = "/tmp" if staged else "/mnt/data"
        return f"{root}/chat-inputs/{self.transfer_id}/{self.original_name}"

    def encode(self):
        token = base64.urlsafe_b64encode(json.dumps(asdict(self)).encode()).decode()
        return SHARDED_FILE_PREFIX + token.rstrip("=")


def decode_transfer(value: str) -> FileTransfer | None:
    if not isinstance(value, str) or not value.startswith(SHARDED_FILE_PREFIX):
        return None
    text = value[len(SHARDED_FILE_PREFIX):]
    try:
        record = json.loads(base64.urlsafe_b64decode(text + "=" * (-len(text) % 4)))
        transfer_id = record["transfer_id"]
        name = record["original_name"]
        digest = record["sha256"]
        size = record["size_bytes"]
        ids, names = record["file_ids"], record["shard_names"]
        if (not re.fullmatch(r"[a-f0-9]{24}", transfer_id) or not re.fullmatch(r"[a-f0-9]{64}", digest)
                or name in {"", ".", ".."} or any(c in name for c in "/\\\x00\r\n")
                or type(size) is not int or not 0 < size <= MAX_FILE_BYTES
                or not isinstance(ids, list) or not isinstance(names, list)
                or not 0 < len(ids) == len(names) <= MAX_CONTAINER_FILES
                or not all(isinstance(value, str) and value for value in ids)
                or names != [f"transport-{transfer_id}-{i+1:03d}.zip" for i in range(len(ids))]):
            return None
        return FileTransfer(name, tuple(ids), tuple(names), transfer_id, digest, size)
    except (ValueError, TypeError, KeyError, AttributeError):
        return None


def upload_parts(client, endpoint, session, source, original_name, size):
    """Upload small ZIP objects and checkpoint each provider ID for retries."""
    name = original_name.replace("\\", "/").rsplit("/", 1)[-1]
    if name in {"", ".", ".."} or any(c in name for c in "\x00\r\n"):
        raise ValueError("Invalid attachment filename.")
    source.seek(0)
    checksum = hashlib.sha256()
    while block := source.read(1024 * 1024):
        session.check()
        checksum.update(block)
    digest = checksum.hexdigest()
    signature = hashlib.sha256(f"transport-v2\0{digest}\0{name}\0{PART_BYTES}".encode()).hexdigest()[:24]
    scope = f"{endpoint.id}\0{endpoint.base_url}\0{signature}"
    cache_key = hashlib.sha256(scope.encode()).hexdigest()
    count = (size + PART_BYTES - 1) // PART_BYTES
    names = tuple(f"transport-{signature}-{i+1:03d}.zip" for i in range(count))
    ids = []
    with session.lock(cache_key):
        checkpoint = session.read(cache_key)
        cached_parts = checkpoint.setdefault("parts", {})
        source.seek(0)
        verify = hashlib.sha256()
        for index, part_name in enumerate(names):
            session.check()
            chunk = source.read(PART_BYTES)
            if len(chunk) != min(PART_BYTES, size - index * PART_BYTES):
                raise ValueError("The local file changed during upload.")
            verify.update(chunk)
            key = str(index)
            file_id = cached_parts.get(key)
            if file_id:
                try:
                    client.files.retrieve(file_id)
                except Exception as exc:
                    if field(exc, "status_code") != 404:
                        raise
                    file_id = None
            if file_id:
                session.on_progress({"operation": "file_upload", "status": "cached", "part": index + 1,
                                     "parts": count, "part_bytes": len(chunk)})
            else:
                with io.BytesIO() as body:
                    with zipfile.ZipFile(body, "w", compression=zipfile.ZIP_STORED) as archive:
                        archive.writestr("payload.bin", chunk)
                    uploaded = session.send(lambda: client.files.create(file=(part_name, body), purpose="assistants"),
                                            body, part=index + 1, parts=count, size_bytes=body.tell())
                file_id = field(uploaded, "id")
                if not file_id:
                    raise RuntimeError("Azure returned no file ID for an upload part.")
                cached_parts[key] = file_id
                session.write(cache_key, checkpoint)
            ids.append(file_id)
        if source.read(1) or verify.hexdigest() != digest:
            raise ValueError("The local file changed during upload.")
    return FileTransfer(name, tuple(ids), names, signature, digest, size).encode()


def assembly_code(transfer, nonce, mounted_paths, *, staged=False):
    """Read uploaded bytes as data and publish the original only after verification."""
    return f'''import errno, hashlib, json, os, zipfile
from pathlib import Path

root = Path("/mnt/data")
target = Path({json.dumps(transfer.input_path(staged=staged))})
names = {json.dumps(transfer.shard_names)}
mounted_paths = {json.dumps(mounted_paths)}
size = {transfer.size_bytes}
sha256 = {json.dumps(transfer.sha256)}

def regular(path):
    return path.is_file() and not path.is_symlink()

def assemble():
    # The first run may have succeeded even when Azure omitted its tool logs.
    if regular(target) and target.stat().st_size == size:
        digest = hashlib.sha256()
        with target.open("rb") as existing:
            for block in iter(lambda: existing.read(1024 * 1024), b""):
                digest.update(block)
        if digest.hexdigest() == sha256:
            return "verified", 0

    parts = []
    for index, (name, mounted) in enumerate(zip(names, mounted_paths), 1):
        path = Path(mounted)
        if path.parent == root and path.name.endswith(name) and regular(path):
            parts.append(path)
            continue
        candidates = [p for p in root.glob("*" + name) if regular(p)]
        if len(candidates) != 1:
            return ("ambiguous_part" if candidates else "missing_part"), index
        parts.append(candidates[0])

    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(".assembling-" + {json.dumps(nonce)})
    digest = hashlib.sha256()
    total = 0
    try:
        with temporary.open("xb") as output:
            for index, part in enumerate(parts, 1):
                try:
                    with zipfile.ZipFile(part) as archive, archive.open("payload.bin") as stream:
                        for block in iter(lambda: stream.read(1024 * 1024), b""):
                            total += len(block)
                            if total > size:
                                return "checksum_mismatch", 0
                            digest.update(block)
                            output.write(block)
                except FileNotFoundError:
                    return "missing_part", index
                except (zipfile.BadZipFile, KeyError, EOFError):
                    return "bad_part", index
        if total != size or digest.hexdigest() != sha256:
            return "checksum_mismatch", 0
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    return "verified", 0

try:
    reason, part = assemble()
except OSError as error:
    reason, part = ("disk_full" if error.errno == errno.ENOSPC else "io_error"), 0
if reason == "verified":
    print({json.dumps(VERIFY_MARKER + nonce)})
else:
    print({json.dumps(FAILURE_MARKER + nonce + ' ')} + json.dumps([reason, part]))
'''


def _assembly_outcome(result, container_id, nonce, part_count):
    filtered = (field(field(result, "incomplete_details"), "reason") == "content_filter"
                or field(field(result, "error"), "code") == "content_filter"
                or any(field(row, "blocked") for row in field(result, "content_filters") or []))
    if filtered:
        return "content_filter", 0
    reason, part = "unverified", 0
    prefix = FAILURE_MARKER + nonce + " "
    for item in field(result, "output") or []:
        if (field(item, "type"), field(item, "status"), field(item, "container_id")) != (
                "code_interpreter_call", "completed", container_id):
            continue
        for output in field(item, "outputs") or []:
            if field(output, "type") != "logs":
                continue
            for line in (field(output, "logs") or "").splitlines():
                if line == VERIFY_MARKER + nonce:
                    return "verified", 0
                if line.startswith(prefix):
                    try:
                        error, index = json.loads(line[len(prefix):])
                    except (TypeError, ValueError):
                        continue
                    if (isinstance(error, str) and error in _ASSEMBLY_FAILURES
                            and type(index) is int and 0 <= index <= part_count):
                        reason, part = error, index
    return reason, part


def can_stage_inputs(file_ids, transfers):
    parts = {file_id for transfer in transfers for file_id in transfer.file_ids}
    # Leave room for the loader, rebuilt originals, and outputs in the sandbox.
    return len(set(file_ids) | parts) + len(transfers) + 1 <= WORKING_CONTAINER_FILES


def input_loader_instructions(name):
    return (
        "Before any analysis or other tools, use the Python tool to run the application-generated input loader. "
        "This restores the large attachments and checks their original sizes and SHA-256 hashes. "
        "Use the following Python as your first action:\n"
        "```python\n"
        "from pathlib import Path\n"
        "import runpy\n"
        f"loaders = [p for p in Path('/mnt/data').glob('*' + {name!r}) if p.is_file() and not p.is_symlink()]\n"
        "if len(loaders) != 1:\n"
        "    raise RuntimeError('Expected one application-generated input loader')\n"
        "runpy.run_path(str(loaders[0]))\n"
        "```\n"
        "Use the rebuilt inputs in /tmp/chat-inputs. Keep the mounted input files in /mnt/data intact. "
        "If the temporary inputs are needed again, the same loader can restore them. "
        "Wait for CHAT_INPUTS_READY before using the rebuilt files. If the loader fails, report the failing "
        "attachment and stop the file-dependent analysis. Do not substitute earlier versions or use a partial set."
    )


def _stage_inputs(control, transfers, container_id, seeded_ids, loader_name, session):
    mounted = dict.fromkeys(seeded_ids, "")
    blocks = []
    for index, transfer in enumerate(transfers, 1):
        progress = {"operation": "stage_file", "file_index": index, "file_count": len(transfers),
                    "part_count": len(transfer.file_ids), "size_bytes": transfer.size_bytes}
        session.on_progress({**progress, "status": "mounting"})
        for part, file_id in enumerate(transfer.file_ids, 1):
            session.check()
            if file_id in mounted:
                continue
            try:
                row = control.containers.files.create(container_id, file_id=file_id)
                mounted[file_id] = field(row, "path") or ""
            except Exception as exc:
                session.on_progress({**progress, "status": "failed", "part_index": part, "failure": error_details(exc)})
                raise
        paths = [mounted[file_id] for file_id in transfer.file_ids]
        label = f"Could not rebuild {transfer.original_name!r}"
        blocks.append(assembly_code(transfer, uuid.uuid4().hex, paths, staged=True) +
                      f"\nif reason != 'verified':\n    raise RuntimeError({label!r} + f' ({{reason}}, part {{part}})')\n")
        session.on_progress({**progress, "status": "staged"})

    code = "\n".join(blocks) + "\nprint('CHAT_INPUTS_READY')\n"
    session.check()
    with io.BytesIO(code.encode("utf-8")) as handle:
        loader = control.containers.files.create(container_id, file=(loader_name, handle))
    if not field(loader, "id"):
        raise RuntimeError("Azure returned no file ID for the input loader.")


def create_container(client, model, transfers, *, name, memory_limit, file_ids, cancel_event=None, on_progress=None,
                     loader_name=None):
    """Stage a loader when the inputs fit, or assemble one file at a time."""
    session = UploadSession(cancel_event=cancel_event, on_progress=on_progress)
    session.check()
    # Seed the first file as part of container creation when space permits.
    # Later parts are copied in individually using the container Files API.
    seed = list(dict.fromkeys(file_ids))
    if len(seed) > MAX_CONTAINER_FILES:
        raise ValueError("Code Interpreter accepts at most 50 file IDs when creating the container.")
    available_parts = ([file_id for transfer in transfers for file_id in transfer.file_ids]
                       if loader_name else transfers[0].file_ids)
    first_parts = [file_id for file_id in dict.fromkeys(available_parts) if file_id not in seed][:
                  MAX_CONTAINER_FILES - len(seed)]
    control = client.with_options(timeout=60, max_retries=0)
    container = control.containers.create(name=name, memory_limit=memory_limit, file_ids=seed + list(first_parts))
    container_id = field(container, "id")
    if not container_id:
        raise RuntimeError("Azure returned no Code Interpreter container ID.")
    try:
        if loader_name:
            _stage_inputs(control, transfers, container_id, seed + first_parts, loader_name, session)
        else:
            prepare_container(client, model, transfers, container_id, first_parts=first_parts,
                              cancel_event=cancel_event, on_progress=on_progress)
        return container
    except Exception:
        with suppress(Exception):
            control.containers.delete(container_id, timeout=10)
        raise


def _verify_assembly(client, control, model, transfer, container_id, mounts, session, progress):
    include = ["code_interpreter_call.outputs"]
    request = client.with_options(timeout=180, max_retries=0)
    for attempt in (1, 2):
        session.check()
        update = {**progress, "attempt": attempt}
        session.on_progress({**update, "status": "assembling"})
        nonce = uuid.uuid4().hex
        paths = [field(mounts.get(index), "path") or "" for index in range(len(transfer.file_ids))]
        try:
            result = request.responses.create(
                model=model.deployment,
                input="Run this exact Python in Code Interpreter. This is file preparation only.\n\n"
                      "```python\n" + assembly_code(transfer, nonce, paths) + "```",
                tools=[{"type": "code_interpreter", "container": container_id}],
                tool_choice={"type": "code_interpreter"},
                text={"verbosity": "low"},
                **file_exports.request_options(model),
                store=True,
                include=include,
            )
        except Exception as exc:
            session.on_progress({**update, "status": "failed", "failure": error_details(exc)})
            raise

        response_id = field(result, "id")
        request_id = field(result, "_request_id")
        reason, part = _assembly_outcome(result, container_id, nonce, len(paths))
        if response_id and (reason == "unverified" or field(result, "status") in {"queued", "in_progress"}):
            session.check()
            try:
                result = control.with_options(timeout=15).responses.retrieve(response_id, include=include)
            except Exception as exc:
                update["verification_lookup"] = error_details(exc)
            else:
                reason, part = _assembly_outcome(result, container_id, nonce, len(paths))
        status = field(result, "status")
        update.update(response_id=response_id, provider_status=status,
                      request_id=request_id, provider_error_code=field(field(result, "error"), "code"),
                      incomplete_reason=field(field(result, "incomplete_details"), "reason"))
        if reason == "verified" and status not in {"queued", "in_progress"}:
            session.on_progress({**update, "status": "verified"})
            return
        if reason == "verified":
            reason = "unverified"
        session.check()
        can_remount = reason in {"missing_part", "ambiguous_part"} and part > 0
        retry = attempt == 1 and status in {"completed", "failed", "incomplete"} and (
            reason == "unverified" or can_remount)
        session.on_progress({**update, "status": "retrying" if retry else "failed", "reason": reason,
                             **({"part_index": part} if part else {})})
        if not retry:
            problem = _ASSEMBLY_FAILURES[reason]
            if part:
                problem += f" (part {part} of {len(paths)})"
            raise RuntimeError(f"Could not rebuild {transfer.original_name!r} because {problem}. "
                               "The local file is intact.")
        if can_remount:
            try:
                old_id = field(mounts.get(part - 1), "id")
                if old_id:
                    try:
                        control.containers.files.delete(old_id, container_id=container_id)
                    except Exception as exc:
                        if field(exc, "status_code") != 404:
                            raise
                mounts[part - 1] = control.containers.files.create(container_id, file_id=transfer.file_ids[part - 1])
            except Exception as exc:
                session.on_progress({**update, "status": "failed", "reason": "remount_failed", "part_index": part,
                                     "failure": error_details(exc)})
                raise


def prepare_container(client, model, transfers, container_id, *, first_parts=(), cancel_event=None, on_progress=None):
    session = UploadSession(cancel_event=cancel_event, on_progress=on_progress)
    control = client.with_options(timeout=60, max_retries=0)
    for index, transfer in enumerate(transfers):
        session.check()
        seeded = set(first_parts) if index == 0 else set()
        progress = {"operation": "assemble_file", "file_index": index + 1, "file_count": len(transfers),
                    "part_count": len(transfer.file_ids), "size_bytes": transfer.size_bytes}
        session.on_progress({**progress, "status": "mounting"})
        mounts = {}
        try:
            for part_index, file_id in enumerate(transfer.file_ids):
                if file_id not in seeded:
                    session.check()
                    mounts[part_index] = control.containers.files.create(container_id, file_id=file_id)
            if seeded:
                for row in control.containers.files.list(container_id, limit=100):
                    name = PurePath(field(row, "path") or "").name
                    for part_index, part in enumerate(transfer.shard_names):
                        if transfer.file_ids[part_index] in seeded and (name == part or name.endswith("-" + part)):
                            mounts[part_index] = row
        except Exception as exc:
            session.on_progress({**progress, "status": "failed", "reason": "mount_failed",
                                 "failure": error_details(exc)})
            raise
        _verify_assembly(client, control, model, transfer, container_id, mounts, session, progress)
        part_ids = [part_id for row in mounts.values() if (part_id := field(row, "id"))]
        for part_id in dict.fromkeys(part_ids):
            session.check()
            with suppress(Exception):
                control.containers.files.delete(part_id, container_id=container_id)
