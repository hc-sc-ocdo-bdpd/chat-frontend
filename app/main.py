from __future__ import annotations

import json
import logging
import mimetypes
import os
import re
import shutil
import threading
import time
import uuid
import zipfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, File, HTTPException, Query, UploadFile
from fastapi.responses import FileResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles

from .config import AppConfig, EndpointConfig, ModelConfig, load_config
from . import artifacts, file_exports, file_reads, file_status, file_transfers
from .file_bundles import SourceFile, bundle_prompt, plan_files, upload_bundle
from .file_capture import ContainerKeepalive, LiveFileCapture
from .file_archive import FileArchiver
from .file_inputs import InputFileIndex, current_versions, select_inputs
from .response_stream import ResumableResponseStream
from .provider import make_client
from .db import Database
from .diagnostics import error_details, execution_summary, failure_message, field, response_details
from .jobs import (
    ACTIVE_GENERATION_STATUSES,
    TERMINAL_GENERATION_STATUSES,
    GenerationJob,
)
from .provider import (
    MAX_FILE_BYTES,
    SHARDED_FILE_PREFIX,
    build_history_input,
    download_generated_file,
    extract_web_research,
    stream_response,
    supports_context_stuffing,
    upload_file,
    web_activity_labels,
)
from .schemas import (
    FileRecover,
    ConversationCreate,
    ConversationUpdate,
    MessageCreate,
    PartialAssistantCreate,
    ProjectCreate,
    ProjectFileUpdate,
    ProjectUpdate,
)

BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent

# Docker Compose injects values from .env directly. Local Python startup uses
# python-dotenv to load the same file, so both launch methods share one config.
load_dotenv(PROJECT_ROOT / ".env", override=False)

LOG_LEVEL = os.getenv("APP_LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("chat")

STATIC_DIR = BASE_DIR / "static"
DATA_DIR = Path(os.getenv("APP_DATA_DIR", str(PROJECT_ROOT / "data")))
CONFIG_PATH = os.getenv(
    "APP_CONFIG",
    str(PROJECT_ROOT / "config" / "models.yaml"),
)
MAX_UPLOAD_BYTES = min(int(os.getenv("APP_MAX_UPLOAD_MB", "512")) * 1024 * 1024, MAX_FILE_BYTES)
MAX_DIRECT_INPUT_BYTES = 50 * 1024 * 1024
UPLOAD_DIR = DATA_DIR / "uploads"
GENERATED_DIR = DATA_DIR / "generated"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
GENERATED_DIR.mkdir(parents=True, exist_ok=True)

FILE_EXPORT_PREFLIGHT_MODE = os.getenv("APP_FILE_EXPORT_PREFLIGHT", "auto").strip().lower()
FILE_EXPORT_PREFLIGHT_TOKEN_THRESHOLD = int(os.getenv("APP_FILE_EXPORT_PREFLIGHT_TOKEN_THRESHOLD", "65536"))

config: AppConfig = load_config(CONFIG_PATH)
db = Database(DATA_DIR / "app.db")
provider_reconciliation = db.reconcile_provider_ids(
    valid_models={
        endpoint.id: set(endpoint.models)
        for endpoint in config.endpoints.values()
    },
    default_endpoint_id=config.default_endpoint,
    default_model_id=config.default_model,
)
if any(provider_reconciliation.values()):
    logger.info(
        "Updated stored provider configuration for %s conversations and %s projects",
        provider_reconciliation["conversations"],
        provider_reconciliation["projects"],
    )

@asynccontextmanager
async def lifespan(_app):
    _shutting_down.clear()
    # Incomplete writes have no download record. Sources are persisted before
    # copying, so a restart can safely retry them without keeping orphan bytes.
    for partial in GENERATED_DIR.glob('*/*.part'):
        try:
            partial.unlink(missing_ok=True)
        except OSError:
            logger.warning('Could not remove an interrupted file transfer')
    restore_generations()
    file_archiver().restore()
    yield
    _shutting_down.set()
    # Keep Azure background requests running. A new process attaches by ID.
    for job in list(_generations.values()):
        job.checkpoint(force=True)
        stream = getattr(job, "provider_stream", None)
        if stream is not None:
            close = getattr(stream, "close", None)
            if callable(close):
                close()

app = FastAPI(title=config.title, lifespan=lifespan)

@app.middleware("http")
async def fresh_client_assets(request, call_next):
    response = await call_next(request)
    if request.url.path == "/" or request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-cache, must-revalidate"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return response

app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

_shutting_down = threading.Event()
_generation_lock = threading.RLock()
_generations: dict[str, GenerationJob] = {}
_active_generation_by_conversation: dict[str, str] = {}
_file_archivers = {}


def file_archiver():
    with _generation_lock:
        if db not in _file_archivers:
            endpoints = dict(config.endpoints)
            _file_archivers[db] = FileArchiver(db, GENERATED_DIR, endpoints.__getitem__,
                make_client, download_generated_file, generated_file_metadata, _shutting_down)
        return _file_archivers[db]


def _source_identity(source):
    return (source.get('container_id'), source.get('file_id'))


def _dedupe_sources(*groups):
    result = {}
    for group in groups:
        for source in group or []:
            key = _source_identity(source)
            if not key[1]:
                continue
            result[key] = {**result.get(key, {}), **{k: v for k, v in source.items() if v is not None}}
    return list(result.values())


def _remembered_direct_citations(conversation_id, owner_id, endpoint_id):
    """Return exact file citations seen on the stream, including pathless Azure citations.

    Container listings carry an ``origin`` field. Annotation/file-path references do not,
    which lets us recover late streamed citations without treating arbitrary workspace
    files as user-visible outputs.
    """
    return [row['source'] for row in db.file_sources(conversation_id, owner_id=owner_id)
            if row['endpoint_id'] == endpoint_id and row['source'].get('file_id')
            and row['source'].get('origin') is None]


def file_capture_plan(conversation_id, owner_id, endpoint, response, text, downloads, errors):
    containers, citations, paths = artifacts.references(response)
    paths.update(artifacts.linked_paths(text))

    # Azure can stream a container_file_citation separately from the terminal
    # response. Those citations are synchronously checkpointed to artifact_sources,
    # so include them even when the citation only has filename/container_id/file_id
    # and no /mnt/data path. A provider file ID is already an exact identity.
    direct_citations = _dedupe_sources(
        citations,
        _remembered_direct_citations(conversation_id, owner_id, endpoint.id),
    )
    path_sources = [r['source'] for r in db.file_sources(conversation_id, owner_id=owner_id)
                    if r['endpoint_id'] == endpoint.id and r['source'].get('sandbox_path') in paths]
    owner = db.get_message(owner_id)
    pending_ids = {s['id'] for s in owner['metadata'].get('workspace_sources', [])}
    if pending_ids:
        path_sources.extend(row['source'] for row in db.file_sources(conversation_id)
                            if row['endpoint_id'] == endpoint.id and file_source_id(row) in pending_ids
                            and row['source'].get('sandbox_path') in paths)
    sources = _dedupe_sources(direct_citations, path_sources)
    containers = list(dict.fromkeys(containers + [s['container_id'] for s in sources if s.get('container_id')]))

    unresolved = paths - {d.get('sandbox_path') for d in downloads}
    pending = pending_file_sources(conversation_id, owner_id, paths=paths)
    saved_source_ids = {(row.get('source_container_id'), row.get('source_file_id'))
                        for row in db.list_message_generated_files(owner_id)
                        if artifacts.local_file(GENERATED_DIR, row)}
    pending_citations = [source for source in direct_citations
                         if _source_identity(source) not in saved_source_ids]
    if not (unresolved or pending or pending_citations or errors):
        return None
    ids = list(dict.fromkeys([field(response, 'id')] + response_ids_for_message(conversation_id)))
    cited_only = {key for key in map(_source_identity, direct_citations)
                  if key not in {_source_identity(source) for source in path_sources}}
    saved_cited_only = sum(key in saved_source_ids for key in cited_only)
    return {'status': 'pending', 'endpoint_id': endpoint.id, 'source_owner_id': owner_id,
            'exports': [error['pending_export'] for error in errors or () if error.get('pending_export')],
            'containers': containers, 'citations': sources, 'paths': sorted(paths),
            'response_id': field(response, 'id'), 'response_ids': [rid for rid in ids if rid],
            'started_at': time.time(), 'unresolved_count': len(unresolved),
            'requested_count': len(paths) + len(cited_only),
            'saved_requested_count': len(paths) - len(unresolved) + saved_cited_only,
            'saved_count': len(downloads),
            # A container can contain hundreds of inputs, intermediates, and
            # temporary files. Keep only files the assistant actually linked
            # or cited in its answer. Explicit recovery still accepts one
            # requested sandbox path at a time.
            'capture_workspace': False}


def start_file_archive(message):
    if message and message.get('metadata', {}).get('file_capture'):
        file_archiver().start(message['id'])


def public_file_capture(state):
    return {key: state[key] for key in ('status', 'started_at', 'completed_at', 'last_progress_at',
        'attempts', 'saved_count', 'source_count', 'unresolved_count', 'current_bytes', 'current_size',
        'phase', 'pending_count', 'requested_count', 'saved_requested_count', 'last_saved_at', 'next_retry_at')
        if key in (state or {})}


def get_endpoint_and_model(
    endpoint_id: str | None, model_id: str | None
) -> tuple[EndpointConfig, ModelConfig]:
    # The application intentionally exposes one shared Azure connection. The
    # Endpoint IDs identify the connection in stored metadata.
    endpoint = config.endpoints[config.default_endpoint]
    resolved_model_id = model_id or config.default_model
    model = endpoint.models.get(resolved_model_id)
    if model is None:
        raise HTTPException(status_code=400, detail="Unknown model")
    return endpoint, model


def normalize_message_provider(
    payload: MessageCreate,
) -> tuple[EndpointConfig, ModelConfig]:
    endpoint, model = get_endpoint_and_model(None, payload.model_id)
    payload.endpoint_id = endpoint.id
    payload.model_id = model.id
    return endpoint, model


def validate_message_options(payload: MessageCreate, model: ModelConfig) -> None:
    if payload.fresh_code_interpreter and not payload.use_code_interpreter:
        raise HTTPException(status_code=400, detail="Enable Code Interpreter to start a fresh sandbox")
    if payload.reasoning_effort not in model.reasoning_efforts:
        raise HTTPException(
            status_code=400,
            detail="Unsupported reasoning effort for this model",
        )
    if payload.verbosity not in model.verbosity_options:
        raise HTTPException(
            status_code=400,
            detail="Unsupported verbosity for this model",
        )
    if payload.use_code_interpreter and not model.supports_code_interpreter:
        raise HTTPException(
            status_code=400,
            detail="Code Interpreter is not enabled for this model",
        )
    if payload.use_web_search and not model.supports_web_search:
        raise HTTPException(
            status_code=400,
            detail="Web search is not enabled for this model",
        )


def _historical_attachments(conversation_id: str) -> list[dict[str, Any]]:
    """Return every still-present upload used in the conversation, once."""
    result = []
    seen = set()
    for message in db.list_messages(conversation_id):
        if message.get("role") != "user":
            continue
        for attachment_id in message.get("metadata", {}).get("attachment_ids", []):
            if attachment_id in seen:
                continue
            try:
                attachment = db.get_attachment(attachment_id)
            except KeyError:
                continue
            if attachment.get("conversation_id") == conversation_id:
                seen.add(attachment_id)
                result.append(attachment)
    return result


def _probe_code_container(endpoint: EndpointConfig, container_id: str) -> dict[str, Any]:
    """Verify an exact container with GET only. Never replace state on a transient read error."""
    client = make_client(endpoint)
    try:
        request_client = client.with_options(timeout=20.0, max_retries=0)
        container = request_client.containers.retrieve(container_id=container_id)
        status = str(field(container, "status", "active") or "active").lower()
        if status in {"expired", "deleted", "failed", "error"}:
            return {"usable": False, "reason": f"container_{status}", "status": status}
        return {
            "usable": True,
            "status": status,
            "memory_limit": str(field(container, "memory_limit", "") or "").lower() or None,
        }
    except Exception as exc:
        status_code = getattr(exc, "status_code", None)
        if status_code in {404, 410}:
            return {"usable": False, "reason": "container_expired", "http_status": status_code}
        raise RuntimeError(
            "Could not verify the existing Code Interpreter sandbox. No new generation was submitted. Retry to preserve its state."
        ) from exc
    finally:
        close = getattr(client, "close", None)
        if callable(close):
            close()


def _select_code_container(
    conversation: dict[str, Any], endpoint: EndpointConfig, model: ModelConfig,
    payload: MessageCreate,
) -> dict[str, Any]:
    """Choose whether to reuse the exact previous sandbox or rehydrate a new one."""
    result = {"container_id": None, "fresh": False, "reason": "no_previous_sandbox"}
    if not payload.use_code_interpreter:
        return result
    if payload.fresh_code_interpreter:
        return {**result, "fresh": True, "reason": "requested"}
    if payload.attachment_ids:
        return {**result, "fresh": True, "reason": "new_attachments"}
    response_id = conversation.get("previous_response_id")
    same_chain = (
        response_id
        and conversation.get("previous_endpoint_id") == endpoint.id
        and conversation.get("previous_model_id") == model.id
    )
    if not same_chain:
        return result

    saved = db.get_saved_response(conversation["id"], endpoint.id, response_id)
    containers, _, links = artifacts.references(saved or {})
    completed_with_files = saved and saved.get("status") == "completed" and containers and links
    if not completed_with_files:
        if saved and execution_summary(saved).get("unhealthy"):
            return {**result, "fresh": True, "reason": "previous_execution_failed"}
        if not saved or saved.get("status") != "incomplete":
            return {**result, "reason": "provider_response_chain"}

    if containers:
        container_id = containers[-1]
    else:
        history = db.list_containers(conversation["id"], endpoint.id)
        if not history:
            return {**result, "fresh": True, "reason": "previous_container_unknown"}
        container_id = history[0]
    probe = _probe_code_container(endpoint, container_id)
    if not probe.get("usable"):
        return {**result, "fresh": True, "reason": probe.get("reason", "container_unavailable"), "probe": probe}
    actual_memory = probe.get("memory_limit")
    if actual_memory and actual_memory != payload.code_interpreter_memory_limit:
        return {**result, "fresh": True, "reason": "memory_limit_changed", "probe": probe}
    return {
        "container_id": container_id,
        "fresh": False,
        "reason": "reused_previous_container",
        "probe": probe,
    }


def stream_event_error(event: Any) -> str:
    response = field(event, "response")
    return failure_message(response) if response is not None else error_details(event)["message"]


def sanitize_filename(filename: str) -> str:
    name = Path(filename).name
    name = re.sub(r"[^A-Za-z0-9._ -]+", "_", name).strip()
    return name or "upload.bin"


def _large_archive_member_counts(rows: list[dict[str, Any]]) -> list[tuple[str, int]]:
    """Inspect local ZIP central directories without extracting anything.

    A Code Interpreter container is capped at 1000 total files. Large source
    archives are therefore dangerous even when the ZIP itself is a single input
    file. Surface exact counts to the model so it can read/extract selectively.
    """
    results: list[tuple[str, int]] = []
    seen: set[str] = set()
    for row in rows:
        name = str(row.get("original_name") or row.get("stored_name") or "")
        stored = row.get("stored_name")
        if not stored or not name.lower().endswith(".zip") or name in seen:
            continue
        seen.add(name)
        path = UPLOAD_DIR / str(stored)
        try:
            if path.is_file():
                with zipfile.ZipFile(path, "r") as archive:
                    count = len(archive.infolist())
                if count >= 300:
                    results.append((name, count))
        except (OSError, zipfile.BadZipFile, RuntimeError):
            continue
    return results


def combined_instructions(
    conversation: dict[str, Any], payload: MessageCreate | None = None,
    *, sandbox_restarted: bool = False,
    archive_member_counts: list[tuple[str, int]] | None = None,
    input_loader_name: str | None = None,
) -> str:
    parts = [config.default_instructions.strip()]
    if input_loader_name:
        parts.append(file_transfers.input_loader_instructions(input_loader_name))
    project_id = conversation.get("project_id")
    if project_id:
        try:
            project = db.get_project(project_id)
        except KeyError:
            project = None
        if project and project["instructions"].strip():
            parts.append(
                "Project instructions:\n" + project["instructions"].strip()
            )

    if payload and payload.use_web_search:
        parts.append(
            "Web research instructions:\n"
            "Use web research when the request needs external or current information. "
            "Tasks based entirely on supplied files do not require web research. "
            "When research is needed, "
            "use several credible and independent sources, open relevant "
            "pages, compare evidence, resolve disagreements explicitly, and "
            "ground factual claims in citations returned by the web search "
            "tool. Prefer primary and official sources when available."
        )

    if payload and payload.use_code_interpreter:
        parts.append(
            "Downloadable file instructions:\n"
            "Write incremental project work to /mnt/data. Before memory-intensive processing or notebook "
            "validation, create a compact checkpoint ZIP containing the current source, notebooks, and a progress "
            "note. Exclude unchanged input datasets, virtual environments, caches, and temporary files. Create each "
            "checkpoint in a completed Code Interpreter operation, close the ZIP, then reopen the exact checkpoint "
            "path and verify that it is a regular nonempty file. Do not mention, preannounce, or link a checkpoint "
            "path before that exact file has been written and verified. After verification, link the checkpoint "
            "immediately in an assistant message before continuing. Use distinct checkpoint filenames. If this "
            "request is continuing after a provider timeout, inspect every checkpoint path already mentioned in "
            "the conversation before doing more work. If one was announced but is missing, create a recovery "
            "checkpoint at that exact path from the current recoverable project state, verify it, and state in its "
            "progress note that it is a recovery snapshot. "
            "Code Interpreter containers have a hard 1000-file limit. Treat 700 files as the working ceiling. "
            "Before extracting any ZIP, TAR, repository bundle, or archive, inspect its member count without extracting it. "
            "If full extraction could push the container near 700 files, DO NOT extract it wholesale. Read members directly "
            "with zipfile/tarfile, extract only the small subset currently needed, and remove disposable extracted files before "
            "moving to the next batch. Never create virtual environments, node_modules trees, package caches, bytecode caches, "
            "or thousands of one-file temporary outputs inside /mnt/data. Prefer compact archives, databases, and a small stable "
            "working tree. After each verified checkpoint, clean disposable extraction/temp directories while preserving source, "
            "notebooks, final artifacts, and checkpoint ZIPs. "
            "Process large PDFs and notebook validation serially unless parallel memory use is demonstrably bounded. "
            "Stream archive operations instead of loading complete archives into memory. "
            "When the user asks for a downloadable artifact, create the final artifact as a regular file "
            "under /mnt/data and use the exact path of that regular file in the final answer. Do not link "
            "to a symlink, hard link, renamed alias, temporary path, directory, or a nicer filename that was "
            "not actually written. As the last file-producing operation, write or byte-copy the final bytes "
            "to the exact /mnt/data path you will link, close the file, reopen that exact path in binary mode, "
            "and verify that it exists and has the expected nonzero size before replying. Link only paths that "
            "you verified after the final write. If the exact path cannot be verified, do not claim that a "
            "downloadable file is available."
        )
        if archive_member_counts:
            inventory = "; ".join(f"{name}: {count} members" for name, count in archive_member_counts)
            parts.append(
                "Code Interpreter archive safety warning:\n"
                f"The application inspected these attached ZIPs locally without extracting them: {inventory}. "
                "Those member counts are large enough to threaten the 1000-file container limit. Do not extract "
                "those archives wholesale. Read their manifests/member lists in place and extract only bounded subsets."
            )

        if sandbox_restarted:
            parts.append(
                "The previous Code Interpreter sandbox could not be reused, so this request is running in a new "
                "sandbox. Conversation history, original chat attachments, and all outputs already saved by the "
                "application are attached again. Inspect them for checkpoints before rebuilding. Python variables "
                "and files that were never saved or linked cannot be transferred."
            )

    return "\n\n".join(part for part in parts if part)


def conversation_context(
    conversation: dict[str, Any],
    payload: MessageCreate,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
]:
    attachments: list[dict[str, Any]] = []
    for attachment_id in payload.attachment_ids:
        try:
            attachment = db.get_attachment(attachment_id)
        except KeyError:
            raise HTTPException(
                status_code=400,
                detail=f"Attachment not found: {attachment_id}",
            )
        if attachment["conversation_id"] != conversation["id"]:
            raise HTTPException(status_code=400, detail="Attachment mismatch")
        attachments.append(attachment)

    project_files: list[dict[str, Any]] = []
    if conversation.get("project_id"):
        project_files = db.list_project_files(
            conversation["project_id"], active_only=True
        )

    retained_generated_files = current_versions(db.list_generated_files(conversation["id"]))
    return attachments, project_files, retained_generated_files


def prepare_provider_files(
    endpoint: EndpointConfig,
    attachments: list[dict[str, Any]],
    project_files: list[dict[str, Any]],
    generated_files: list[dict[str, Any]],
    *, on_progress=None, cancel_event=None,
) -> tuple[list[str], list[tuple[dict[str, Any], str]]]:
    provider_file_ids: list[str] = []
    named_provider_files: list[tuple[dict[str, Any], str]] = []

    def add_file(file_row: dict[str, Any], provider_file_id: str) -> None:
        if not provider_file_id.startswith(SHARDED_FILE_PREFIX) and provider_file_id not in provider_file_ids:
            provider_file_ids.append(provider_file_id)
        named_provider_files.append((file_row, provider_file_id))

    sources = [
        SourceFile(kind, row, directory / row["stored_name"])
        for kind, rows, directory in (
            ("attachment", attachments, UPLOAD_DIR),
            ("project", project_files, UPLOAD_DIR),
            ("generated", generated_files, GENERATED_DIR),
        )
        for row in rows
    ]
    before_count = len(sources)
    sources = select_inputs(sources)
    if on_progress and len(sources) != before_count:
        on_progress({'operation': 'select_files', 'status': 'ready',
                     'source_count': len(sources), 'unchanged_input_copies': before_count - len(sources)})
    setters = {"attachment": db.set_provider_file,
               "project": db.set_project_provider_file,
               "generated": db.set_generated_provider_file}
    def upload(endpoint, path, name):
        return upload_file(endpoint, path, name, cache_dir=DATA_DIR / "upload-parts",
                           on_progress=on_progress, cancel_event=cancel_event)

    planned = plan_files(sources)
    for item in planned:
        if cancel_event and cancel_event.is_set():
            from .upload_session import UploadInterrupted
            raise UploadInterrupted("File preparation stopped")
        if on_progress:
            rows = item if isinstance(item, list) else [item]
            on_progress({"operation": "prepare_file", "status": "preparing",
                         "source_count": len(rows),
                         "size_bytes": sum(source.path.stat().st_size for source in rows)})
        if isinstance(item, list):
            row, provider_file_id = upload_bundle(
                endpoint, item, DATA_DIR / "file-bundles", upload
            )
        else:
            row = item.row
            provider_file_id = row["provider_files"].get(endpoint.id)
            if not provider_file_id or (provider_file_id.startswith(SHARDED_FILE_PREFIX)
                                        and not file_transfers.decode_transfer(provider_file_id)):
                provider_file_id = upload(endpoint, item.path, row["original_name"])
                setters[item.kind](row["id"], endpoint.id, provider_file_id)
        add_file(row, provider_file_id)

    return provider_file_ids, named_provider_files


def build_input_payload(
    *,
    conversation: dict[str, Any],
    payload: MessageCreate,
    named_provider_files: list[tuple[dict[str, Any], str]],
    allow_previous_response: bool = True,
    input_loader_name: str | None = None,
) -> tuple[list[dict[str, Any]], str | None]:
    current_content: list[dict[str, str]] = [
        {"type": "input_text", "text": payload.content.strip()}
    ]
    archive_context = bundle_prompt(named_provider_files, staged=bool(input_loader_name))
    if archive_context:
        current_content.append({"type": "input_text", "text": archive_context})
    transferred = [item.input_path(staged=bool(input_loader_name)) for _, file_id in named_provider_files
                   if (item := file_transfers.decode_transfer(file_id))]
    if transferred:
        locations = ("Use these original input paths once the input loader completes successfully: " if input_loader_name
                     else "These verified original input files are available in Code Interpreter. Use their paths: ")
        current_content.append({"type": "input_text", "text": locations + json.dumps(list(dict.fromkeys(transferred)))})
    # Direct model inputs share a 50 MB budget. All files remain available
    # intact in Code Interpreter, including those that do not fit this budget.
    direct_bytes = 0
    direct_ids = set()
    for file_row, provider_file_id in named_provider_files:
        size = file_row.get("size_bytes", 0)
        if (not provider_file_id.startswith(SHARDED_FILE_PREFIX)
                and supports_context_stuffing(file_row["original_name"])
                and provider_file_id not in direct_ids
                and size < MAX_DIRECT_INPUT_BYTES
                and direct_bytes + size <= MAX_DIRECT_INPUT_BYTES):
            current_content.append({"type": "input_file", "file_id": provider_file_id})
            direct_ids.add(provider_file_id)
            direct_bytes += size
    current_input: dict[str, Any] = {
        "role": "user",
        "content": current_content,
    }

    can_continue = bool(
        conversation.get("previous_response_id")
        and conversation.get("previous_endpoint_id") == payload.endpoint_id
        and conversation.get("previous_model_id") == payload.model_id
        and allow_previous_response
    )

    if can_continue:
        return [current_input], conversation["previous_response_id"]

    messages = db.list_messages(conversation["id"])
    prior_messages = messages[:-1]
    history: list[dict[str, Any]] = build_history_input(prior_messages)
    history.append(current_input)
    return history, None


def generated_file_metadata(
    conversation_id: str, file_row: dict[str, Any]
) -> dict[str, Any]:
    return {
        "id": file_row["id"],
        "filename": file_row["original_name"],
        "sandbox_path": file_row.get("sandbox_path"),
        "content_type": file_row.get("content_type"),
        "size_bytes": int(file_row["size_bytes"]),
        "url": (
            f"/api/conversations/{conversation_id}/generated-files/"
            f"{file_row['id']}/download"
        ),
    }


def file_source_id(row):
    source = row['source']
    return str(uuid.uuid5(uuid.NAMESPACE_URL, json.dumps(
        [row['endpoint_id'], source['container_id'], source['file_id']])))


def pending_file_sources(conversation_id, owner_id, *, paths=None):
    saved = {(r.get('source_endpoint_id'), r.get('source_container_id'), r.get('source_file_id'), r['size_bytes'])
             for r in db.list_generated_files(conversation_id) if artifacts.local_file(GENERATED_DIR, r)}
    pending = {}
    for row in db.file_sources(conversation_id, owner_id=owner_id):
        source = row['source']
        if paths is not None and source.get('sandbox_path') not in set(paths):
            continue
        if any(key[:3] == (row['endpoint_id'], source['container_id'], source['file_id'])
               and (source.get('expected_bytes') is None or key[3] == source['expected_bytes']) for key in saved):
            continue
        source_id = file_source_id(row)
        pending[source_id] = {'id': source_id, 'filename': source.get('filename') or source['file_id'],
                             'url': f'/api/conversations/{conversation_id}/file-sources/{source_id}/download'}
    return list(pending.values())


@app.get('/api/conversations/{conversation_id}/file-sources/{source_id}/download')
def download_file_source(conversation_id: str, source_id: str, message_id: str | None = None):
    if message_id:
        try:
            message = db.get_message(message_id)
        except KeyError:
            raise HTTPException(404, 'Message not found.')
        if message['conversation_id'] != conversation_id or message['role'] != 'assistant':
            raise HTTPException(404, 'Message not found.')
        metadata = message.get('metadata', {})
        allowed = {item['id'] for item in metadata.get('workspace_sources', [])}
        allowed.update(item.get('source_reference_id') for item in metadata.get('generated_files', []))
        if source_id not in allowed:
            raise HTTPException(404, 'File source not linked to this message.')
    def deliver(row, path):
        if message_id:
            download = {**generated_file_metadata(conversation_id, row), 'kind': 'workspace',
                        'source_reference_id': source_id}
            db.attach_recovered_file(conversation_id, message_id, row, download)
            return download
        return FileResponse(path, filename=row['original_name'], media_type=row.get('content_type'))
    match = next((r for r in db.file_sources(conversation_id) if file_source_id(r) == source_id), None)
    if match is None:
        raise HTTPException(404, 'File source not found in this conversation.')
    source = match['source']
    for row in reversed(db.list_generated_files(conversation_id)):
        if (row.get('source_endpoint_id'), row.get('source_container_id'), row.get('source_file_id')) == (
                match['endpoint_id'], source['container_id'], source['file_id']):
            if source.get('expected_bytes') is not None and row['size_bytes'] != source['expected_bytes']:
                continue
            path = artifacts.local_file(GENERATED_DIR, row, verify=True)
            if path:
                return deliver(row, path)
    endpoint = config.endpoints.get(match['endpoint_id'])
    if endpoint is None:
        raise HTTPException(409, 'The file source connection is unavailable.')
    errors = []
    records = artifacts.retain_sources(endpoint, [source], GENERATED_DIR, conversation_id,
        download_generated_file, database=db, owner_id=message_id or match['owner_id'], errors=errors, refresh=False)
    if not records:
        raise HTTPException(502, 'The provider file could not be downloaded. Retry while its sandbox is available.')
    row = records[0]
    return deliver(row, GENERATED_DIR / row['stored_name'])


def response_ids_for_message(conversation_id, message_id=None):
    messages = (db.list_messages_through(conversation_id, message_id) if message_id
                else db.list_messages(conversation_id))
    ids = [m['metadata']['response_id'] for m in reversed(messages)
           if m.get('metadata', {}).get('response_id')]
    return list(dict.fromkeys(ids + db.generation_response_ids(conversation_id, message_id)))


def persist_generated_files(endpoint, response, conversation_id, *, owner_id=None, errors=None, refresh=True):
    errors = errors if errors is not None else []
    containers, citations, paths = artifacts.references(response)
    if owner_id:
        saved_response = artifacts.raw(response)
        saved_response.setdefault('id', field(response, 'id'))
        db.remember_response(conversation_id, owner_id, endpoint.id, saved_response)
    db.remember_containers(conversation_id, endpoint.id, containers)

    # A background stream can deliver the file annotation as a separate event
    # while the terminal response object omits it. Stream events are checkpointed
    # before finalization, so merge those exact citation IDs back in here. Never
    # sweep container listings: only annotation-like sources without an origin are
    # eligible for this recovery path.
    remembered = (_remembered_direct_citations(conversation_id, owner_id, endpoint.id)
                  if owner_id else [])
    sources = _dedupe_sources(citations, remembered)
    if any(not s['container_id'] and s.get('filename') == s['file_id'] for s in sources):
        with make_client(endpoint).with_options(timeout=file_reads.timeout(15), max_retries=0) as client:
            sources = artifacts.describe_sources(client, sources, paths)
    if owner_id:
        db.remember_file_sources(conversation_id, owner_id, endpoint.id, sources)
    # Save exact citations before any potentially slow history lookup.
    records = artifacts.retain_sources(endpoint, sources, GENERATED_DIR, conversation_id,
        download_generated_file, database=db, owner_id=owner_id, errors=errors, refresh=refresh)
    covered = {r.get('sandbox_path') for r in records}
    for path in sorted(paths - covered):
        local = [f for f in db.list_generated_files(conversation_id)
                 if f.get('message_id') == owner_id and f.get('sandbox_path') == path
                 and artifacts.local_file(GENERATED_DIR, f, verify=True)]
        matching = artifacts.choose_local(local)
        if matching:
            records.append(matching)
            continue
        try:
            file_reads.check()
            ids = [field(response, 'id')] + response_ids_for_message(conversation_id)
            source = artifacts.find_in_history(endpoint, ids, path,
                db.list_containers(conversation_id, endpoint.id),
                saved_sources=db.list_file_sources(conversation_id, endpoint.id),
                load_response=lambda rid: db.get_saved_response(conversation_id, endpoint.id, rid),
                save_response=(lambda raw: db.remember_response(conversation_id, owner_id, endpoint.id, raw)) if owner_id else None)
            records.extend(artifacts.retain_sources(endpoint, [source], GENERATED_DIR, conversation_id,
                download_generated_file, database=db, owner_id=owner_id, errors=errors))
        except Exception as exc:
            errors.append({'filename': path, 'error': str(exc)})
    resolved = {v for row in records for v in (row.get('sandbox_path'), row['original_name']) if v}
    errors[:] = [e for e in errors if e.get('filename') not in resolved]
    return records, [generated_file_metadata(conversation_id, record) for record in records]


def capture_code_files(endpoint, item, conversation_id, owner_id, errors, *, cancelled=None, on_progress=None):
    if file_reads.stopped() or (cancelled and cancelled()):
        return []
    containers, citations, linked = artifacts.references(item)
    if not containers and not citations:
        return []
    db.remember_containers(conversation_id, endpoint.id, containers)
    retained = []
    try:
        # A citation is sufficient to download, even if listing fails. Do not
        # enumerate a whole Code Interpreter container here. It commonly holds
        # user inputs, extracted members, checkpoints, and temporary artifacts
        # that were never offered as downloads.
        retained.extend(artifacts.retain_sources(
            endpoint, citations, GENERATED_DIR, conversation_id,
            download_generated_file, database=db, owner_id=owner_id, errors=errors,
            refresh=bool(item.get('capture_final')), cancelled=cancelled, on_progress=on_progress
        ))
        missing = linked - {source.get('sandbox_path') for source in citations}
        if missing and containers and not file_reads.stopped():
            # Resolve only paths that appeared in the assistant output. This
            # metadata lookup is deliberately path-scoped and never turns into
            # a download of the rest of the container.
            listing_errors = []
            with make_client(endpoint).with_options(timeout=file_reads.timeout(30.0), max_retries=0) as client:
                sources = artifacts.list_sources(client, containers, missing, errors=listing_errors,
                                                 include_inputs=True)
            # During streaming, a link can arrive before Azure publishes its
            # container-file metadata. Treat that as an expected race, not a
            # permanent file error. The final capture pass records failures only
            # if the requested path is still unresolved after the response ends.
            if item.get('capture_final'):
                missing_name = next(iter(missing)) if len(missing) == 1 else None
                errors.extend({**({'filename': missing_name} if missing_name else {}),
                               'operation': 'resolve linked file', 'error': type(exc).__name__}
                              for exc in listing_errors if not isinstance(exc, InterruptedError))
            cited = {(s['container_id'], s['file_id']) for s in citations}
            sources = [s for s in sources if (s['container_id'], s['file_id']) not in cited]
            retained.extend(artifacts.retain_sources(
                endpoint, sources, GENERATED_DIR, conversation_id,
                download_generated_file, database=db, owner_id=owner_id, errors=errors,
                refresh=bool(item.get('capture_final')), cancelled=cancelled,
                on_progress=on_progress
            ))
    except Exception as exc:
        if isinstance(exc, InterruptedError):
            return retained
        errors.append({"operation": "early file capture", "error": type(exc).__name__})
    # A single file can be observed first by path and later by citation. Return
    # each retained local artifact once so the live generation event stream can
    # safely publish it without making the browser wait for assistant-message
    # finalization.
    unique = {}
    for row in retained:
        key = row.get('id') or (row.get('source_container_id'), row.get('source_file_id'))
        unique[key] = row
    return list(unique.values())



def _expanded_provider_ids(provider_file_ids):
    return list(dict.fromkeys(provider_file_ids))


def _needs_file_export_preflight(payload: MessageCreate, use_code_interpreter: bool, *, has_input_files: bool) -> bool:
    if not use_code_interpreter:
        return False
    if FILE_EXPORT_PREFLIGHT_MODE in {"0", "false", "no", "never", "off"}:
        return False
    if FILE_EXPORT_PREFLIGHT_MODE in {"1", "true", "yes", "always", "on"}:
        return True
    # Auto mode requires input files before checking downloads.
    return has_input_files and (
        payload.fresh_code_interpreter
        or payload.max_output_tokens >= FILE_EXPORT_PREFLIGHT_TOKEN_THRESHOLD
        or payload.reasoning_effort.lower() in {"xhigh", "max"}
    )


def _preflight_code_interpreter_container(
    endpoint, model, provider_file_ids, generation_id, memory_limit="4g", *, container_id=None
):
    """Create the real CI container and prove generated-file download before costly work.

    This is intentionally a foreground, tiny response. The returned container is
    then reused by the foreground streamed response, so a passing probe validates the
    same Azure container and the same container-files download route that recovery
    will use later.
    """
    expanded_ids = _expanded_provider_ids(provider_file_ids)
    if len(expanded_ids) > 50:
        raise ValueError("Code Interpreter accepts at most 50 file IDs. Bundle the files before submitting.")

    client = make_client(endpoint)
    try:
        if not container_id:
            container = client.with_options(timeout=60.0, max_retries=0).containers.create(
                name=f"chat-{str(generation_id)[:24]}", file_ids=expanded_ids, memory_limit=memory_limit)
            container_id = str(field(container, "id") or "")
            if not container_id:
                raise RuntimeError("Azure created no Code Interpreter container ID.")

        nonce = uuid.uuid4().hex
        probe_path = f"/mnt/data/__chat_file_export_probe_{nonce[:12]}.txt"
        prompt = (
            "Use Code Interpreter. This is a file-download preflight only. "
            f"Write exactly this ASCII text to {probe_path}: {nonce}\\n"
            "Close the file, reopen it, verify the bytes, and then cite/attach that exact file in your final message. "
            "Do not create any other file."
        )
        request_client = client.with_options(timeout=90.0, max_retries=0)
        response = request_client.responses.create(
            model=model.deployment,
            input=prompt,
            tools=[{"type": "code_interpreter", "container": container_id}],
            tool_choice={"type": "code_interpreter"},
            text={"verbosity": "low"},
            **file_exports.request_options(model),
            store=True,
            include=["code_interpreter_call.outputs"],
        )
        raw = artifacts.raw(response)
        if field(raw, 'status') not in {None, 'completed'}:
            raise file_exports.FileExportError('The file-export preflight did not complete.', raw,
                                               reason='preflight_incomplete')
        containers, citations, _ = artifacts.references(raw)
        if container_id not in containers:
            containers.append(container_id)

        candidates = {}
        for source in citations:
            if source.get("container_id") == container_id:
                candidates[(container_id, source.get("file_id"))] = source
        listing_errors = []
        for delay in (0, 0.5, 1.0, 2.0):
            if delay:
                time.sleep(delay)
            exact = artifacts.list_sources(
                request_client, [container_id], {probe_path}, errors=listing_errors, include_inputs=True
            )
            for source in exact:
                candidates[(source.get("container_id"), source.get("file_id"))] = source
            if any(all(key) for key in candidates):
                break

        candidates = {key: source for key, source in candidates.items() if all(key)}
        if not candidates:
            detail = type(listing_errors[-1]).__name__ if listing_errors else "no cfile returned"
            raise RuntimeError(f"Azure file-export probe created no downloadable container file ({detail}).")

        # Prefer the exact path when available. Otherwise a sole citation is safe
        # because the probe creates exactly one file with a unique nonce.
        exact = [source for source in candidates.values()
                 if source.get("sandbox_path") == probe_path or Path(str(source.get("filename") or "")).name == Path(probe_path).name]
        if len(exact) == 1:
            source = exact[0]
        elif len(candidates) == 1:
            source = next(iter(candidates.values()))
        else:
            raise RuntimeError("Azure returned several files for a one-file export probe.")

        downloaded = download_generated_file(endpoint, source["container_id"], source["file_id"])
        content = bytes(downloaded.content)
        if content.strip() != nonce.encode("ascii"):
            raise RuntimeError("Azure returned a file ID for the probe, but its downloaded bytes did not match the probe.")

        baseline = []
        baseline_errors = []
        for item in artifacts.list_sources(request_client, [container_id], None,
                                           errors=baseline_errors, include_inputs=True):
            if item.get("file_id"):
                baseline.append(item["file_id"])
        return {
            "status": "passed",
            "container_id": container_id,
            "probe_response_id": field(response, "id"),
            "probe_file_id": source.get("file_id"),
            "probe_bytes": len(content),
            "baseline_file_ids": list(dict.fromkeys(baseline)),
            "memory_limit": memory_limit,
        }
    except Exception:
        # Do not launch the expensive main inference if this throws. The container
        # will expire naturally; keeping it briefly makes diagnostics possible.
        raise
    finally:
        close = getattr(client, "close", None)
        if callable(close):
            close()


def _recent_root_output_candidates(endpoint, container_id, baseline_file_ids, started_at, extensions):
    """Return only new root-level assistant files, never the whole CI workspace."""
    baseline = set(baseline_file_ids or [])
    wanted_ext = {ext.lower() for ext in extensions if ext}
    errors = []
    with make_client(endpoint).with_options(timeout=30.0, max_retries=0) as client:
        sources = artifacts.list_sources(client, [container_id], None, errors=errors, include_inputs=True)
    result = []
    for source in sources:
        path = artifacts._container_path(source.get("sandbox_path") or "")
        if not path or Path(path).parent.as_posix() != "/mnt/data":
            continue
        if source.get("file_id") in baseline:
            continue
        if source.get("origin") != "assistant":
            continue
        created = source.get("created_at")
        if created is not None and float(created) + 5 < float(started_at):
            continue
        if wanted_ext and Path(path).suffix.lower() not in wanted_ext:
            continue
        if Path(path).name.startswith("__chat_file_export_probe_"):
            continue
        result.append(source)
    result.sort(key=lambda row: float(row.get("created_at") or 0), reverse=True)
    return result[:8], errors


def _container_file_ids(endpoint, container_id):
    """Take a metadata-only baseline so later recovery considers only new files."""
    errors = []
    with make_client(endpoint).with_options(timeout=30.0, max_retries=0) as client:
        sources = artifacts.list_sources(client, [container_id], None, errors=errors, include_inputs=True)
    transient = [exc for exc in errors if getattr(exc, "status_code", None) not in {404, 410}]
    if transient:
        raise RuntimeError(
            "Could not inventory the existing Code Interpreter sandbox. No new generation was submitted."
        ) from transient[-1]
    return list(dict.fromkeys(source["file_id"] for source in sources if source.get("file_id")))


def _repair_missing_sandbox_files(endpoint, model, container_id, previous_response_id, missing_paths, *, verified=None):
    """Ask the same stored response context to finish only missing file delivery.

    This is a single synchronous repair turn against the already-live Code
    Interpreter container. It is only used after the main response has completed
    and promised /mnt/data links that the provider cannot resolve. The previous
    response supplies the original task context, so the repair can finish
    packaging from work already present in the sandbox instead of guessing from
    filenames in the frontend.
    """
    paths = []
    for value in missing_paths:
        path = artifacts._container_path(value)
        if path and path not in paths:
            paths.append(path)
    if not container_id or not previous_response_id or not paths:
        return {}, []
    verified = verified or {}

    prompt = (
        "File delivery repair only. Do not redo the user's research or analysis. "
        "The immediately previous response promised downloadable files at the exact paths below, "
        "but the application could not resolve them as downloadable container files.\n\n"
        + "\n".join(f"- {path}" for path in paths)
        + "\n\nUse Code Interpreter in the existing container. For each path, first check whether the exact "
          "regular file already exists. If it exists, leave its bytes unchanged. If it does not exist, use the "
          "work products already present in the container and the context of the previous response to finish only "
          "the promised file packaging or final write at that exact path. Do not invent placeholder content, do not "
          "substitute a different artifact merely because its filename looks similar, and do not repeat web research. "
          "After writing, close and reopen each exact file, verify it is a non-empty regular file, and for ZIP files "
          "run an integrity test. In your response, link only the exact paths you successfully verified. If a promised "
          "artifact cannot be faithfully completed from the existing work, say so and do not create a fake file. "
          "Attach the files as native Code Interpreter file citations for download."
    )
    if verified:
        prompt += ("\nThese files were already verified. For them, attach only the existing original, without "
                   "recreating, editing or replacing it. You can also attach its verified export copy. "
                   "Omit any unavailable files. The original paths and their verified copies are:\n"
                   + json.dumps({path: verified[path]['export_path'] for path in paths if path in verified}))

    wanted = set(paths)
    found = {}

    def collect(sources):
        for source in sources:
            if source.get('container_id') != container_id or not source.get('file_id') or source.get('origin') == 'user':
                continue
            source = file_exports.verified_source(source, verified) or source
            if source.get('sandbox_path') in wanted:
                found[source['file_id']] = source

    def resolved():
        return {source['sandbox_path'] for source in found.values()}

    client = make_client(endpoint)
    try:
        request_client = client.with_options(timeout=300.0, max_retries=0)
        if verified:
            # Earlier exports may have appeared in the listing while the other files were being checked.
            collect(artifacts.list_sources(request_client, [container_id], errors=[]))
            if resolved() == wanted:
                return {}, list(found.values())
        result = request_client.responses.create(
            model=model.deployment,
            previous_response_id=previous_response_id,
            input=prompt,
            tools=[{'type': 'code_interpreter', 'container': container_id}],
            tool_choice='required',
            text={'verbosity': 'low'},
            **file_exports.request_options(model),
            store=True,
            include=['code_interpreter_call.outputs'],
        )
        raw = artifacts.raw(result)
        if file_exports.export_is_blocked(raw):
            raise file_exports.FileExportBlocked('Azure blocked this file delivery.')
        if field(raw, 'status') not in {None, 'completed'}:
            raise RuntimeError(f"File delivery repair ended with status {field(raw, 'status')!r}.")

        collect(artifacts.references(raw)[1])
        listing_errors = []
        for delay in (0, 0.5, 1.0, 2.0):
            if resolved() == wanted:
                break
            if delay:
                time.sleep(delay)
            collect(artifacts.list_sources(request_client, [container_id], None if verified else wanted,
                                           errors=listing_errors))
        if listing_errors and not found:
            raise RuntimeError('Azure did not expose repaired files through the container file API.') from listing_errors[-1]
        return raw, list(found.values())
    finally:
        close = getattr(client, 'close', None)
        if callable(close):
            close()


def _export_unpublished_sandbox_file(endpoint, model, container_id, sandbox_path):
    """Force one existing sandbox file through a normal (non-background) CI response.

    Azure occasionally leaves a real /mnt/data file visible to Code Interpreter but
    omits both the container-file citation and the corresponding cfile resource.
    Background retries cannot download such a path because the container API only
    accepts file IDs. This sidecar request is intentionally tiny, synchronous, and
    bound to the already-existing container. It byte-copies the requested file to a
    fresh export path, then we resolve only that exact export path/citation.
    """
    source_path = artifacts._container_path(sandbox_path)
    if not source_path or not container_id:
        raise FileNotFoundError('The sandbox file cannot be exported without a valid container and /mnt/data path.')

    safe_name = re.sub(r'[^\w.() -]', '_', Path(source_path).name)[:160] or 'download.bin'
    token = uuid.uuid4().hex[:12]
    export_path = f'/mnt/data/chat-export-{token}-{safe_name}'
    prompt = (
        'Use Code Interpreter on the existing container. Do not regenerate or recompute the requested artifact.\n'
        f'Source file: {source_path}\n'
        f'Export file: {export_path}\n\n'
        'Run the following Python exactly as written in a completed Code Interpreter call. '
        'Do not create the source if it is missing. Report the printed result. '
        'Only if its status is verified, provide a downloadable link to the export file. '
        'Do not link the source path or create any other files.\n\n'
        + file_exports.verification_code(source_path, export_path)
    )

    client = make_client(endpoint)
    try:
        request_client = client.with_options(timeout=180.0, max_retries=0)
        baseline_errors = []
        baseline = {
            source.get('file_id')
            for source in artifacts.list_sources(
                request_client, [container_id], None, errors=baseline_errors, include_inputs=True
            )
            if source.get('file_id')
        }
        result = request_client.responses.create(
            model=model.deployment,
            input=prompt,
            tools=[{'type': 'code_interpreter', 'container': container_id}],
            tool_choice='required',
            text={'verbosity': 'low'},
            **file_exports.request_options(model),
            store=True,
            include=['code_interpreter_call.outputs'],
        )
        raw = artifacts.raw(result)
        if file_exports.export_is_blocked(raw):
            raise file_exports.FileExportError('Azure blocked this file export.', raw, reason='export_blocked')
        if field(raw, 'status') not in {None, 'completed'}:
            raise file_exports.FileExportError('The file-export response did not complete.', raw,
                                               reason='export_incomplete')
        evidence = file_exports.execution_result(raw, source_path, export_path, container_id=container_id)
        if evidence and evidence['status'] != 'verified':
            raise file_exports.FileExportError(
                'Code Interpreter could not verify the requested source file.', raw,
                reason=evidence['status'])
        _, citations, _ = artifacts.references(raw)

        # Prefer a native container_file_citation. If Azure omitted the
        # annotation again, check only the exact export path, never the whole
        # workspace. Normal (non-background) execution often materializes the
        # new file as a cfile even when the message annotation is absent.
        candidates = {}
        for source in citations:
            name = Path(source.get('sandbox_path') or source.get('filename') or '').name
            if (source.get('container_id') == container_id
                    and (name == Path(export_path).name
                         or name.endswith('-' + Path(export_path).name))):
                candidates[(source.get('container_id'), source.get('file_id'))] = source
        listing_errors = []
        for source in artifacts.list_sources(
            request_client, [container_id], {export_path}, errors=listing_errors, include_inputs=True
        ):
            candidates[(source.get('container_id'), source.get('file_id'))] = source

        candidates = {key: value for key, value in candidates.items() if all(key)}
        if len(candidates) != 1:
            # Accept a provider-prefixed path only when it contains this
            # operation's unique export name. An unrelated new ZIP can be
            # published concurrently, so a one-file delta is not identity.
            delta_errors = []
            delta = [
                source for source in artifacts.list_sources(
                    request_client, [container_id], None, errors=delta_errors, include_inputs=True
                )
                if source.get('file_id') not in baseline
                and source.get('origin') != 'user'
            ]
            export_name = Path(export_path).name
            named = [source for source in delta
                     if Path(source.get('sandbox_path') or source.get('filename') or '').name == export_name
                     or Path(source.get('sandbox_path') or source.get('filename') or '').name.endswith('-' + export_name)]
            if len(named) == 1:
                source = named[0]
                candidates = {(source.get('container_id'), source.get('file_id')): source}
            listing_errors.extend(delta_errors)

        if len(candidates) != 1:
            pending_export = {'container_id': container_id, 'sandbox_path': source_path,
                              'export_path': export_path, 'response_id': field(raw, 'id')}
            if evidence:
                pending_export.update(expected_bytes=evidence['bytes'], expected_sha256=evidence['sha256'])
            if listing_errors or baseline_errors:
                cause = (listing_errors or baseline_errors)[-1]
                raise file_exports.FileExportError(
                    'Azure did not publish the forced export as a downloadable container file.', raw,
                    reason='file_metadata_unavailable', pending_export=pending_export) from cause
            raise file_exports.FileExportError(
                ('Code Interpreter verified the file. Azure has yet to supply a download ID.' if evidence else
                 'No file ID was published for this export. Source-file existence is unconfirmed.'), raw,
                pending_export=pending_export)

        source = dict(next(iter(candidates.values())))
        source['provider_sandbox_path'] = source.get('sandbox_path')
        source['sandbox_path'] = source_path
        source['filename'] = Path(source_path).name
        if evidence:
            source['expected_bytes'] = evidence['bytes']
            source['expected_sha256'] = evidence['sha256']
        return source, raw
    finally:
        close = getattr(client, 'close', None)
        if callable(close):
            close()


def _retain_verified_export(endpoint, model, export, response, conversation_id, owner_id):
    if not file_exports.can_read_verified_copy(export, response):
        return None
    with make_client(endpoint) as client:
        content = file_exports.read_verified_copy(client, model, export)
    return artifacts.retain_verified_output(endpoint, export, content, GENERATED_DIR, conversation_id,
                                             database=db, owner_id=owner_id)


def _previous_export_blocked(message, path):
    """Older releases kept delivery blocks in the generation diagnostics."""
    match = re.fullmatch(r'/api/generations/([\w-]+)/diagnostics', message['metadata'].get('diagnostics_url', ''))
    if not match:
        return False
    try:
        job = db.get_generation_job(match[1])
    except KeyError:
        return False
    if job.get('assistant_message_id') != message['id'] or job.get('conversation_id') != message['conversation_id']:
        return False
    diagnostics = job.get('diagnostics') or {}
    repair = diagnostics.get('file_delivery_repair') or {}
    if repair.get('blocked') and path in repair.get('paths', []):
        return True
    return any(attempt.get('path') == path and (
        attempt.get('reason') == 'export_blocked' or attempt.get('code') == 'content_filter' or
        (attempt.get('verified_read') or {}).get('type') == 'FileExportBlocked'
    ) for attempt in diagnostics.get('file_export_recovery', []))


def finish_file_capture(job, records, downloads, errors=None, *, input_index=None, linked=()):
    records = list({row['id']: row for row in records}.values())
    downloads = list({row['id']: row for row in downloads}.values())
    # Early files remain usable even if the final Azure response fails or omits citations.
    present = {r["id"] for r in records}
    def identity(row):
        return (row.get('source_endpoint_id'), row.get('source_container_id'),
                row.get('sandbox_path') or row.get('source_file_id'))
    versions = {identity(r) for r in records}
    for row in reversed(db.list_message_generated_files(job.user_message["id"])):
        if row["id"] not in present:
            if row.get('sandbox_path') not in set(linked):
                continue
            records.append(row)
            present.add(row['id'])
            if identity(row) not in versions:
                metadata = generated_file_metadata(job.conversation_id, row)
                metadata['kind'] = 'workspace'
                downloads.append(metadata)
                versions.add(identity(row))
    by_id = {row['id']: row for row in records}
    for download in downloads:
        if download.get('sandbox_path') in linked:
            download['kind'] = 'output'
        elif input_index and download['id'] in by_id and input_index.matches(by_id[download['id']]):
            download['kind'] = 'input_copy'
    # Reused files already associated with earlier assistant messages stay there.
    if errors is not None:
        resolved = {v for row in downloads for v in (row.get('sandbox_path'), row.get('filename')) if v}
        errors[:] = list({(error.get('filename'), error.get('operation'), error.get('error')): error
                          for error in errors if error.get('filename') not in resolved}.values())
    return [r for r in records if not r.get("message_id") or r["message_id"] == job.user_message["id"]], downloads


@app.get('/api/conversations/{conversation_id}/messages/{message_id}/files')
def message_files(conversation_id: str, message_id: str):
    try:
        message = db.get_message(message_id)
    except KeyError:
        raise HTTPException(404, 'Message not found.')
    if message['conversation_id'] != conversation_id or message['role'] != 'assistant':
        raise HTTPException(404, 'Message not found.')
    metadata = message['metadata']
    return {**{key: metadata.get(key, []) for key in ('generated_files', 'workspace_sources', 'file_errors')},
            'file_capture': public_file_capture(metadata.get('file_capture'))}


@app.post("/api/conversations/{conversation_id}/messages/{message_id}/files/recover")
def recover_message_file(conversation_id: str, message_id: str, payload: FileRecover):
    with artifacts.file_lock((conversation_id, message_id, payload.sandbox_path)):
        try:
            message = db.get_message(message_id)
            conversation = db.get_conversation(conversation_id)
        except KeyError:
            raise HTTPException(404, "Conversation or message not found")
        path = artifacts._container_path(payload.sandbox_path)
        if message["conversation_id"] != conversation_id or message["role"] != "assistant":
            raise HTTPException(404, "Message not found")
        if not path or path not in artifacts.linked_paths(message["content"]):
            raise HTTPException(400, "The requested sandbox path is not linked in this message")
        capture_state = message['metadata'].get('file_capture') or {}
        verified_export = file_exports.verified_by_path(capture_state.get('exports', [])).get(path)
        expected = {key: verified_export[key] for key in ('expected_bytes', 'expected_sha256')} if verified_export else {}
        local = db.list_generated_files_through(conversation_id, message_id)
        by_id = {f["id"]: f for f in local}
        metadata_files = message.get("metadata", {}).get("generated_files", [])
        candidates = [by_id[f["id"]] for f in metadata_files if f.get("sandbox_path") == path and f.get("id") in by_id]
        if not candidates:
            candidates = [f for f in local if f.get('message_id') == message_id and f.get("sandbox_path") == path]
        if not candidates and sum(Path(p).name == Path(path).name for p in artifacts.linked_paths(message['content'])) == 1:
            # A filename can identify a retained file when its path is absent.
            candidates = [f for f in local if f.get('message_id') == message_id
                          and not f.get("sandbox_path") and f["original_name"] == Path(path).name]
        if expected:
            candidates = [row for row in candidates if row.get('sha256') == expected['expected_sha256']
                          and row.get('size_bytes') == expected['expected_bytes']]
        chosen = artifacts.choose_local(candidates)
        if chosen:
            if not artifacts.local_file(GENERATED_DIR, chosen, verify=True):
                endpoint = config.endpoints.get(chosen.get('source_endpoint_id'))
                if endpoint is None:
                    raise HTTPException(409, 'The saved file is missing and its source connection is unavailable.')
                try:
                    artifacts.restore_local(endpoint, GENERATED_DIR, chosen, download_generated_file)
                except Exception as exc:
                    raise HTTPException(502, f'The saved copy could not be restored: {exc}')
            record = {**chosen, "sandbox_path": path}
        else:
            endpoint_id = message.get("metadata", {}).get("endpoint_id") or conversation["endpoint_id"]
            endpoint = config.endpoints.get(endpoint_id)
            if endpoint is None:
                raise HTTPException(409, "The Azure connection used by this message is no longer configured")
            try:
                source = artifacts.find_in_history(endpoint, response_ids_for_message(conversation_id, message_id), path,
                    db.list_containers(conversation_id, endpoint.id, before=message['created_at']),
                    saved_sources=db.list_file_sources(conversation_id, endpoint.id, message_id),
                    created_before=message['created_at'], refresh_first=True,
                    load_response=lambda rid: db.get_saved_response(conversation_id, endpoint.id, rid),
                    save_response=lambda raw: db.remember_response(conversation_id, message_id, endpoint.id, raw))
                errors = []
                records = artifacts.retain_sources(endpoint, [{**source, **expected}], GENERATED_DIR, conversation_id,
                    download_generated_file, database=db, owner_id=message_id, errors=errors, refresh=False)
                if not records:
                    if expected:
                        raise FileNotFoundError('The candidate could not be saved as this verified file')
                    raise RuntimeError("Azure located the file but downloading it failed. Try the link again.")
                record = records[0]
            except FileNotFoundError as original_exc:
                # Azure sometimes keeps the file inside the live Code Interpreter
                # filesystem without publishing a cfile/container_file_citation.
                # A user clicking the broken link is explicit permission to make
                # one small recovery response. Run it synchronously against the
                # existing container, never through background polling.
                try:
                    model_id = message.get('metadata', {}).get('model_id') or conversation.get('model_id')
                    _, model = get_endpoint_and_model(endpoint_id, model_id)
                    record = None
                    if _previous_export_blocked(message, path):
                        raise file_exports.FileExportBlocked('Azure blocked delivery of this file.')
                    if verified_export and verified_export.get('response_id'):
                        proof = db.get_saved_response(conversation_id, endpoint.id, verified_export['response_id'])
                        parent_id = message['metadata'].get('response_id')
                        parent = db.get_saved_response(conversation_id, endpoint.id, parent_id) if parent_id else None
                        if proof and file_exports.export_is_blocked(proof):
                            raise file_exports.FileExportBlocked('Azure blocked delivery of this file.')
                        if (parent and parent.get('status') == 'completed' and not file_exports.export_is_blocked(parent)
                                and verified_export['container_id'] in artifacts.references(parent)[0]):
                            try:
                                repair, sources = _repair_missing_sandbox_files(
                                    endpoint, model, verified_export['container_id'], parent_id, [path],
                                    verified={path: verified_export})
                            except Exception as exc:
                                if (isinstance(exc, file_exports.FileExportBlocked)
                                        or error_details(exc).get('code') == 'content_filter'):
                                    raise file_exports.FileExportBlocked('Azure blocked delivery of this file.') from exc
                                if getattr(exc, 'status_code', None) in {401, 403}:
                                    raise
                                repair, sources = {}, []
                            if repair.get('id'):
                                db.remember_response(conversation_id, message_id, endpoint.id, repair)
                                verified_export['publication_response_id'] = repair['id']
                                db.update_file_capture(message_id, {'exports': capture_state['exports']})
                            records = artifacts.retain_sources(endpoint, sources, GENERATED_DIR, conversation_id,
                                download_generated_file, database=db, owner_id=message_id, errors=[], refresh=False)
                            record = next(iter(records), None)
                        if proof and record is None:
                            with file_reads.read_budget(240):
                                record = _retain_verified_export(endpoint, model, verified_export, proof,
                                                                 conversation_id, message_id)
                    if record is None:
                        containers = list(dict.fromkeys(
                            list(capture_state.get('containers') or []) +
                            list(db.list_containers(conversation_id, endpoint.id, before=message['created_at']))
                        ))
                        if not containers:
                            raise original_exc
                        saved = db.get_saved_response(conversation_id, endpoint.id,
                                                       message.get('metadata', {}).get('response_id'))
                        response_containers = artifacts.references(saved or {})[0]
                        # The current response's sandbox takes priority over older containers.
                        container_id = response_containers[-1] if response_containers else containers[0]
                        source, _ = _export_unpublished_sandbox_file(endpoint, model, container_id, path)
                        errors = []
                        records = artifacts.retain_sources(
                            endpoint, [{**source, **expected}], GENERATED_DIR, conversation_id,
                            download_generated_file, database=db, owner_id=message_id,
                            errors=errors, refresh=False
                        )
                        if not records:
                            raise RuntimeError('Azure published the recovery file but the app could not save its bytes.')
                        record = records[0]
                except file_exports.FileExportError as export_exc:
                    if export_exc.pending_export:
                        export = export_exc.pending_export
                        if expected and any(export.get(key) != value for key, value in expected.items()):
                            raise HTTPException(409, 'The new export differs from the original verified file.')
                        try:
                            with file_reads.read_budget(240):
                                record = _retain_verified_export(endpoint, model, export, export_exc.response,
                                                                 conversation_id, message_id)
                        except file_exports.FileExportBlocked as blocked:
                            raise HTTPException(409, str(blocked)) from blocked
                        except Exception as read_exc:
                            logger.warning('Verified file delivery failed: %s', type(read_exc).__name__)
                            record = None
                    else:
                        raise HTTPException(410, str(export_exc))
                    if record is None:
                        now = time.time()
                        state = dict(message.get('metadata', {}).get('file_capture') or {})
                        state.update(status='pending', endpoint_id=endpoint.id,
                                     source_owner_id=message_id, response_id=message['metadata'].get('response_id'),
                                     paths=sorted(artifacts.linked_paths(message['content'])),
                                     containers=list(dict.fromkeys([*state.get('containers', []), container_id])),
                                     exports=[*state.get('exports', []), export_exc.pending_export],
                                     started_at=now, last_progress_at=now, last_saved_at=now)
                        db.update_file_capture(message_id, state)
                        if export_exc.response.get('id'):
                            db.remember_response(conversation_id, message_id, endpoint.id, export_exc.response)
                        start_file_archive(db.get_message(message_id))
                        raise HTTPException(409, 'The export is waiting for a download ID. File saving will retry automatically.')
                except file_exports.FileExportBlocked as blocked:
                    raise HTTPException(409, str(blocked)) from blocked
                except file_exports.VerifiedReadError as read_exc:
                    raise HTTPException(502, str(read_exc)) from read_exc
                except Exception as export_exc:
                    logger.warning('Forced sandbox export failed for %s: %s', path, type(export_exc).__name__)
                    raise HTTPException(410, f'{original_exc} Forced export also failed: {export_exc}')
            except ValueError as exc:
                raise HTTPException(409, str(exc))
            except Exception as exc:
                raise HTTPException(502, str(exc))
        download = generated_file_metadata(conversation_id, record)
        db.attach_recovered_file(conversation_id, message_id, record, download)
        return download


@app.get('/api/conversations/{conversation_id}/messages/{message_id}/files/status')
def message_file_status(conversation_id: str, message_id: str):
    try:
        message = db.get_message(message_id)
    except KeyError:
        raise HTTPException(404, 'Message not found.')
    if message['conversation_id'] != conversation_id or message['role'] != 'assistant':
        raise HTTPException(404, 'Message not found.')
    return {**file_status.snapshot(db, GENERATED_DIR, message),
            'file_capture': public_file_capture(message['metadata'].get('file_capture'))}


def remove_generated_file_bytes(files: list[dict[str, Any]]) -> None:
    parent_directories: set[Path] = set()
    for file_row in files:
        path = GENERATED_DIR / file_row["stored_name"]
        parent_directories.add(path.parent)
        try:
            path.unlink(missing_ok=True)
        except OSError:
            logger.warning("Could not delete retained file %s", file_row["id"])

    for directory in parent_directories:
        try:
            directory.rmdir()
        except OSError:
            pass


def active_generation_snapshot(
    conversation_id: str, *, include_output: bool = True
) -> dict[str, Any] | None:
    with _generation_lock:
        job_id = _active_generation_by_conversation.get(conversation_id)
        job = _generations.get(job_id) if job_id else None
    if job is not None and job.status in ACTIVE_GENERATION_STATUSES:
        return job.snapshot(include_output=include_output)

    row = db.get_active_generation_job(conversation_id)
    if row is None:
        return None
    return {
        "id": row["id"],
        "conversation_id": row["conversation_id"],
        "status": row["status"],
        "status_label": row["status_label"],
        "created_at": row["created_at"],
        "started_at": row["started_at"],
        "completed_at": row["completed_at"],
        "assistant_message_id": row["assistant_message_id"],
        "error": row["error"],
        "last_sequence": 0,
        **(
            {
                "assistant_text": "",
                "reasoning_summary": "",
                "activities": [],
            }
            if include_output
            else {}
        ),
    }


def ensure_conversation_idle(conversation_id: str) -> None:
    if active_generation_snapshot(conversation_id, include_output=False):
        raise HTTPException(
            status_code=409,
            detail="Wait for the active response to finish or stop it first",
        )


async def save_upload(upload: UploadFile) -> tuple[str, str, int, str | None]:
    original_name = sanitize_filename(upload.filename or "upload.bin")
    stored_name = f"{uuid.uuid4()}_{original_name}"
    destination = UPLOAD_DIR / stored_name
    size = 0
    content_type = upload.content_type

    try:
        with destination.open("wb") as output:
            while chunk := await upload.read(1024 * 1024):
                size += len(chunk)
                if size > MAX_UPLOAD_BYTES:
                    raise HTTPException(
                        status_code=413,
                        detail=(
                            f"{original_name} exceeds the "
                            f"{MAX_UPLOAD_BYTES // (1024 * 1024)} MB limit"
                        ),
                    )
                output.write(chunk)
    except Exception:
        destination.unlink(missing_ok=True)
        raise
    finally:
        await upload.close()

    return original_name, stored_name, size, content_type


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/catalog")
def catalog() -> dict[str, Any]:
    endpoint = config.endpoints[config.default_endpoint]
    models = [
        {
            "id": model.id,
            "label": model.label,
            "reasoning_efforts": model.reasoning_efforts,
            "default_reasoning_effort": model.default_reasoning_effort,
            "verbosity_options": model.verbosity_options,
            "default_verbosity": model.default_verbosity,
            "supports_code_interpreter": model.supports_code_interpreter,
            "default_code_interpreter": model.default_code_interpreter,
            "supports_web_search": model.supports_web_search,
            "default_web_search": model.default_web_search,
            "default_research_depth": model.default_research_depth,
            "default_max_output_tokens": model.default_max_output_tokens,
        }
        for model in endpoint.models.values()
    ]
    return {
        "title": config.title,
        "default_model": config.default_model,
        "models": models,
    }


# ---------------------------------------------------------------------------
# Projects
# ---------------------------------------------------------------------------


@app.get("/api/projects")
def list_projects() -> list[dict[str, Any]]:
    return db.list_projects()


@app.post("/api/projects")
def create_project(payload: ProjectCreate) -> dict[str, Any]:
    endpoint, model = get_endpoint_and_model(None, payload.default_model_id)
    return db.create_project(
        name=payload.name.strip(),
        instructions=payload.instructions.strip(),
        default_endpoint_id=endpoint.id,
        default_model_id=model.id,
    )


@app.get("/api/projects/{project_id}")
def get_project(project_id: str) -> dict[str, Any]:
    try:
        project = db.get_project(project_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Project not found")
    return {
        **project,
        "files": db.list_project_files(project_id),
    }


@app.patch("/api/projects/{project_id}")
def update_project(
    project_id: str, payload: ProjectUpdate
) -> dict[str, Any]:
    try:
        current = db.get_project(project_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Project not found")

    endpoint, model = get_endpoint_and_model(
        None, payload.default_model_id or current["default_model_id"]
    )

    updates = payload.model_dump(
        exclude_unset=True,
        exclude={"endpoint_id", "default_endpoint_id"},
    )
    updates["default_endpoint_id"] = endpoint.id
    updates["default_model_id"] = model.id
    if "name" in updates:
        updates["name"] = updates["name"].strip()
    if "instructions" in updates:
        updates["instructions"] = updates["instructions"].strip()
    db.update_project(project_id, **updates)
    return {
        **db.get_project(project_id),
        "files": db.list_project_files(project_id),
    }


@app.delete("/api/projects/{project_id}")
def delete_project(project_id: str) -> dict[str, Any]:
    try:
        files = db.list_project_files(project_id)
        db.delete_project(project_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Project not found")

    for file_row in files:
        try:
            (UPLOAD_DIR / file_row["stored_name"]).unlink(missing_ok=True)
        except OSError:
            logger.warning("Could not delete project file %s", file_row["id"])

    return {
        "deleted": True,
        "chats_preserved_as_general": True,
    }


@app.post("/api/projects/{project_id}/files")
async def upload_project_files(
    project_id: str,
    files: list[UploadFile] = File(...),
) -> list[dict[str, Any]]:
    try:
        db.get_project(project_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Project not found")

    created = []
    for upload in files:
        original_name, stored_name, size, content_type = await save_upload(upload)
        created.append(
            db.create_project_file(
                project_id=project_id,
                original_name=original_name,
                stored_name=stored_name,
                content_type=content_type,
                size_bytes=size,
                is_active=True,
            )
        )
    return created


@app.patch("/api/projects/{project_id}/files/{file_id}")
def update_project_file(
    project_id: str,
    file_id: str,
    payload: ProjectFileUpdate,
) -> dict[str, Any]:
    try:
        file_row = db.get_project_file(file_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Project file not found")
    if file_row["project_id"] != project_id:
        raise HTTPException(status_code=404, detail="Project file not found")
    return db.update_project_file(file_id, is_active=payload.is_active)


@app.delete("/api/projects/{project_id}/files/{file_id}")
def delete_project_file(project_id: str, file_id: str) -> dict[str, bool]:
    try:
        file_row = db.get_project_file(file_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Project file not found")
    if file_row["project_id"] != project_id:
        raise HTTPException(status_code=404, detail="Project file not found")

    deleted = db.delete_project_file(file_id)
    try:
        (UPLOAD_DIR / deleted["stored_name"]).unlink(missing_ok=True)
    except OSError:
        logger.warning("Could not delete project file %s", file_id)
    return {"deleted": True}


@app.get("/api/projects/{project_id}/files/{file_id}/download")
def download_project_file(project_id: str, file_id: str) -> FileResponse:
    try:
        file_row = db.get_project_file(file_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Project file not found")
    if file_row["project_id"] != project_id:
        raise HTTPException(status_code=404, detail="Project file not found")

    path = UPLOAD_DIR / file_row["stored_name"]
    if not path.exists():
        raise HTTPException(status_code=404, detail="Local file is missing")
    return FileResponse(path, filename=file_row["original_name"])


# ---------------------------------------------------------------------------
# Conversations and message history
# ---------------------------------------------------------------------------


@app.get("/api/conversations")
def list_conversations() -> list[dict[str, Any]]:
    return db.list_conversations()


@app.post("/api/conversations")
def create_conversation(payload: ConversationCreate) -> dict[str, Any]:
    project = None
    if payload.project_id:
        try:
            project = db.get_project(payload.project_id)
        except KeyError:
            raise HTTPException(status_code=404, detail="Project not found")

    model_id = (
        payload.model_id
        or (project["default_model_id"] if project else None)
        or config.default_model
    )
    endpoint, model = get_endpoint_and_model(None, model_id)

    return db.create_conversation(
        endpoint.id,
        model.id,
        project_id=payload.project_id,
    )


@app.get("/api/conversations/{conversation_id}")
def get_conversation(conversation_id: str) -> dict[str, Any]:
    try:
        conversation = db.get_conversation(conversation_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Conversation not found")

    project = None
    if conversation.get("project_id"):
        try:
            project = db.get_project(conversation["project_id"])
        except KeyError:
            project = None

    messages = db.list_messages(conversation_id)
    for message in messages:
        metadata = message['metadata']
        if message['role'] != 'assistant' or metadata.get('file_capture'):
            continue
        paths = artifacts.linked_paths(message['content'])
        if not (paths - {f.get('sandbox_path') for f in metadata.get('generated_files', [])}
                or metadata.get('workspace_sources')):
            continue
        endpoint = config.endpoints.get(metadata.get('endpoint_id') or conversation['endpoint_id'])
        if endpoint is None:
            continue
        rid = metadata.get('response_id')
        response = db.get_saved_response(conversation_id, endpoint.id, rid) if rid else None
        plan = file_capture_plan(conversation_id, message['id'], endpoint,
            response or {'id': rid}, message['content'], metadata.get('generated_files', []), [])
        if plan:
            metadata['file_capture'] = db.update_file_capture(message['id'], plan)
            start_file_archive(message)
    return {
        **conversation,
        "messages": messages,
        "attachments": db.list_attachments(conversation_id),
        "generation": active_generation_snapshot(conversation_id),
        "project": project,
        "project_files": (
            db.list_project_files(conversation["project_id"])
            if conversation.get("project_id")
            else []
        ),
    }


@app.post("/api/conversations/{conversation_id}/read")
def mark_conversation_read(conversation_id: str) -> dict[str, bool]:
    try:
        db.mark_conversation_read(conversation_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Conversation not found")
    return {"read": True}


@app.patch("/api/conversations/{conversation_id}")
def update_conversation(
    conversation_id: str, payload: ConversationUpdate
) -> dict[str, Any]:
    try:
        db.get_conversation(conversation_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Conversation not found")

    updates = payload.model_dump(exclude_unset=True)
    if "title" in updates and updates["title"] is not None:
        updates["title"] = updates["title"].strip()
    if updates.get("project_id"):
        try:
            db.get_project(updates["project_id"])
        except KeyError:
            raise HTTPException(status_code=404, detail="Project not found")

    db.update_conversation(conversation_id, **updates)
    return db.get_conversation(conversation_id)


@app.delete("/api/conversations/{conversation_id}")
def delete_conversation(conversation_id: str) -> dict[str, bool]:
    ensure_conversation_idle(conversation_id)
    try:
        attachments = db.list_attachments(conversation_id)
        generated_files = db.list_generated_files(conversation_id)
        db.delete_conversation(conversation_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Conversation not found")

    for attachment in attachments:
        try:
            (UPLOAD_DIR / attachment["stored_name"]).unlink(missing_ok=True)
        except OSError:
            logger.warning("Could not delete local attachment %s", attachment["id"])
    remove_generated_file_bytes(generated_files)
    return {"deleted": True}


@app.post("/api/conversations/{conversation_id}/branch/{message_id}")
def branch_conversation(
    conversation_id: str, message_id: str
) -> dict[str, Any]:
    ensure_conversation_idle(conversation_id)
    try:
        source = db.get_conversation(conversation_id)
        source_messages = db.list_messages_through(conversation_id, message_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Conversation or message not found")

    branch = db.create_conversation(
        source["endpoint_id"],
        source["model_id"],
        title=f"{source['title']} (branch)",
        project_id=source.get("project_id"),
    )

    attachment_map: dict[str, str] = {}
    referenced_ids = {
        attachment_id
        for message in source_messages
        for attachment_id in message.get("metadata", {}).get("attachment_ids", [])
    }

    for attachment_id in referenced_ids:
        try:
            attachment = db.get_attachment(attachment_id)
        except KeyError:
            continue
        source_path = UPLOAD_DIR / attachment["stored_name"]
        copied_stored_name = f"{uuid.uuid4()}_{attachment['original_name']}"
        destination = UPLOAD_DIR / copied_stored_name
        if not source_path.exists():
            logger.warning(
                "Could not copy missing attachment %s while branching",
                attachment_id,
            )
            continue

        shutil.copy2(source_path, destination)
        copied = db.create_attachment(
            conversation_id=branch["id"],
            original_name=attachment["original_name"],
            stored_name=copied_stored_name,
            content_type=attachment["content_type"],
            size_bytes=attachment["size_bytes"],
            provider_files=attachment["provider_files"],
        )
        attachment_map[attachment_id] = copied["id"]

    copied_downloads = {}
    for message in source_messages:
        metadata = dict(message.get("metadata", {}))
        if "attachment_ids" in metadata:
            metadata["attachment_ids"] = [
                attachment_map[item]
                for item in metadata["attachment_ids"]
                if item in attachment_map
            ]
        copied_generated_files: list[dict[str, Any]] = []
        copied_paths: list[Path] = []
        source_downloads = {
            item["id"]: item for item in metadata.pop("generated_files", [])
            if "id" in item
        }

        for source_file in db.list_message_generated_files(message["id"]):
            source_path = GENERATED_DIR / source_file["stored_name"]
            copied_id = str(uuid.uuid4())
            original_name = sanitize_filename(source_file["original_name"])
            copied_stored_name = str(
                Path(branch["id"]) / f"{copied_id}{Path(original_name).suffix[:16]}"
            )
            destination = GENERATED_DIR / copied_stored_name
            destination.parent.mkdir(parents=True, exist_ok=True)
            if artifacts.local_file(GENERATED_DIR, source_file, verify=True):
                shutil.copy2(source_path, destination)
                copied_paths.append(destination)
            copied_downloads[source_file["id"]] = {**source_file, "id": copied_id, "stored_name": copied_stored_name}
            copied_generated_files.append(
                {
                    **source_file,
                    "sandbox_path": source_file.get("sandbox_path") or source_downloads.get(source_file["id"], {}).get("sandbox_path"),
                    "id": copied_id,
                    "stored_name": copied_stored_name,
                    "created_at": source_file["created_at"],
                }
            )

        references = {} if source_downloads else {row['id']: row for row in current_versions(copied_generated_files)}
        kinds = {}
        for source_id in source_downloads:
            if source_id in copied_downloads:
                row = copied_downloads[source_id]
                references[row["id"]] = row
                kinds[row['id']] = source_downloads[source_id].get('kind', 'output')
        if references:
            metadata["generated_files"] = [{**generated_file_metadata(branch["id"], row),
                'kind': kinds.get(row['id'], 'workspace')} for row in references.values()]
        if metadata.get('workspace_sources'):
            metadata['workspace_sources'] = [{**item,
                'url': f"/api/conversations/{branch['id']}/file-sources/{item['id']}/download"}
                for item in metadata['workspace_sources']]

        try:
            copied_message = db.add_message(
                branch["id"],
                message["role"],
                message["content"],
                metadata,
                created_at=message["created_at"],
                generated_files=copied_generated_files,
            )
            db.copy_file_recovery(message['id'], branch['id'], copied_message['id'])
        except Exception:
            for copied_path in copied_paths:
                copied_path.unlink(missing_ok=True)
            raise

    last_message = source_messages[-1] if source_messages else None
    if last_message and last_message["role"] == "assistant":
        response_id = last_message.get("metadata", {}).get("response_id")
        endpoint_id = last_message.get("metadata", {}).get("endpoint_id")
        model_id = last_message.get("metadata", {}).get("model_id")
        if response_id and endpoint_id and model_id:
            db.update_conversation(
                branch["id"],
                previous_response_id=response_id,
                previous_endpoint_id=endpoint_id,
                previous_model_id=model_id,
            )

    return get_conversation(branch["id"])


@app.delete("/api/conversations/{conversation_id}/messages/{message_id}")
def delete_messages_from(
    conversation_id: str, message_id: str
) -> dict[str, Any]:
    ensure_conversation_idle(conversation_id)
    try:
        generated_files = db.list_generated_files_from_message(
            conversation_id, message_id
        )
        deleted_count = db.truncate_messages_from(conversation_id, message_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Message not found")
    remove_generated_file_bytes(generated_files)
    return {
        "deleted_count": deleted_count,
        "conversation": get_conversation(conversation_id),
    }


@app.post("/api/conversations/{conversation_id}/messages/partial")
def save_partial_message(
    conversation_id: str,
    payload: PartialAssistantCreate,
) -> dict[str, Any]:
    try:
        db.get_conversation(conversation_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Conversation not found")

    db.clear_response_link(conversation_id)
    if not payload.content.strip():
        return {"saved": False}

    message = db.add_message(
        conversation_id,
        "assistant",
        payload.content,
        {
            "endpoint_id": config.default_endpoint,
            "model_id": payload.model_id or config.default_model,
            "use_web_search": payload.use_web_search,
            "research_depth": payload.research_depth,
            "reasoning_summary": payload.reasoning_summary,
            "activities": payload.activities,
            "duration_seconds": payload.duration_seconds,
            "stopped": True,
        },
    )
    return {"saved": True, "assistant_message": message}


@app.post("/api/conversations/{conversation_id}/attachments")
async def create_attachments(
    conversation_id: str,
    files: list[UploadFile] = File(...),
) -> list[dict[str, Any]]:
    try:
        db.get_conversation(conversation_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Conversation not found")

    created = []
    for upload in files:
        original_name, stored_name, size, content_type = await save_upload(upload)
        created.append(
            db.create_attachment(
                conversation_id=conversation_id,
                original_name=original_name,
                stored_name=stored_name,
                content_type=content_type,
                size_bytes=size,
            )
        )
    return created


# ---------------------------------------------------------------------------
# Model requests
# ---------------------------------------------------------------------------


def _finish_cancelled_generation(
    *,
    job: GenerationJob,
    endpoint: EndpointConfig,
    model: ModelConfig,
    payload: MessageCreate,
    assistant_text: str,
    reasoning_summary: str,
    activities: list[str],
    started_monotonic: float,
) -> None:
    duration_seconds = round(time.monotonic() - started_monotonic, 1)
    assistant_message = None
    linked = artifacts.linked_paths(assistant_text)
    records = [row for row in db.list_message_generated_files(job.user_message["id"])
               if row.get('sandbox_path') in linked]
    pending = pending_file_sources(job.conversation_id, job.user_message['id'], paths=linked)
    assistant_message = db.add_message(
            job.conversation_id,
            "assistant",
            assistant_text or "Generation stopped. Saved work is available below.",
            {
                "endpoint_id": endpoint.id,
                "model_id": model.id,
                "reasoning_summary": reasoning_summary,
                "activities": activities,
                "duration_seconds": duration_seconds,
                "web_search_enabled": payload.use_web_search,
                "research_depth": payload.research_depth,
                "stopped": True,
                'workspace_sources': pending,
                'file_capture': file_capture_plan(job.conversation_id, job.user_message['id'],
                    endpoint, None, assistant_text, [], []),
                "generated_files": [{**generated_file_metadata(job.conversation_id, f), 'kind': 'workspace'} for f in records],
                "diagnostics_url": f"/api/generations/{job.id}/diagnostics",
            },
            generated_files=records,
            message_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"foundry-chat/{job.id}")),
    )
    start_file_archive(assistant_message)

    db.clear_response_link(job.conversation_id)
    completed_at = time.time()
    db.update_generation_job(
        job.id,
        assistant_message_id=(
            assistant_message["id"] if assistant_message is not None else None
        ),
        status="cancelled",
        status_label="Stopped",
        completed_at=completed_at,
    )
    job.publish(
        {
            "type": "cancelled",
            "assistant_message": assistant_message,
            "duration_seconds": duration_seconds,
            "completed_at": completed_at,
        }
    )


def _run_generation_job(
    *,
    job: GenerationJob,
    conversation: dict[str, Any],
    payload: MessageCreate,
    endpoint: EndpointConfig,
    model: ModelConfig,
    attachments: list[dict[str, Any]],
    project_files: list[dict[str, Any]],
    retained_generated_files: list[dict[str, Any]],
    resume_state: dict[str, Any] | None = None,
) -> None:
    started_monotonic = time.monotonic()
    started_at = time.time()
    reasoning_summary = job.reasoning_summary
    assistant_text = job.assistant_text
    activities: list[str] = list(job.activities)
    final_response: Any | None = None
    completed_output_items: list[dict[str, Any]] = []
    polled_item_ids = set()
    link_scan_tail = ""
    provider_stream: Any | None = None
    stream_failure: dict[str, Any] | None = None
    diagnostics: dict[str, Any] = {
        "generation_id": job.id,
        "started_at": started_at,
        "endpoint_id": endpoint.id,
        "model_id": model.id,
        "deployment": model.deployment,
        "reasoning_effort": payload.reasoning_effort,
        "verbosity": payload.verbosity,
        "max_output_tokens": payload.max_output_tokens,
        "code_interpreter": payload.use_code_interpreter,
        "web_search": payload.use_web_search,
        "phase": "preparing_files", "response_create_started": False,
        "file_transfers": [],
    }
    if resume_state:
        diagnostics.update(resume_state.get("diagnostics", {}))
        started_at = diagnostics.get("started_at", started_at)
        started_monotonic -= max(0, time.time() - started_at)
    explicit_container_id = diagnostics.get("code_interpreter_container_id") if resume_state else None
    file_baseline_ids = list(diagnostics.get("file_export_preflight", {}).get("baseline_file_ids", [])) if resume_state else []
    file_errors = []
    live_file_versions = {}
    archive_member_counts: list[tuple[str, int]] = []

    def capture_live_files(item):
        retained = capture_code_files(
            endpoint, item, job.conversation_id, job.user_message['id'], file_errors,
            cancelled=lambda: job.cancel_event.is_set() or _shutting_down.is_set(),
            on_progress=(lambda current, total: job.publish({'type': 'status',
                'label': f'Saving generated files ({current} of {total})'})) if item.get('capture_final') else None
        )
        for row in retained or []:
            try:
                metadata = generated_file_metadata(job.conversation_id, row)
                key = metadata.get('id') or metadata.get('url')
                version = (metadata.get('sandbox_path'), metadata.get('filename'),
                           metadata.get('size_bytes'), metadata.get('url'))
                if live_file_versions.get(key) == version:
                    continue
                live_file_versions[key] = version
                job.publish({'type': 'file_available', 'file': metadata})
            except Exception:
                logger.warning("Could not publish live generated file for generation %s",
                               job.id, exc_info=True)
        return retained

    def touch_container(container_id):
        if job.cancel_event.is_set() or _shutting_down.is_set():
            return
        current = getattr(provider_stream, 'current_container_id', None)
        active_id = current() if callable(current) else explicit_container_id
        if active_id and container_id != active_id:
            return
        try:
            with make_client(endpoint).with_options(timeout=15.0, max_retries=0) as client:
                container = client.containers.retrieve(container_id=container_id)
            save_diagnostics({'container_keepalive': {
                'container_id': container_id, 'at': time.time(),
                'status': str(field(container, 'status', 'active')),
            }})
        except Exception as exc:
            # A transient metadata failure must not disrupt inference or erase
            # files already captured. The next heartbeat can retry the GET.
            save_diagnostics({'container_keepalive': {
                'container_id': container_id, 'at': time.time(),
                'status': 'failed', **error_details(exc),
            }})

    capture = LiveFileCapture(capture_live_files, heartbeat=ContainerKeepalive(touch_container))
    diagnostics_lock = threading.RLock()

    def save_diagnostics(update: dict[str, Any]) -> None:
        with diagnostics_lock:
            diagnostics.update(update)
            diagnostics["elapsed_seconds"] = round(time.monotonic() - started_monotonic, 1)
            try:
                db.update_generation_job(job.id, diagnostics=diagnostics)
            except Exception:
                logger.warning("Could not save diagnostics for generation %s", job.id, exc_info=True)

    diagnostics_url = f"/api/generations/{job.id}/diagnostics"

    def final_files(snapshot):
        status = field(snapshot, 'status')
        began = time.time()
        terminal = status in {'completed', 'failed', 'cancelled', 'incomplete'}
        update = {'phase': 'saving_files', 'file_finalization_started_at': began}
        if terminal:
            update.update(provider_terminal_at=diagnostics.get('provider_terminal_at') or began,
                          terminal_response=response_details(snapshot))
        save_diagnostics(update)
        label = 'Azure response failed; saving available files' if status == 'failed' else 'Saving response and files'
        job.publish({'type': 'status', 'label': label})
        # Stop the periodic sweep before finalizing ownership. It must never
        # continue writing to the user message after the assistant is saved.
        capture.close(finish=False)
        raw = dict(artifacts.raw(snapshot)) if snapshot is not None else {}
        raw['output'] = completed_output_items + raw.get('output', [])

        # Azure background streaming can finish before the terminal SSE object
        # contains the final container_file_citation annotation. The stream loop
        # checkpoints separate annotation events synchronously, and a completed
        # response can also be GET-retrieved without creating new model work.
        # Merge both sources before trying to retain files so a real cfile ID is
        # never lost merely because it arrived outside the terminal event.
        response_id = field(snapshot, 'id')
        refresh_diag = None
        if (status == 'completed' and response_id
                and (explicit_container_id or artifacts.references(raw)[0])):
            try:
                with make_client(endpoint).with_options(timeout=file_reads.timeout(15.0), max_retries=0) as client:
                    refreshed = artifacts.raw(client.responses.retrieve(response_id))
                if refreshed:
                    db.remember_response(job.conversation_id, job.user_message['id'], endpoint.id, refreshed)
                    refresh_diag = {'status': 'passed',
                                    'item_count': len(refreshed.get('output', [])),
                                    'citation_count': len(artifacts.references(refreshed)[1])}
            except Exception as exc:
                # The saved stream checkpoints below are still authoritative and
                # file archiving can retry GETs later. A metadata refresh failure
                # must never turn a completed answer into a failed generation.
                refresh_diag = {'status': 'failed', 'error': type(exc).__name__}
            save_diagnostics({'file_metadata_refresh': refresh_diag})

        if response_id:
            saved = db.get_saved_response(job.conversation_id, endpoint.id, response_id)
            if saved:
                raw['output'] = list(saved.get('output', [])) + raw.get('output', [])
                for key in ('previous_response_id', 'model', 'usage'):
                    if raw.get(key) is None and saved.get(key) is not None:
                        raw[key] = saved[key]
        # Every provider-terminal response gets one authoritative capture pass.
        # In particular, a failed long-running Azure response can still leave a
        # live Code Interpreter container containing checkpoints. Waiting until
        # a later click risks crossing the container idle-expiry window.
        raw['capture_final'] = terminal
        salvage_status = status in {'completed', 'failed', 'incomplete'}
        records, downloads = [], []
        with file_reads.read_budget(20, cancelled=lambda: job.cancel_event.is_set() or _shutting_down.is_set()):
            capture_code_files(endpoint, raw, job.conversation_id, job.user_message['id'], file_errors)
            records, downloads = persist_generated_files(endpoint, raw, job.conversation_id,
                owner_id=job.user_message['id'], errors=file_errors, refresh=False)

        # If Azure left a linked file in the live sandbox but never published a
        # cfile/container_file_citation, do one small synchronous sidecar export.
        # The main generation remains durable/background; only this file handoff
        # uses the normal non-background Responses path.
        visible_paths = artifacts.linked_paths(job.assistant_text)
        linked_paths = artifacts.references(raw)[2] | visible_paths
        resolved_paths = {row.get('sandbox_path') for row in records if row.get('sandbox_path')}
        unresolved_paths = sorted(linked_paths - resolved_paths)
        containers = artifacts.references(raw)[0]
        if explicit_container_id and explicit_container_id not in containers:
            containers.insert(0, explicit_container_id)
        export_attempts = []
        verified_exports = {}

        # A missing citation can still correspond to a provider-renamed cfile.
        # Because preflight created the container before the expensive response,
        # baseline IDs let us inspect only files created by this response. Limit
        # the rescue set to root-level assistant files with the requested suffix,
        # so we never repeat the old behavior of archiving an entire workspace.
        if salvage_status and unresolved_paths and containers and file_baseline_ids:
            extensions = {Path(path).suffix for path in unresolved_paths}
            candidates, candidate_errors = _recent_root_output_candidates(
                endpoint, containers[-1], file_baseline_ids, started_at, extensions
            )
            candidate_diag = [{
                'file_id': row.get('file_id'), 'path': row.get('sandbox_path'),
                'bytes': row.get('expected_bytes'), 'created_at': row.get('created_at')
            } for row in candidates]
            if candidate_diag or candidate_errors:
                save_diagnostics({
                    'file_delta_candidates': candidate_diag,
                    'file_delta_candidate_errors': [type(exc).__name__ for exc in candidate_errors],
                })

            remaining = list(unresolved_paths)
            used = set()
            # First map explicit Azure renames such as assistant-<id>-report.zip.
            for path in list(remaining):
                logical = Path(path).name
                suffix_matches = [row for row in candidates
                                  if Path(row.get('sandbox_path') or '').name.endswith('-' + logical)]
                if len(suffix_matches) == 1:
                    source = dict(suffix_matches[0])
                    used.add(source['file_id'])
                    source['sandbox_path'] = path
                    source['filename'] = logical
                    rescued = artifacts.retain_sources(
                        endpoint, [source], GENERATED_DIR, job.conversation_id,
                        download_generated_file, database=db, owner_id=job.user_message['id'],
                        errors=file_errors, refresh=False
                    )
                    records.extend(rescued)
                    downloads.extend(generated_file_metadata(job.conversation_id, row) for row in rescued)
                    if rescued:
                        remaining.remove(path)

            # Ambiguous new root files are still worth preserving locally under
            # their provider names. They are surfaced as recovery candidates but
            # are never falsely relabeled as the requested logical file.
            ambiguous = [row for row in candidates if row.get('file_id') not in used]
            if remaining and 1 < len(ambiguous) <= 8:
                saved_candidates = artifacts.retain_sources(
                    endpoint, ambiguous, GENERATED_DIR, job.conversation_id,
                    download_generated_file, database=db, owner_id=job.user_message['id'],
                    errors=file_errors, refresh=False
                )
                records.extend(saved_candidates)
                for row in saved_candidates:
                    meta = generated_file_metadata(job.conversation_id, row)
                    meta['kind'] = 'recovery_candidate'
                    downloads.append(meta)

            unresolved_paths = remaining

        # A failed/incomplete provider response is exactly when this fallback is
        # most valuable. Run it synchronously during terminal finalization while
        # the container is still warm, rather than deferring the attempt until a
        # user clicks the link after the container may have expired.
        if salvage_status and unresolved_paths and containers:
            with file_reads.read_budget(210, cancelled=lambda: job.cancel_event.is_set() or _shutting_down.is_set()):
                for path in list(unresolved_paths):
                    if file_reads.stopped():
                        break
                    attempt = {'path': path, 'container_id': containers[-1]}
                    try:
                        source, export_response = _export_unpublished_sandbox_file(
                            endpoint, model, containers[-1], path
                        )
                        db.remember_file_sources(
                            job.conversation_id, job.user_message['id'], endpoint.id, [source]
                        )
                        exported = artifacts.retain_sources(
                            endpoint, [source], GENERATED_DIR, job.conversation_id,
                            download_generated_file, database=db, owner_id=job.user_message['id'],
                            errors=file_errors, refresh=False
                        )
                        if not exported:
                            raise RuntimeError('The exported provider file could not be saved locally.')
                        records.extend(exported)
                        downloads.extend(generated_file_metadata(job.conversation_id, row) for row in exported)
                        attempt.update(status='saved', response_id=field(export_response, 'id'),
                                       file_id=source.get('file_id'),
                                       response=response_details(export_response))
                        unresolved_paths.remove(path)
                    except Exception as exc:
                        attempt.update(status='failed', **error_details(exc),
                                       **getattr(exc, 'details', {}))
                        error = {'filename': path, 'operation': 'forced non-background export',
                                 'error': str(exc)}
                        pending_export = getattr(exc, 'pending_export', None)
                        if pending_export:
                            error['pending_export'] = pending_export
                            export_raw = getattr(exc, 'response', {})
                            if export_raw.get('id'):
                                db.remember_response(job.conversation_id, job.user_message['id'],
                                                     endpoint.id, export_raw)
                            if isinstance(exc, file_exports.FileExportError) and (
                                    path in visible_paths or (status == 'completed' and not file_exports.export_is_blocked(raw))):
                                verified_exports[path] = exc
                        file_errors.append(error)
                    export_attempts.append(attempt)
        # Ask the original response to attach every unresolved file through the
        # native file API before falling back to small, verified byte transfers.
        blocked_paths = {attempt['path'] for attempt in export_attempts
                         if attempt.get('reason') == 'export_blocked' or attempt.get('code') == 'content_filter'}
        repair_paths = [path for path in unresolved_paths if path not in blocked_paths]
        if (status == 'completed' and not file_exports.export_is_blocked(raw) and repair_paths and containers
                and field(snapshot, 'id')):
            repair_attempt = {
                'status': 'started',
                'container_id': containers[-1],
                'requested_count': len(repair_paths),
                'paths': list(repair_paths),
            }
            job.publish({'type': 'status', 'label': 'Repairing missing downloadable files'})
            try:
                with file_reads.read_budget(330, cancelled=lambda: job.cancel_event.is_set() or _shutting_down.is_set()):
                    repair_raw, repair_sources = _repair_missing_sandbox_files(
                        endpoint, model, containers[-1], field(snapshot, 'id'), repair_paths,
                        verified=file_exports.verified_by_path(e.pending_export for e in verified_exports.values())
                    )
                repair_response_id = field(repair_raw, 'id')
                if repair_response_id:
                    db.remember_response(job.conversation_id, job.user_message['id'], endpoint.id, repair_raw)
                    for path in repair_paths:
                        if path in verified_exports:
                            verified_exports[path].pending_export['publication_response_id'] = repair_response_id
                db.remember_containers(job.conversation_id, endpoint.id, artifacts.references(repair_raw)[0])
                with file_reads.read_budget(None, cancelled=lambda: job.cancel_event.is_set() or _shutting_down.is_set()):
                    repaired = artifacts.retain_sources(
                        endpoint, repair_sources, GENERATED_DIR, job.conversation_id,
                        download_generated_file, database=db, owner_id=job.user_message['id'],
                        errors=file_errors, refresh=False
                    )
                    records.extend(repaired)
                    for row in repaired:
                        metadata = generated_file_metadata(job.conversation_id, row)
                        downloads.append(metadata)
                        job.publish({'type': 'file_available', 'file': metadata})
                repaired_paths = {row.get('sandbox_path') for row in repaired if row.get('sandbox_path')}
                unresolved_paths = [path for path in unresolved_paths if path not in repaired_paths]
                repair_attempt.update(
                    status='saved' if not unresolved_paths else 'partial',
                    response_id=repair_response_id,
                    response=response_details(repair_raw),
                    saved_count=len(repaired_paths),
                    unresolved_count=len(unresolved_paths),
                )
            except Exception as exc:
                # This is an internal recovery attempt. The ordinary export and
                # archive paths below remain authoritative for user-visible file
                # errors, so a failed repair must not create a false warning when
                # a later fallback saves the file successfully.
                if isinstance(exc, file_exports.FileExportBlocked) or error_details(exc).get('code') == 'content_filter':
                    blocked_paths.update(repair_paths)
                    repair_attempt['blocked'] = True
                repair_attempt.update(status='failed', error=type(exc).__name__, message=str(exc))
            save_diagnostics({'file_delivery_repair': repair_attempt})

        if verified_exports:
            # A visible checkpoint may be ready even if analysis later stops.
            # Use only completed file-only exports with their own exact proof.
            for attempt in sorted(export_attempts, key=lambda row: (row.get('pending_export') or {}).get('expected_bytes', 0)):
                path = attempt['path']
                export_error = verified_exports.get(path)
                if path not in unresolved_paths:
                    attempt['status'] = 'saved'
                    continue
                if export_error is None or path in blocked_paths:
                    continue
                if export_error.pending_export.get('expected_bytes', 0) > file_exports.MAX_INLINE_EXPORT_BYTES:
                    attempt['verified_read'] = {'status': 'skipped', 'reason': 'export_limit',
                                                'limit_bytes': file_exports.MAX_INLINE_EXPORT_BYTES}
                    continue
                if job.cancel_event.is_set() or _shutting_down.is_set():
                    break
                try:
                    with file_reads.read_budget(240, cancelled=lambda: job.cancel_event.is_set() or _shutting_down.is_set()):
                        record = _retain_verified_export(endpoint, model, export_error.pending_export,
                                                         export_error.response, job.conversation_id, job.user_message['id'])
                except Exception as exc:
                    attempt['verified_read'] = {'status': 'failed', **{
                        key: value for key, value in error_details(exc).items()
                        if key in {'type', 'http_status', 'request_id', 'apim-request-id'}
                    }}
                    if isinstance(exc, file_exports.VerifiedReadError):
                        attempt['verified_read']['reason'] = exc.reason
                    continue
                if record is None:
                    continue
                records.append(record)
                metadata = generated_file_metadata(job.conversation_id, record)
                downloads.append(metadata)
                job.publish({'type': 'file_available', 'file': metadata})
                unresolved_paths.remove(path)
                attempt['verified_read'] = {'status': 'saved', 'size_bytes': record['size_bytes']}
                attempt['status'] = 'saved'
        if export_attempts:
            save_diagnostics({'file_export_recovery': export_attempts})

        inputs = InputFileIndex([UPLOAD_DIR / row['stored_name'] for row in attachments + project_files])
        records, downloads = finish_file_capture(job, records, downloads, file_errors,
                                                input_index=inputs, linked=linked_paths)
        requested = linked_paths
        available_ids = {row['id'] for row in records if artifacts.local_file(GENERATED_DIR, row)}
        # Reused local files may belong to an earlier message and therefore
        # correctly be absent from the records being assigned to this message.
        for row in db.list_generated_files(job.conversation_id):
            if any(item['id'] == row['id'] for item in downloads) and artifacts.local_file(GENERATED_DIR, row):
                available_ids.add(row['id'])
        available = {row.get('sandbox_path') for row in downloads if row['id'] in available_ids}
        missing = sorted(requested - available)
        save_diagnostics({'file_finalization_seconds': round(time.time() - began, 1),
                          'saved_file_count': len(available_ids),
                          'file_delivery': {
                              'status': 'partial' if missing and available else 'unavailable' if missing else 'saved',
                              'requested_count': len(requested),
                              'saved_requested_count': len(requested - set(missing)),
                              'missing_paths': missing,
                          }})
        return records, downloads

    def upload_progress(update):
        rows = diagnostics.setdefault("file_transfers", [])
        rows.append({"at": time.time(), **update})
        phase = {"stage_file": "staging_files", "assemble_file": "assembling_files"}.get(
            update.get("operation"), "preparing_files")
        save_diagnostics({"phase": phase, "file_transfers": rows[-200:],
                          "active_transfer": update})
        if phase in {"staging_files", "assembling_files"} and update["status"] in {"mounting", "assembling", "retrying"}:
            action = {"staging_files": "Staging file", "assembling_files": "Reassembling file"}[phase]
            if update["status"] == "retrying":
                action = "Retrying assembly for file"
            job.publish({"type": "status", "label": f"{action} {update['file_index']} of {update['file_count']}"})
        elif update.get("parts"):
            label = f"Uploading files: part {update['part']} of {update['parts']}"
            if update.get("status") == "retrying":
                label = "Retrying file transfer"
            elif update.get("status") == "cached":
                label = f"Reusing uploaded part {update['part']} of {update['parts']}"
            job.publish({"type": "status", "label": label})

    def activity(label: str) -> None:
        if label in activities:
            return
        activities.append(label)
        job.publish({"type": "activity", "label": label})

    try:
        save_diagnostics({"app_status": "running"})
        previous = conversation.get('previous_response_id')
        if previous:
            saved = db.get_saved_response(job.conversation_id, endpoint.id, previous)
            if saved:
                capture.observe(saved)
        db.update_generation_job(
            job.id,
            status="running",
            status_label="Thinking",
            started_at=started_at,
        )
        job.publish(
            {
                "type": "started",
                "label": "Thinking",
                "user_message": job.user_message,
                "started_at": started_at,
                "project_file_count": len(project_files),
                "retained_file_count": len(retained_generated_files),
            }
        )

        if job.cancel_event.is_set():
            _finish_cancelled_generation(
                job=job,
                endpoint=endpoint,
                model=model,
                payload=payload,
                assistant_text=assistant_text,
                reasoning_summary=reasoning_summary,
                activities=activities,
                started_monotonic=started_monotonic,
            )
            return

        if attachments or project_files or retained_generated_files:
            db.update_generation_job(job.id, status_label="Preparing files")
            job.publish(
                {
                    "type": "status",
                    "label": "Preparing attached and retained files",
                }
            )

        if resume_state:
            save_diagnostics({'active_transfer': None})
            provider_stream = ResumableResponseStream.resume_existing(
                make_client(endpoint), resume_state["diagnostics"]["response_id"],
                on_diagnostics=save_diagnostics, diagnostics=resume_state.get("diagnostics"),
            )
        else:
            sandbox = _select_code_container(conversation, endpoint, model, payload)
            explicit_container_id = sandbox.get("container_id")
            sandbox_restarted = bool(sandbox.get("fresh") and conversation.get("previous_response_id"))
            if sandbox_restarted:
                attachments = _historical_attachments(job.conversation_id)
            save_diagnostics({
                "code_interpreter_sandbox": sandbox,
                "code_interpreter_memory_limit": payload.code_interpreter_memory_limit,
            })
            provider_file_ids, named_provider_files = prepare_provider_files(
                endpoint,
                attachments,
                project_files,
                retained_generated_files,
                on_progress=upload_progress, cancel_event=job.cancel_event,
            )
            transfers = list(dict.fromkeys(item for _, file_id in named_provider_files
                                           if (item := file_transfers.decode_transfer(file_id))))
            input_loader_name = None
            if transfers and not explicit_container_id and file_transfers.can_stage_inputs(provider_file_ids, transfers):
                input_loader_name = f"chat-input-rebuild-{uuid.uuid4().hex}.py"
            use_ci = payload.use_code_interpreter or bool(provider_file_ids or transfers)
            archive_member_counts = _large_archive_member_counts(attachments + project_files)
            save_diagnostics({
                'active_transfer': None,
                "code_interpreter": use_ci,
                "files": {
                    "source_count": len(attachments) + len(project_files) + len(retained_generated_files),
                    "provider_count": len(set(provider_file_ids)),
                    **({"transferred_file_count": len(transfers),
                        "assembly_mode": "in_analysis" if input_loader_name else "before_analysis"} if transfers else {}),
                    "bundles": sum(bool(row.get("bundle_count")) for row, _ in named_provider_files),
                },
                "archive_member_counts": [
                    {"filename": name, "members": count}
                    for name, count in archive_member_counts
                ],
                "container_file_guard": {"provider_limit": 1000, "working_ceiling": file_transfers.WORKING_CONTAINER_FILES},
            })
            input_payload, previous_response_id = build_input_payload(
                conversation=conversation,
                payload=payload,
                named_provider_files=named_provider_files,
                allow_previous_response=not sandbox_restarted,
                input_loader_name=input_loader_name,
            )

            if job.cancel_event.is_set():
                _finish_cancelled_generation(
                    job=job,
                    endpoint=endpoint,
                    model=model,
                    payload=payload,
                    assistant_text=assistant_text,
                    reasoning_summary=reasoning_summary,
                    activities=activities,
                    started_monotonic=started_monotonic,
                )
                return

            needs_preflight = not explicit_container_id and _needs_file_export_preflight(
                payload, use_ci, has_input_files=bool(named_provider_files)
            )
            create_input_container = None
            if transfers:
                def create_input_container(client, **kwargs):
                    return file_transfers.create_container(client, model, transfers,
                                                           cancel_event=job.cancel_event, loader_name=input_loader_name,
                                                           **kwargs)

                status_label = "Staging uploaded files" if input_loader_name else "Reassembling uploaded files"
                db.update_generation_job(job.id, status_label=status_label)
                job.publish({"type": "status", "label": status_label})
                save_diagnostics({"phase": "staging_files" if input_loader_name else "assembling_files"})
                with make_client(endpoint) as client:
                    if explicit_container_id:
                        file_transfers.prepare_container(client, model, transfers, explicit_container_id,
                                                         cancel_event=job.cancel_event, on_progress=upload_progress)
                    else:
                        container = create_input_container(
                            client, name=f"chat-{job.id[:24]}", file_ids=provider_file_ids,
                            memory_limit=payload.code_interpreter_memory_limit, on_progress=upload_progress)
                        explicit_container_id = field(container, "id")
                db.remember_containers(job.conversation_id, endpoint.id, [explicit_container_id])
                save_diagnostics({"active_transfer": None})

            if explicit_container_id and not needs_preflight:
                file_baseline_ids = _container_file_ids(endpoint, explicit_container_id)
                save_diagnostics({
                    "code_interpreter_container_id": explicit_container_id,
                    "file_baseline_count": len(file_baseline_ids),
                })
            elif needs_preflight:
                db.update_generation_job(job.id, status_label="Testing file downloads")
                job.publish({"type": "status", "label": "Testing Code Interpreter file downloads before long inference"})
                save_diagnostics({"phase": "file_export_preflight"})
                try:
                    preflight = _preflight_code_interpreter_container(
                        endpoint, model, provider_file_ids, job.id,
                        payload.code_interpreter_memory_limit,
                        **({"container_id": explicit_container_id} if explicit_container_id else {}),
                    )
                except Exception as exc:
                    save_diagnostics({
                        "file_export_preflight": {"status": "failed", "error": str(exc)},
                        "phase": "preflight_failed",
                    })
                    raise RuntimeError(
                        f"Code Interpreter file-download preflight failed before the main inference was submitted: {exc}"
                    ) from exc
                explicit_container_id = preflight["container_id"]
                file_baseline_ids = list(preflight.get("baseline_file_ids", []))
                db.remember_containers(job.conversation_id, endpoint.id, [explicit_container_id])
                save_diagnostics({
                    "file_export_preflight": preflight,
                    "code_interpreter_container_id": explicit_container_id,
                })

            db.update_generation_job(job.id, status_label="Thinking")
            job.publish({"type": "status", "label": "Thinking"})
            save_diagnostics({"phase": "preparing_request"})

            provider_stream = stream_response(
                endpoint=endpoint,
                model=model,
                input_payload=input_payload,
                instructions=combined_instructions(
                    conversation, payload, sandbox_restarted=sandbox_restarted,
                    archive_member_counts=archive_member_counts,
                    input_loader_name=input_loader_name,
                ),
                reasoning_effort=payload.reasoning_effort,
                verbosity=payload.verbosity,
                max_output_tokens=payload.max_output_tokens,
                use_code_interpreter=use_ci,
                provider_file_ids=provider_file_ids,
                use_web_search=payload.use_web_search,
                research_depth=payload.research_depth,
                web_allowed_domains=payload.web_allowed_domains,
                web_blocked_domains=payload.web_blocked_domains,
                previous_response_id=previous_response_id,
                on_diagnostics=save_diagnostics,
                container_id=explicit_container_id,
                code_interpreter_memory_limit=payload.code_interpreter_memory_limit,
                **({"create_input_container": create_input_container} if create_input_container else {}),
            )
        if explicit_container_id:
            capture.observe({'type': 'code_interpreter_call', 'container_id': explicit_container_id})
        job.provider_stream = provider_stream
        job.set_cancel_callback(
            getattr(provider_stream, "cancel", None) or getattr(provider_stream, "close", None)
        )

        for event in provider_stream:
            if _shutting_down.is_set():
                return
            if job.cancel_event.is_set():
                break

            event_type = str(getattr(event, "type", ""))

            for value in (field(event, 'response'), field(event, 'item'), field(event, 'annotation')):
                if value is not None:
                    raw_value = artifacts.raw(value)
                    response_id = field(field(event, 'response'), 'id') or diagnostics.get('response_id')
                    if response_id:
                        saved_output = raw_value if value is field(event, 'response') else {'output': [raw_value]}
                        db.remember_response(job.conversation_id, job.user_message['id'], endpoint.id,
                                             {**saved_output, 'id': response_id})
                    containers, citations, _ = artifacts.references(raw_value)
                    db.remember_containers(job.conversation_id, endpoint.id, containers)
                    if citations:
                        db.remember_file_sources(job.conversation_id, job.user_message['id'], endpoint.id, citations)
                    terminal = event_type in {'response.completed', 'response.failed', 'response.incomplete', 'response.cancelled'}
                    if not terminal or any(i.get('type') == 'code_interpreter_call' for i in raw_value.get('output', [])):
                        capture.observe(raw_value, completed=event_type == 'response.output_item.done')

            if event_type in {"app.snapshot", "app.status"}:
                saved = getattr(event, "response", None)
                text = field(saved, "output_text", "") or ""
                if text and text != assistant_text:
                    assistant_text = text
                    job.publish({"type": "output_snapshot", "text": text})
                raw = saved.model_dump() if saved is not None else {}
                summary = []
                for item in raw.get("output", []):
                    if item.get("type") == "reasoning":
                        summary.extend(part.get("text", "") for part in item.get("summary", []))
                    identity = item.get("id")
                    if (item.get("type") == "code_interpreter_call" and item.get("status") == "completed"
                            and identity and identity not in polled_item_ids):
                        polled_item_ids.add(identity)
                        completed_output_items.append(item)
                if summary and "\n".join(summary) != reasoning_summary:
                    reasoning_summary = "\n".join(summary)
                    job.publish({"type": "reasoning_done", "text": reasoning_summary})
                label = str(getattr(event, "label", "Checking Azure response"))
                job.publish({"type": "status", "label": label})
                continue

            if event_type in {
                "response.reasoning_summary_text.delta",
                "response.reasoning_summary.delta",
            }:
                delta = str(getattr(event, "delta", "") or "")
                if delta:
                    reasoning_summary += delta
                    job.publish({"type": "reasoning_delta", "delta": delta})
                continue

            if event_type in {
                "response.reasoning_summary_text.done",
                "response.reasoning_summary.done",
            }:
                complete_text = str(getattr(event, "text", "") or "")
                if complete_text:
                    reasoning_summary = complete_text
                    job.publish(
                        {"type": "reasoning_done", "text": complete_text}
                    )
                continue

            if event_type == "response.code_interpreter_call.in_progress":
                activity("Starting Code Interpreter")
                continue
            if event_type == "response.code_interpreter_call_code.delta":
                activity("Writing Python")
                continue
            if event_type == "response.code_interpreter_call.interpreting":
                activity("Running Python")
                continue
            if event_type == "response.code_interpreter_call.completed":
                activity("Code Interpreter finished")
                continue
            if event_type == "response.web_search_call.in_progress":
                activity("Starting web search")
                continue
            if event_type == "response.web_search_call.searching":
                activity("Searching the web")
                continue
            if event_type == "response.web_search_call.completed":
                activity("Web search finished")
                continue

            if event_type == "response.output_item.done":
                item = getattr(event, "item", None)
                try:
                    item_raw = item.model_dump() if item is not None else {}
                except Exception:
                    item_raw = {}
                if item_raw:
                    completed_output_items.append(item_raw)
                if item_raw.get("type") == "web_search_call":
                    action = item_raw.get("action") or {}
                    action_type = action.get("type")
                    if action_type == "search" and action.get("query"):
                        activity(f'Searched: {action["query"]}')
                    elif action_type == "open_page" and action.get("url"):
                        activity(f'Opened page: {action["url"]}')
                    elif action_type == "find_in_page" and action.get("pattern"):
                        activity(f'Found in page: {action["pattern"]}')
                continue

            if event_type == "response.output_text.delta":
                delta = str(getattr(event, "delta", "") or "")
                if delta:
                    assistant_text += delta
                    job.publish({"type": "output_delta", "delta": delta})
                    link_scan_tail = (link_scan_tail + delta)[-8192:]
                    linked_now = artifacts.linked_paths(link_scan_tail)
                    if linked_now:
                        capture.observe({"output": [{"type": "output_text", "text": "\n".join(
                            f"[file](<sandbox:{path}>)" for path in sorted(linked_now)
                        )}]})
                continue

            if event_type in {"response.completed", "response.failed", "response.incomplete", "response.cancelled"}:
                final_response = getattr(event, "response", None)
                break

            if event_type == "error":
                stream_failure = error_details(event)
                raise RuntimeError(stream_event_error(event))

        if job.cancel_event.is_set():
            capture.close(finish=False)
            _finish_cancelled_generation(
                job=job,
                endpoint=endpoint,
                model=model,
                payload=payload,
                assistant_text=assistant_text,
                reasoning_summary=reasoning_summary,
                activities=activities,
                started_monotonic=started_monotonic,
            )
            return

        if _shutting_down.is_set():
            return
        if final_response is None:
            raise RuntimeError(
                "The stream ended without a completed response event"
            )

        # A recovered terminal object may contain text missed by the broken
        # stream. Its output is authoritative, including any continuations.
        assistant_text = getattr(final_response, "output_text", None) or assistant_text
        provider_status = field(final_response, "status", "completed")
        save_diagnostics({"terminal_response": response_details(final_response),
                          'provider_terminal_at': diagnostics.get('provider_terminal_at') or time.time()})
        if provider_status != "completed":
            raise RuntimeError(failure_message(final_response))
        if not assistant_text:
            assistant_text = "(The model returned no text.)"

        retained_records, downloads = final_files(final_response)
        if job.cancel_event.is_set() or _shutting_down.is_set():
            raise InterruptedError('File saving interrupted')
        web_research = extract_web_research(final_response)
        for label in web_activity_labels(web_research):
            if label not in activities:
                activities.append(label)
        duration_seconds = round(time.monotonic() - started_monotonic, 1)
        response_id = str(getattr(final_response, "id", ""))

        try:
            assistant_message = db.add_message(
                job.conversation_id,
                "assistant",
                assistant_text,
                {
                    "endpoint_id": endpoint.id,
                    "model_id": model.id,
                    "response_id": response_id,
                    "generated_files": downloads,
                    "file_delivery": diagnostics.get('file_delivery'),
                    'workspace_sources': pending_file_sources(
                        job.conversation_id, job.user_message['id'],
                        paths=artifacts.references(final_response)[2] | artifacts.linked_paths(assistant_text)),
                    "file_errors": file_errors,
                    'file_capture': file_capture_plan(job.conversation_id, job.user_message['id'],
                        endpoint, final_response, assistant_text, downloads, file_errors),
                    "reasoning_summary": reasoning_summary,
                    "activities": activities,
                    "duration_seconds": duration_seconds,
                    "web_research": web_research,
                    "web_search_enabled": payload.use_web_search,
                    "research_depth": payload.research_depth,
                    "diagnostics_url": diagnostics_url,
                    "provider_status": provider_status,
                    "usage": diagnostics.get("usage"),
                },
                generated_files=retained_records,
                message_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"foundry-chat/{job.id}")),
            )
        except Exception:
            # Files already checkpointed to the request must survive a DB retry.
            raise

        db.update_conversation(
            job.conversation_id,
            endpoint_id=endpoint.id,
            model_id=model.id,
            previous_response_id=response_id,
            previous_endpoint_id=endpoint.id,
            previous_model_id=model.id,
        )
        completed_at = time.time()
        missing_count = len((diagnostics.get('file_delivery') or {}).get('missing_paths', []))
        missing_noun = 'file' if missing_count == 1 else 'files'
        completion_label = (f'Response completed, {missing_count} {missing_noun} unavailable'
                            if missing_count else 'Completed')
        save_diagnostics({"app_status": "completed", "completed_at": completed_at,
                          "completion_label": completion_label})
        db.update_generation_job(
            job.id,
            assistant_message_id=assistant_message["id"],
            status="completed",
            status_label=completion_label,
            completed_at=completed_at,
        )
        start_file_archive(assistant_message)
        job.publish(
            {
                "type": "done",
                "status_label": completion_label,
                "assistant_message": assistant_message,
                "generated_files": downloads,
                "response_id": response_id,
                "duration_seconds": duration_seconds,
                "web_research": web_research,
                "completed_at": completed_at,
            }
        )
    except Exception as exc:
        if _shutting_down.is_set():
            return
        if job.cancel_event.is_set():
            capture.close(finish=False)
            try:
                _finish_cancelled_generation(
                    job=job,
                    endpoint=endpoint,
                    model=model,
                    payload=payload,
                    assistant_text=assistant_text,
                    reasoning_summary=reasoning_summary,
                    activities=activities,
                    started_monotonic=started_monotonic,
                )
            except Exception:
                logger.exception("Could not finalize cancelled generation")
            return

        snapshot = final_response or getattr(provider_stream, "last_response", None)
        if snapshot is not None:
            saved_text = getattr(snapshot, "output_text", None) or ""
            if len(saved_text) > len(assistant_text):
                assistant_text = saved_text
        provider_status = field(snapshot, "status", "unknown")
        failure = stream_failure or error_details(exc)
        if provider_status == "failed" and failure.get("code") != "no_capacity":
            failure = error_details(snapshot)
        save_diagnostics({
            "app_status": "failed", "completed_at": time.time(),
            "failure": failure,
            "terminal_response": response_details(snapshot) if provider_status in {"failed", "completed", "incomplete", "cancelled"} else None,
        })
        logger.exception("Generation %s failed, response=%s status=%s code=%s request=%s",
                         job.id, diagnostics.get("response_id"), provider_status,
                         failure.get("code"), failure.get("request_id"))
        retained_records, downloads = [], []
        if snapshot is not None or completed_output_items:
            try:
                retained_records, downloads = final_files(snapshot)
            except Exception as file_exc:
                save_diagnostics({"file_retention_error": error_details(file_exc)})

        capture.close(finish=False)
        retained_records, downloads = finish_file_capture(job, retained_records, downloads, file_errors)
        notice = f"Request failed: {exc}"
        submitted = diagnostics.get("response_create_started") or any(
            row.get("operation", "").startswith("create") for row in diagnostics.get("requests", []))
        if failure.get("code") == "no_capacity":
            notice = "Azure could not complete this request because capacity was unavailable."
        elif provider_status == "incomplete":
            notice = failure_message(snapshot)
        elif provider_stream is None and not submitted:
            notice = (f"File preparation failed: {exc}" if diagnostics.get("phase") in {
                          "preparing_files", "assembling_files", "staging_files"}
                      else f"Request preparation failed: {exc}")
            notice += (" Your message was not submitted for analysis." if diagnostics.get("phase") in
                       {"assembling_files", "staging_files", "preflight_failed"} else " No model generation was submitted.")
            notice += " Your local files and completed uploads are saved."
        elif provider_status in {"queued", "in_progress", "unknown"}:
            notice += " The Azure outcome is unconfirmed; a new generation was not submitted automatically."
        response_id = field(snapshot, "id") or diagnostics.get("response_id")
        if response_id:
            notice += f"\n\nAzure response ID: `{response_id}`."
        notice += "\n\nUse Request diagnostics below for request IDs, timing, and reported token usage."
        content = f"{assistant_text}\n\n---\n\n{notice}" if assistant_text else notice
        error_message = db.add_message(
            job.conversation_id,
            "assistant",
            content,
            {
                "error": True, "provider_status": provider_status,
                "file_errors": file_errors,
                'file_capture': file_capture_plan(job.conversation_id, job.user_message['id'],
                    endpoint, snapshot, assistant_text, downloads, file_errors),
                "partial_output": assistant_text,
                "response_id": response_id,
                "reasoning_summary": reasoning_summary, "activities": activities,
                "duration_seconds": round(time.monotonic() - started_monotonic, 1),
                "generated_files": downloads, "diagnostics_url": diagnostics_url,
                'workspace_sources': pending_file_sources(
                    job.conversation_id, job.user_message['id'],
                    paths=artifacts.references(snapshot or {})[2] | artifacts.linked_paths(assistant_text)),
                "usage": diagnostics.get("usage"),
            },
            generated_files=retained_records,
            message_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"foundry-chat/{job.id}")),
        )
        if provider_status == "incomplete" and response_id:
            db.update_conversation(job.conversation_id, previous_response_id=response_id,
                                   previous_endpoint_id=endpoint.id, previous_model_id=model.id)
        else:
            db.clear_response_link(job.conversation_id)
        completed_at = time.time()
        save_diagnostics({'completed_at': completed_at})
        db.update_generation_job(
            job.id,
            assistant_message_id=error_message["id"],
            status="failed",
            status_label="Failed",
            error=str(exc),
            completed_at=completed_at,
        )
        start_file_archive(error_message)
        job.publish(
            {
                "type": "error",
                "message": str(exc),
                "assistant_message": error_message,
                "completed_at": completed_at,
            }
        )
    finally:
        capture.close(finish=False)
        job.checkpoint(force=True)
        if job.cancel_event.is_set():
            save_diagnostics({"app_status": "cancelled", "completed_at": time.time()})
        job.set_cancel_callback(None)
        if provider_stream is not None:
            close = getattr(provider_stream, "dispose", None) or getattr(provider_stream, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    logger.debug("Could not close provider stream", exc_info=True)

        with _generation_lock:
            if _active_generation_by_conversation.get(job.conversation_id) == job.id:
                _active_generation_by_conversation.pop(job.conversation_id, None)


def restore_generations():
    for row in db.list_active_generation_jobs():
        if row["id"] in _generations:
            continue
        try:
            saved = row.get("request", {})
            endpoint_id = saved.get("endpoint_id") or row.get("diagnostics", {}).get("endpoint_id")
            endpoint = config.endpoints[endpoint_id]
            model = endpoint.models[saved.get("model_id") or row["diagnostics"]["model_id"]]
            if not row.get("diagnostics", {}).get("response_id") or not row.get("user_message_id"):
                raise ValueError("No saved Azure response ID")
            payload = MessageCreate(**saved.get("payload", {"content": "Recover saved response"}))
            job = GenerationJob(row, db.get_message(row["user_message_id"]),
                on_checkpoint=lambda snapshot, job_id=row["id"]: db.update_generation_job(job_id, snapshot=snapshot))
            _generations[job.id] = job
            _active_generation_by_conversation[job.conversation_id] = job.id
            threading.Thread(target=_run_generation_job, kwargs={
                "job": job, "conversation": db.get_conversation(job.conversation_id), "payload": payload,
                "endpoint": endpoint, "model": model, "attachments": [], "project_files": [],
                "retained_generated_files": [], "resume_state": row,
            }, daemon=True, name=f"recover-{job.id[:8]}").start()
        except (KeyError, ValueError):
            notice = "The application restarted without enough information to reconnect to Azure. No new generation was submitted."
            snapshot = row.get("snapshot", {})
            text = snapshot.get("assistant_text", "")
            linked = artifacts.linked_paths(text)
            records = [record for record in (db.list_message_generated_files(row["user_message_id"])
                       if row.get("user_message_id") else [])
                       if record.get('sandbox_path') in linked]
            assistant = db.add_message(row["conversation_id"], "assistant", (text + "\n\n" if text else "") + notice,
                {"error": True, "interrupted": True, "reasoning_summary": snapshot.get("reasoning_summary", ""),
                 "generated_files": [{**generated_file_metadata(row["conversation_id"], f), 'kind': 'workspace'} for f in records],
                 'workspace_sources': pending_file_sources(
                     row['conversation_id'], row.get('user_message_id'), paths=linked),
                 "diagnostics_url": f"/api/generations/{row['id']}/diagnostics"}, generated_files=records)
            db.update_generation_job(row["id"], status="failed", status_label="Interrupted", error=notice,
                                     assistant_message_id=assistant["id"], completed_at=time.time())


def _prune_generation_registry() -> None:
    cutoff = time.time() - 600
    with _generation_lock:
        expired = [
            job_id
            for job_id, job in _generations.items()
            if job.status in TERMINAL_GENERATION_STATUSES
            and job.completed_at is not None
            and float(job.completed_at) < cutoff
        ]
        for job_id in expired:
            _generations.pop(job_id, None)


def _start_generation_job(
    conversation_id: str, payload: MessageCreate
) -> tuple[GenerationJob, dict[str, Any]]:
    try:
        conversation = db.get_conversation(conversation_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Conversation not found")

    endpoint, model = normalize_message_provider(payload)
    validate_message_options(payload, model)
    attachments, project_files, retained_generated_files = conversation_context(
        conversation, payload
    )

    with _generation_lock:
        ensure_conversation_idle(conversation_id)
        user_message = db.add_message(
            conversation_id,
            "user",
            payload.content.strip(),
            {
                "attachment_ids": payload.attachment_ids,
                "project_file_ids": [item["id"] for item in project_files],
                "endpoint_id": endpoint.id,
                "model_id": model.id,
                "use_web_search": payload.use_web_search,
                "research_depth": payload.research_depth,
            },
        )

        if conversation["title"] == "New chat":
            new_title = payload.content.strip().replace("\n", " ")[:70]
            db.update_conversation(
                conversation_id, title=new_title or "New chat"
            )

        job_row = db.create_generation_job(conversation_id, user_message["id"])
        db.update_generation_job(job_row["id"], request={"payload": payload.model_dump(), "endpoint_id": endpoint.id, "model_id": model.id})
        job = GenerationJob(job_row, user_message, on_checkpoint=lambda snapshot: db.update_generation_job(job_row["id"], snapshot=snapshot))
        _generations[job.id] = job
        _active_generation_by_conversation[conversation_id] = job.id

    _prune_generation_registry()
    worker = threading.Thread(
        target=_run_generation_job,
        kwargs={
            "job": job,
            "conversation": conversation,
            "payload": payload,
            "endpoint": endpoint,
            "model": model,
            "attachments": attachments,
            "project_files": project_files,
            "retained_generated_files": retained_generated_files,
        },
        name=f"generation-{job.id[:8]}",
        daemon=True,
    )
    worker.start()
    return job, user_message


@app.post(
    "/api/conversations/{conversation_id}/messages/start",
    status_code=202,
)
def start_message_generation(
    conversation_id: str, payload: MessageCreate
) -> dict[str, Any]:
    job, user_message = _start_generation_job(conversation_id, payload)
    return {
        "generation": job.snapshot(),
        "user_message": user_message,
    }


@app.post("/api/generations/{generation_id}/files/recover")
def recover_active_generation_file(generation_id: str, payload: FileRecover):
    """Resolve one linked file while the generation is still running.

    This endpoint never submits model work. It only checks already-published
    Azure Container Files metadata and, when present, copies the exact bytes to
    durable local storage. A streamed /mnt/data path is not treated as proof that
    a file exists.
    """
    with _generation_lock:
        job = _generations.get(generation_id)
    if job is None:
        raise HTTPException(status_code=410, detail="This live generation is no longer available")
    if job.status not in ACTIVE_GENERATION_STATUSES:
        raise HTTPException(status_code=409, detail="The response has already finished; use the saved-message download link")

    path = artifacts._container_path(payload.sandbox_path)
    snapshot = job.snapshot()
    if not path or path not in artifacts.linked_paths(snapshot.get("assistant_text", "")):
        raise HTTPException(status_code=400, detail="That sandbox path is not linked in the live response")

    conversation_id = job.conversation_id
    owner_id = job.user_message["id"]
    with artifacts.file_lock((conversation_id, generation_id, path)):
        local = [row for row in db.list_generated_files(conversation_id)
                 if row.get("message_id") == owner_id and row.get("sandbox_path") == path
                 and artifacts.local_file(GENERATED_DIR, row, verify=True)]
        chosen = artifacts.choose_local(local)
        if chosen:
            metadata = generated_file_metadata(conversation_id, chosen)
            job.publish({"type": "file_available", "file": metadata})
            return metadata

        try:
            row = db.get_generation_job(generation_id)
        except KeyError:
            raise HTTPException(status_code=410, detail="This live generation is no longer available")
        request = row.get("request") or {}
        endpoint_id = request.get("endpoint_id") or config.default_endpoint
        endpoint = config.endpoints.get(endpoint_id)
        if endpoint is None:
            raise HTTPException(status_code=409, detail="The Azure connection for this generation is unavailable")

        remembered = [entry["source"] for entry in db.file_sources(conversation_id, owner_id=owner_id)
                      if entry["endpoint_id"] == endpoint.id
                      and entry["source"].get("sandbox_path") == path
                      and entry["source"].get("file_id")]
        sources = _dedupe_sources(remembered)
        if sources:
            errors = []
            records = artifacts.retain_sources(
                endpoint, sources, GENERATED_DIR, conversation_id,
                download_generated_file, database=db, owner_id=owner_id,
                errors=errors, refresh=False
            )
            if records:
                metadata = generated_file_metadata(conversation_id, records[0])
                job.publish({"type": "file_available", "file": metadata})
                return metadata
            # A file_path annotation can be Files-API scoped and still fail to
            # download on Azure. Do not let that suppress an exact-path lookup
            # in the active Code Interpreter container.
            sources = []

        stream = getattr(job, "provider_stream", None)
        active_container = None
        if stream is not None:
            current_container = getattr(stream, "current_container_id", None)
            if callable(current_container):
                try:
                    active_container = current_container()
                except Exception:
                    active_container = None
        containers = []
        if active_container:
            containers.append(active_container)
        containers.extend(db.list_containers(conversation_id, endpoint.id))
        containers = list(dict.fromkeys(cid for cid in containers if cid))

        listing_errors = []
        if not sources and containers:
            with make_client(endpoint).with_options(timeout=file_reads.timeout(20.0), max_retries=0) as client:
                # Prefer the currently active sandbox. Older continuation
                # containers can legitimately contain a checkpoint with the same
                # basename but stale bytes.
                for container_id in containers:
                    found = artifacts.list_sources(
                        client, [container_id], {path}, errors=listing_errors, include_inputs=True
                    )
                    if found:
                        found.sort(key=lambda source: float(source.get("created_at") or 0), reverse=True)
                        sources = [found[0]]
                        break

        if not sources:
            detail = (
                "Azure has not published this sandbox path as a downloadable file yet. "
                "The path may exist only in model text or inside the Python filesystem."
            )
            if listing_errors:
                statuses = {getattr(exc, "status_code", None) or
                            getattr(getattr(exc, "response", None), "status_code", None)
                            for exc in listing_errors}
                if statuses & {400, 404, 410}:
                    detail = "The active Code Interpreter sandbox no longer exposes this file."
            raise HTTPException(status_code=409, detail=detail)

        errors = []
        records = artifacts.retain_sources(
            endpoint, sources, GENERATED_DIR, conversation_id,
            download_generated_file, database=db, owner_id=owner_id,
            errors=errors, refresh=False
        )
        if not records:
            raise HTTPException(status_code=502, detail="Azure published the file record, but its bytes could not be saved locally")
        record = records[0]
        metadata = generated_file_metadata(conversation_id, record)
        job.publish({"type": "file_available", "file": metadata})
        return metadata


@app.get("/api/generations/{generation_id}")
def get_generation(generation_id: str) -> dict[str, Any]:
    with _generation_lock:
        job = _generations.get(generation_id)
    if job is not None:
        return job.snapshot()

    try:
        row = db.get_generation_job(generation_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Generation not found")
    return {
        **row.get("snapshot", {}),
        **{k: v for k, v in row.items() if k not in {"request", "diagnostics", "snapshot"}},
    }


@app.get("/api/generations/{generation_id}/diagnostics")
def download_generation_diagnostics(generation_id: str) -> Response:
    try:
        row = db.get_generation_job(generation_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Generation not found")
    diagnostics = dict(row.get('diagnostics', {}))
    if diagnostics.get('failure'):
        details = error_details(diagnostics['failure'])
        if details.get('support_request_id'):
            diagnostics['failure'] = {**diagnostics['failure'], 'support_request_id': details['support_request_id']}
    response_id = diagnostics.get('response_id')
    endpoint_id = diagnostics.get('endpoint_id')
    if response_id and endpoint_id:
        saved = db.get_saved_response(row['conversation_id'], endpoint_id, response_id)
        if saved:
            # This also works for old jobs. Do not fetch Azure, expose tool code,
            # or serialize the private response into shareable diagnostics.
            diagnostics['saved_output_summary'] = response_details(saved)['output_summary']
    if row.get('assistant_message_id'):
        try:
            message = db.get_message(row['assistant_message_id'])
            metadata = message['metadata']
            capture = metadata.get('file_capture') or {}
            diagnostics['file_capture'] = {**public_file_capture(capture),
                'local_file_count': len(metadata.get('generated_files', [])),
                'pending_source_count': len(metadata.get('workspace_sources', [])),
                'errors': [{key: error[key] for key in ('operation', 'http_status') if key in error}
                           for error in metadata.get('file_errors', [])]}
            error = capture.get('last_error') or {}
            diagnostics['file_capture']['last_error'] = {key: error[key]
                for key in ('type', 'code', 'http_status', 'operation', 'request_id', 'support_request_id') if key in error}
            diagnostics['file_status'] = file_status.redacted(file_status.snapshot(db, GENERATED_DIR, message))
        except KeyError:
            pass
    return Response(
        content=json.dumps(diagnostics, indent=2, ensure_ascii=False),
        media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="request-{row["id"]}.json"'},
    )


@app.get("/api/generations/{generation_id}/stream")
def stream_generation(
    generation_id: str,
    after: int = Query(default=0, ge=0),
) -> StreamingResponse:
    with _generation_lock:
        job = _generations.get(generation_id)
    if job is None:
        raise HTTPException(
            status_code=410,
            detail="This generation stream is no longer available",
        )

    return StreamingResponse(
        job.event_stream(after),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


@app.post("/api/conversations/{conversation_id}/cancel")
def cancel_generation(conversation_id: str) -> dict[str, bool]:
    try:
        db.get_conversation(conversation_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Conversation not found")

    with _generation_lock:
        job_id = _active_generation_by_conversation.get(conversation_id)
        job = _generations.get(job_id) if job_id else None
    if job is not None and job.status in ACTIVE_GENERATION_STATUSES:
        job.request_cancel()
        return {"cancelled": True}
    return {"cancelled": False}


@app.post("/api/conversations/{conversation_id}/messages/stream")
def stream_message(
    conversation_id: str, payload: MessageCreate
) -> StreamingResponse:
    job, _ = _start_generation_job(conversation_id, payload)
    return StreamingResponse(
        job.event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


@app.post("/api/conversations/{conversation_id}/messages")
def send_message(
    conversation_id: str, payload: MessageCreate
) -> dict[str, Any]:
    job, user_message = _start_generation_job(conversation_id, payload)
    job.wait()
    snapshot = job.snapshot()
    if snapshot["status"] == "completed" and snapshot["assistant_message_id"]:
        assistant_message = db.get_message(snapshot["assistant_message_id"])
        return {
            "user_message": user_message,
            "assistant_message": assistant_message,
            "generated_files": assistant_message.get("metadata", {}).get(
                "generated_files", []
            ),
            "response_id": assistant_message.get("metadata", {}).get(
                "response_id"
            ),
        }
    if snapshot["status"] == "cancelled":
        raise HTTPException(status_code=409, detail="Generation was stopped")
    raise HTTPException(
        status_code=502,
        detail=snapshot.get("error") or "The generation failed",
    )


@app.get(
    "/api/conversations/{conversation_id}/generated-files/{file_id}/download",
    response_class=FileResponse,
)
def retained_generated_file(
    conversation_id: str,
    file_id: str,
) -> FileResponse:
    try:
        file_row = db.get_generated_file(file_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Generated file not found")
    if file_row["conversation_id"] != conversation_id:
        raise HTTPException(status_code=404, detail="Generated file not found")

    path = artifacts.local_file(GENERATED_DIR, file_row, verify=True)
    if not path:
        endpoint = config.endpoints.get(file_row.get('source_endpoint_id'))
        if endpoint is None:
            raise HTTPException(404, 'The local file is missing and its source connection is unavailable.')
        try:
            path = artifacts.restore_local(endpoint, GENERATED_DIR, file_row, download_generated_file)
        except Exception as exc:
            raise HTTPException(502, f'The local copy could not be restored: {exc}')
    return FileResponse(
        path,
        filename=file_row["original_name"],
        media_type=file_row.get("content_type") or "application/octet-stream",
    )


@app.get(
    "/api/generated/{endpoint_id}/{container_id}/{file_id}",
    response_class=Response,
)
def generated_file(
    endpoint_id: str,
    container_id: str,
    file_id: str,
    filename: str | None = None,
) -> Response:
    for record in db.find_generated_source(endpoint_id, container_id, file_id):
        path = artifacts.local_file(GENERATED_DIR, record, verify=True)
        if path:
            return FileResponse(path, filename=record['original_name'], media_type=record.get('content_type'))
    endpoint = config.endpoints.get(endpoint_id)
    if endpoint is None:
        raise HTTPException(status_code=404, detail="Endpoint not found")

    try:
        upstream = download_generated_file(endpoint, container_id, file_id)
    except Exception as exc:
        logger.exception("Generated file download failed")
        raise HTTPException(status_code=502, detail=str(exc))

    safe_name = sanitize_filename(filename or file_id)
    return Response(
        content=upstream.content,
        media_type=upstream.headers.get(
            "content-type", "application/octet-stream"
        ),
        headers={
            "Content-Disposition": f'attachment; filename="{safe_name}"'
        },
    )


if __name__ == "__main__":
    uvicorn.run(
        app,
        host=os.getenv("APP_HOST", "127.0.0.1"),
        port=int(os.getenv("APP_PORT", "3000")),
        reload=False,
    )
