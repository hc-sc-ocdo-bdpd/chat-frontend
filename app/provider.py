from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import re
import tempfile
import zipfile
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import unquote

import httpx

from .config import EndpointConfig, ModelConfig
from .file_bundles import MAX_CONTAINER_FILES
from .response_stream import ResumableResponseStream
from .upload_session import UploadSession, REASSEMBLE_SOURCE

# Azure's Responses API has two different file paths:
#
# 1. input_file, which first goes through the model's context-stuffing
#    parser and only accepts a restricted set of formats.
# 2. Code Interpreter container files, which support additional formats
#    such as ZIP archives.
#
# Do not add an extension here unless Azure accepts it as a normal
# Responses API input_file. Archives intentionally stay out of this set.
CONTEXT_STUFFING_EXTENSIONS = {
    ".art",
    ".bat",
    ".brf",
    ".c",
    ".cls",
    ".css",
    ".csv",
    ".diff",
    ".doc",
    ".docx",
    ".dot",
    ".eml",
    ".es",
    ".h",
    ".hs",
    ".htm",
    ".html",
    ".hwp",
    ".hwpx",
    ".ics",
    ".ifb",
    ".java",
    ".js",
    ".json",
    ".keynote",
    ".ksh",
    ".ltx",
    ".mail",
    ".markdown",
    ".md",
    ".mht",
    ".mhtml",
    ".mjs",
    ".nws",
    ".odt",
    ".pages",
    ".patch",
    ".pdf",
    ".pl",
    ".pm",
    ".pot",
    ".potm",
    ".potx",
    ".ppa",
    ".pps",
    ".ppsm",
    ".ppsx",
    ".ppt",
    ".pptm",
    ".pptx",
    ".pwz",
    ".py",
    ".rst",
    ".rtf",
    ".scala",
    ".sh",
    ".shtml",
    ".srt",
    ".sty",
    ".svg",
    ".svgz",
    ".tex",
    ".text",
    ".txt",
    ".tsv",
    ".vcf",
    ".vtt",
    ".wiz",
    ".xla",
    ".xlb",
    ".xlc",
    ".xlm",
    ".xls",
    ".xlsx",
    ".xlt",
    ".xlw",
    ".xml",
    ".yaml",
    ".yml",
}


def _positive_mb_env(name: str, default_mb: int) -> int:
    try:
        return max(1, int(os.environ.get(name, str(default_mb)))) * 1024 * 1024
    except ValueError:
        return default_mb * 1024 * 1024


# Azure's normal Files API accepts ZIPs for Code Interpreter, but very large
# multipart/form-data uploads can hit an upstream timeout. Split large
# Code-Interpreter-only files into small, independently valid ZIP transport
# shards and expand their cached IDs when building the response request.
LARGE_FILE_SHARD_THRESHOLD_BYTES = _positive_mb_env(
    "APP_LARGE_FILE_SHARD_THRESHOLD_MB", 32
)
LARGE_FILE_SHARD_BYTES = _positive_mb_env("APP_LARGE_FILE_SHARD_MB", 16)
SHARDED_FILE_PREFIX = "chat-shards-v1:"
SHARD_MANIFEST_NAME = "README_REASSEMBLE_FIRST.txt"


def _encode_sharded_file(*, original_name: str, file_ids: list[str], shard_names: list[str], **metadata) -> str:
    payload = json.dumps(
        {"original_name": original_name, "file_ids": file_ids, "shard_names": shard_names, **metadata},
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    token = base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")
    return SHARDED_FILE_PREFIX + token


def _decode_sharded_file(value: str) -> dict[str, Any] | None:
    if not isinstance(value, str) or not value.startswith(SHARDED_FILE_PREFIX):
        return None
    token = value[len(SHARDED_FILE_PREFIX):]
    try:
        token += "=" * (-len(token) % 4)
        payload = json.loads(base64.urlsafe_b64decode(token.encode("ascii")).decode("utf-8"))
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    ids = payload.get("file_ids")
    names = payload.get("shard_names")
    original = payload.get("original_name")
    if not isinstance(ids, list) or not ids or not all(isinstance(x, str) and x for x in ids):
        return None
    if not isinstance(names, list) or len(names) != len(ids) or not all(isinstance(x, str) and x for x in names):
        return None
    if not isinstance(original, str) or not original:
        return None
    return {**payload, "original_name": original, "file_ids": ids, "shard_names": names}


def _standard_file_upload(client: Any, file_value: Any, filename: str) -> Any:
    return client.files.create(file=(filename, file_value), purpose="assistants")


def _upload_file_as_shards(client, file_path, original_name, *, session=None, endpoint=None):
    session = session or UploadSession()
    safe_name = original_name.replace("\\", "/").rsplit("/", 1)[-1] or "attachment.bin"
    if safe_name in {".", ".."}:
        raise ValueError("Invalid attachment filename")
    size = file_path.stat().st_size
    digest = hashlib.sha256()
    with file_path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            session.check()
            digest.update(block)
    checksum = digest.hexdigest()
    signature = hashlib.sha256(
        f"transport-v2\0{checksum}\0{safe_name}\0{LARGE_FILE_SHARD_BYTES}".encode()
    ).hexdigest()[:24]
    scope = f"{getattr(endpoint, 'id', '')}\0{getattr(endpoint, 'base_url', '')}"
    cache_key = hashlib.sha256(f"{scope}\0{signature}".encode()).hexdigest()
    with session.lock(cache_key):
        checkpoint = session.read(cache_key)
        count = (size + LARGE_FILE_SHARD_BYTES - 1) // LARGE_FILE_SHARD_BYTES
        if count > MAX_CONTAINER_FILES:
            raise ValueError("This attachment exceeds the 50-file transport limit. Its local copy is intact.")
        names = [f"transport-{signature}-{i + 1:03d}.zip" for i in range(count)]
        uploaded_ids = []
        verify = hashlib.sha256()
        with file_path.open("rb") as source:
            for index, shard_name in enumerate(names):
                session.check()
                chunk = source.read(LARGE_FILE_SHARD_BYTES)
                verify.update(chunk)
                part_key = str(index)
                file_id = checkpoint.get("parts", {}).get(part_key)
                if file_id:
                    # An expired or deleted upload can be rebuilt from local bytes.
                    retrieve = getattr(client.files, "retrieve", None)
                    if callable(retrieve):
                        try:
                            retrieve(file_id)
                        except Exception as error:
                            if getattr(error, "status_code", None) == 404:
                                file_id = None
                            else:
                                raise
                if not file_id:
                    manifest = {"transfer_id": signature, "original_name": safe_name,
                                "sha256": checksum, "size_bytes": size,
                                "part_count": count, "part_index": index}
                    with tempfile.SpooledTemporaryFile(max_size=LARGE_FILE_SHARD_BYTES + 1024 * 1024) as archive:
                        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_STORED) as bundle:
                            bundle.writestr("transport.json", json.dumps(manifest))
                            bundle.writestr("reassemble.py", REASSEMBLE_SOURCE)
                            bundle.writestr(SHARD_MANIFEST_NAME,
                                "Read transport.json. Load reassemble.py with Python and call "
                                "reassemble(transfer_id) to reconstruct and verify the original file. "
                                "All transport parts must be present in /mnt/data.")
                            bundle.writestr("payload.bin", chunk)
                        part_size = archive.tell()
                        uploaded = session.send(
                            lambda: _standard_file_upload(client, archive, shard_name), archive,
                            part=index + 1, parts=count, size_bytes=part_size)
                    file_id = _value(uploaded, "id")
                    if not file_id:
                        raise RuntimeError("Azure returned no file ID for an uploaded part")
                    checkpoint.setdefault("parts", {})[part_key] = str(file_id)
                    session.write(cache_key, checkpoint)
                else:
                    session.on_progress({"operation": "file_upload", "status": "cached",
                                         "part": index + 1, "parts": count, "part_bytes": len(chunk)})
                uploaded_ids.append(str(file_id))
            if source.read(1) or verify.hexdigest() != checksum:
                raise ValueError("The attachment changed during upload. Its local copy is intact.")
        return _encode_sharded_file(original_name=safe_name, file_ids=uploaded_ids,
                                   shard_names=names, transfer_id=signature,
                                   sha256=checksum, size_bytes=size)


def supports_context_stuffing(filename: str) -> bool:
    """Return whether Azure accepts this file as a normal input_file."""
    return Path(filename).suffix.lower() in CONTEXT_STUFFING_EXTENSIONS


def make_client(endpoint: EndpointConfig) -> Any:
    from openai import OpenAI

    return OpenAI(
        api_key=endpoint.api_key,
        base_url=endpoint.base_url,
        timeout=httpx.Timeout(900.0, connect=30.0),
        max_retries=0,
    )


def _without_retries(client: Any) -> Any:
    """Return a zero-retry SDK view when supported.

    Retrying an ambiguous file POST can repeat a large upload several times and
    turn one provider timeout into minutes of waiting. Response requests already
    use the same no-automatic-retry rule.
    """
    with_options = getattr(client, "with_options", None)
    if callable(with_options):
        return with_options(max_retries=0, timeout=httpx.Timeout(120.0, connect=15.0))
    return client


def _value(value: Any, name: str) -> Any:
    return value.get(name) if isinstance(value, dict) else getattr(value, name, None)


def upload_file(
    endpoint: EndpointConfig,
    file_path: Path,
    original_name: str,
    *, cache_dir=None, on_progress=None, cancel_event=None,
) -> str:
    session = UploadSession(cache_dir, on_progress, cancel_event)
    session.check()
    client = make_client(endpoint)
    upload_client = _without_retries(client)
    try:
        # Sharding is only for files that are supplied to Code Interpreter, not
        # files that must be passed as a direct input_file to the model.
        if (
            file_path.stat().st_size >= LARGE_FILE_SHARD_THRESHOLD_BYTES
            and not supports_context_stuffing(original_name)
        ):
            return _upload_file_as_shards(upload_client, file_path, original_name, session=session, endpoint=endpoint)

        try:
            with file_path.open("rb") as handle:
                uploaded = session.send(lambda: _standard_file_upload(upload_client, handle, original_name),
                                        handle, size_bytes=file_path.stat().st_size)
        except Exception as exc:
            if (not _is_invalid_extension_error(exc) and session.transient(exc)
                    and file_path.stat().st_size >= LARGE_FILE_SHARD_THRESHOLD_BYTES):
                return _upload_file_as_shards(upload_client, file_path, original_name, session=session, endpoint=endpoint)
            if not _is_invalid_extension_error(exc):
                raise
            uploaded = _upload_file_as_archive(
                upload_client,
                file_path,
                original_name,
            )
        file_id = _value(uploaded, "id")
        if not file_id:
            raise RuntimeError(f"Azure returned no file ID for {original_name}")
        return str(file_id)
    finally:
        close = getattr(client, "close", None)
        if callable(close):
            close()


def _is_invalid_extension_error(exc: Exception) -> bool:
    return (
        getattr(exc, "status_code", None) == 400
        and "invalid extension" in str(exc).lower()
    )


def _upload_file_as_archive(
    client: Any,
    file_path: Path,
    original_name: str,
) -> Any:
    """Wrap an unsupported file so Code Interpreter can still access it."""
    safe_name = Path(original_name).name or "retained-file"
    with tempfile.SpooledTemporaryFile(max_size=8 * 1024 * 1024) as archive:
        with zipfile.ZipFile(
            archive,
            mode="w",
            compression=zipfile.ZIP_DEFLATED,
            allowZip64=True,
        ) as bundle:
            bundle.write(file_path, arcname=safe_name)
        archive.seek(0)
        return client.files.create(
            file=(f"{safe_name}.zip", archive),
            purpose="assistants",
        )


def build_history_input(messages: Iterable[dict[str, Any]]) -> list[dict[str, str]]:
    history: list[dict[str, str]] = []
    for message in messages:
        role = message.get("role")
        content = str(message.get("content", ""))
        if (message.get("metadata") or {}).get("error"):
            content = str((message.get("metadata") or {}).get("partial_output") or "")
        if role not in {"user", "assistant"} or not content:
            continue
        history.append({"role": role, "content": content})
    return history



def normalize_domains(domains: list[str]) -> list[str]:
    """Normalize Azure web-search domain filters and remove duplicates."""
    normalized: list[str] = []
    seen: set[str] = set()

    for raw in domains:
        value = str(raw).strip().lower()
        value = value.removeprefix("https://").removeprefix("http://")
        value = value.split("/", 1)[0].strip().strip(".")
        if not value or value in seen:
            continue
        if any(character.isspace() for character in value):
            continue
        seen.add(value)
        normalized.append(value)

    return normalized[:100]


def build_web_search_tool(
    *,
    research_depth: str,
    allowed_domains: list[str],
    blocked_domains: list[str],
) -> dict[str, Any]:
    # Web research uses the high-context search setting.
    tool: dict[str, Any] = {
        "type": "web_search",
        "search_context_size": "high",
    }

    filters: dict[str, list[str]] = {}
    normalized_allowed = normalize_domains(allowed_domains)
    normalized_blocked = normalize_domains(blocked_domains)
    if normalized_allowed:
        filters["allowed_domains"] = normalized_allowed
    if normalized_blocked:
        filters["blocked_domains"] = normalized_blocked
    if filters:
        tool["filters"] = filters

    return tool


def build_response_arguments(
    *,
    model: ModelConfig,
    input_payload: str | list[dict[str, Any]],
    instructions: str,
    reasoning_effort: str,
    verbosity: str,
    max_output_tokens: int,
    use_code_interpreter: bool,
    provider_file_ids: list[str],
    use_web_search: bool,
    research_depth: str,
    web_allowed_domains: list[str],
    web_blocked_domains: list[str],
    previous_response_id: str | None,
    stream: bool = False,
    container_id: str | None = None,
    code_interpreter_memory_limit: str = "4g",
) -> dict[str, Any]:
    expanded_provider_file_ids: list[str] = []
    sharded_files: list[dict[str, Any]] = []
    for provider_file_id in provider_file_ids:
        shard = _decode_sharded_file(provider_file_id)
        if shard is None:
            expanded_provider_file_ids.append(provider_file_id)
        else:
            expanded_provider_file_ids.extend(shard["file_ids"])
            sharded_files.append(shard)

    if sharded_files:
        names = ", ".join(repr(item["original_name"]) for item in sharded_files)
        transport_note = (
            "Some attached files were transport-sharded because they were too large for one reliable upload: "
            + names
            + ". In Code Interpreter, inspect README_REASSEMBLE_FIRST.txt inside the corresponding shard ZIPs "
              "and reconstruct each original file before using it. The shard payloads are byte slices of the original file."
              " For parts with transport.json, read its transfer_id and load the included reassemble.py "
              "with exec(archive.read('reassemble.py'), namespace), then call namespace['reassemble'](transfer_id). "
              "This verifies the size and SHA-256 of the original. Keep all parts together in /mnt/data."
        )
        instructions = (instructions.strip() + "\n\n" + transport_note).strip()

    arguments: dict[str, Any] = {
        "model": model.deployment,
        "input": input_payload,
        "instructions": instructions,
        "text": {"verbosity": verbosity},
        "max_output_tokens": max_output_tokens,
        "store": True,
    }

    # Reasoning summaries are the supported, safe way to expose progress from
    # reasoning models. This does not request or expose raw chain of thought.
    reasoning: dict[str, str] = {"summary": "auto"}
    if reasoning_effort and reasoning_effort != "auto":
        reasoning["effort"] = reasoning_effort
    arguments["reasoning"] = reasoning

    if previous_response_id:
        arguments["previous_response_id"] = previous_response_id

    tools: list[dict[str, Any]] = []
    if use_code_interpreter:
        provider_file_ids = list(dict.fromkeys(expanded_provider_file_ids))
        if len(provider_file_ids) > MAX_CONTAINER_FILES:
            raise ValueError("Code Interpreter accepts at most 50 file IDs. Bundle the files before submitting.")
        if code_interpreter_memory_limit not in {"1g", "4g", "16g", "64g"}:
            raise ValueError("Unsupported Code Interpreter memory limit")
        container: str | dict[str, Any]
        if container_id:
            container = container_id
        else:
            container = {"type": "auto"}
            container["memory_limit"] = code_interpreter_memory_limit
            if provider_file_ids:
                container["file_ids"] = provider_file_ids
        tools.append(
            {
                "type": "code_interpreter",
                "container": container,
            }
        )
        arguments.setdefault("include", []).append("code_interpreter_call.outputs")

    if use_web_search:
        tools.append(
            build_web_search_tool(
                research_depth=research_depth,
                allowed_domains=web_allowed_domains,
                blocked_domains=web_blocked_domains,
            )
        )
        arguments.setdefault("include", []).extend([
            "web_search_call.action.sources",
            "web_search_call.results",
        ])

    if tools:
        arguments["tools"] = tools
        arguments["tool_choice"] = "auto"

    if stream:
        arguments["stream"] = True
        # Keep file-producing execution on the same foreground path as the
        # export preflight. Background responses can finish without publishing
        # the generated cfile resources, even when their tool calls completed.
        # store=True still permits status recovery by response ID. The app's
        # generation worker is independent of the browser connection.
        arguments["background"] = not use_code_interpreter

    return arguments


def create_response(
    *,
    endpoint: EndpointConfig,
    model: ModelConfig,
    input_payload: str | list[dict[str, Any]],
    instructions: str,
    reasoning_effort: str,
    verbosity: str,
    max_output_tokens: int,
    use_code_interpreter: bool,
    provider_file_ids: list[str],
    use_web_search: bool,
    research_depth: str,
    web_allowed_domains: list[str],
    web_blocked_domains: list[str],
    previous_response_id: str | None,
    container_id: str | None = None,
    code_interpreter_memory_limit: str = "4g",
) -> Any:
    client = make_client(endpoint)
    arguments = build_response_arguments(
        model=model,
        input_payload=input_payload,
        instructions=instructions,
        reasoning_effort=reasoning_effort,
        verbosity=verbosity,
        max_output_tokens=max_output_tokens,
        use_code_interpreter=use_code_interpreter,
        provider_file_ids=provider_file_ids,
        use_web_search=use_web_search,
        research_depth=research_depth,
        web_allowed_domains=web_allowed_domains,
        web_blocked_domains=web_blocked_domains,
        previous_response_id=previous_response_id,
        container_id=container_id,
        code_interpreter_memory_limit=code_interpreter_memory_limit,
    )
    try:
        return client.with_options(max_retries=0).responses.create(**arguments)
    finally:
        close = getattr(client, "close", None)
        if callable(close):
            close()


def stream_response(
    *,
    endpoint: EndpointConfig,
    model: ModelConfig,
    input_payload: str | list[dict[str, Any]],
    instructions: str,
    reasoning_effort: str,
    verbosity: str,
    max_output_tokens: int,
    use_code_interpreter: bool,
    provider_file_ids: list[str],
    use_web_search: bool,
    research_depth: str,
    web_allowed_domains: list[str],
    web_blocked_domains: list[str],
    previous_response_id: str | None,
    on_diagnostics: Any = None,
    container_id: str | None = None,
    code_interpreter_memory_limit: str = "4g",
) -> Any:
    client = make_client(endpoint)
    arguments = build_response_arguments(
        model=model,
        input_payload=input_payload,
        instructions=instructions,
        reasoning_effort=reasoning_effort,
        verbosity=verbosity,
        max_output_tokens=max_output_tokens,
        use_code_interpreter=use_code_interpreter,
        provider_file_ids=provider_file_ids,
        use_web_search=use_web_search,
        research_depth=research_depth,
        web_allowed_domains=web_allowed_domains,
        web_blocked_domains=web_blocked_domains,
        previous_response_id=previous_response_id,
        stream=True,
        container_id=container_id,
        code_interpreter_memory_limit=code_interpreter_memory_limit,
    )
    expanded_seed_file_ids: list[str] = []
    for token in provider_file_ids:
        shard = _decode_sharded_file(token)
        if shard is None:
            expanded_seed_file_ids.append(token)
        else:
            expanded_seed_file_ids.extend(shard["file_ids"])
    return ResumableResponseStream(
        client, arguments, on_diagnostics,
        seed_file_ids=list(dict.fromkeys(expanded_seed_file_ids)),
        code_interpreter_memory_limit=code_interpreter_memory_limit,
    )

def extract_generated_files(
    response: Any, *, endpoint: EndpointConfig | None = None
) -> list[dict[str, Any]]:
    """Resolve citations and uncited sandbox links to actual container files."""
    from .artifacts import references, list_sources

    containers, citations, paths = references(response)
    found = {(source['container_id'], source['file_id']):
             {key: value for key, value in source.items() if value is not None}
             for source in citations}
    missing = paths - {source.get('sandbox_path') for source in found.values()}
    if endpoint is not None and missing and containers:
        errors = []
        with make_client(endpoint).with_options(timeout=30.0, max_retries=0) as client:
            sources = list_sources(client, containers, missing, errors=errors)
        for path in sorted(missing):
            candidates = {(s['container_id'], s['file_id']): s for s in sources if s['sandbox_path'] == path}
            if len(candidates) == 1:
                key, source = next(iter(candidates.items()))
                found[key] = source
        for error in errors:
            logging.getLogger(__name__).warning('Could not list generated files: %s', type(error).__name__)
    return list(found.values())


def extract_web_research(response: Any) -> dict[str, Any]:
    """Extract URL citations, consulted sources, and web-search actions."""
    raw = response.model_dump()
    output = raw.get("output") if isinstance(raw, dict) else []
    if not isinstance(output, list):
        output = []

    actions: list[dict[str, Any]] = []
    citation_occurrences: list[dict[str, Any]] = []
    source_candidates: list[dict[str, str]] = []

    for item in output:
        if not isinstance(item, dict):
            continue

        if item.get("type") == "web_search_call":
            action = item.get("action")
            if isinstance(action, dict):
                action_record: dict[str, Any] = {
                    key: action[key]
                    for key in ("type", "query", "url", "pattern")
                    if action.get(key) not in (None, "")
                }
                if action_record:
                    actions.append(action_record)

                sources = action.get("sources")
                if isinstance(sources, list):
                    for source in sources:
                        if isinstance(source, dict) and source.get("url"):
                            source_candidates.append(
                                {
                                    "url": str(source["url"]),
                                    "title": str(source.get("title") or ""),
                                }
                            )

            results = item.get("results")
            if isinstance(results, list):
                for result in results:
                    if not isinstance(result, dict) or not result.get("url"):
                        continue
                    source_candidates.append(
                        {
                            "url": str(result["url"]),
                            "title": str(result.get("title") or ""),
                            "snippet": str(result.get("snippet") or "")[:1000],
                        }
                    )

        if item.get("type") != "message":
            continue

        content = item.get("content")
        if not isinstance(content, list):
            continue
        for part in content:
            if not isinstance(part, dict):
                continue
            annotations = part.get("annotations")
            if not isinstance(annotations, list):
                continue
            for annotation in annotations:
                if not isinstance(annotation, dict):
                    continue
                citation = annotation
                if annotation.get("type") != "url_citation":
                    nested = annotation.get("url_citation")
                    if not isinstance(nested, dict):
                        continue
                    citation = nested
                if not citation.get("url"):
                    continue
                record = {
                    "url": str(citation["url"]),
                    "title": str(citation.get("title") or ""),
                    "start_index": citation.get("start_index"),
                    "end_index": citation.get("end_index"),
                }
                citation_occurrences.append(record)
                source_candidates.append(
                    {"url": record["url"], "title": record["title"]}
                )

    sources: list[dict[str, Any]] = []
    source_index_by_url: dict[str, int] = {}
    for candidate in source_candidates:
        url = candidate.get("url", "").strip()
        if not url:
            continue
        existing_index = source_index_by_url.get(url)
        if existing_index is not None:
            existing = sources[existing_index - 1]
            if not existing.get("title") and candidate.get("title"):
                existing["title"] = candidate["title"]
            if not existing.get("snippet") and candidate.get("snippet"):
                existing["snippet"] = candidate["snippet"]
            continue

        source_index = len(sources) + 1
        source_index_by_url[url] = source_index
        source: dict[str, Any] = {
            "index": source_index,
            "url": url,
            "title": candidate.get("title") or "",
        }
        if candidate.get("snippet"):
            source["snippet"] = candidate["snippet"]
        sources.append(source)

    citations: list[dict[str, Any]] = []
    for citation in citation_occurrences:
        citations.append(
            {
                **citation,
                "source_index": source_index_by_url.get(citation["url"]),
            }
        )

    return {
        "used": bool(actions or citations or sources),
        "actions": actions,
        "citations": citations,
        "sources": sources,
    }


def web_activity_labels(web_research: dict[str, Any]) -> list[str]:
    labels: list[str] = []
    for action in web_research.get("actions", []):
        action_type = action.get("type")
        if action_type == "search" and action.get("query"):
            label = f'Searched: {action["query"]}'
        elif action_type == "open_page" and action.get("url"):
            label = f'Opened page: {action["url"]}'
        elif action_type == "find_in_page" and action.get("pattern"):
            label = f'Found in page: {action["pattern"]}'
        else:
            continue
        if label not in labels:
            labels.append(label)
    return labels


def download_generated_file(
    endpoint: EndpointConfig,
    container_id: str,
    file_id: str,
) -> httpx.Response:
    from . import file_reads
    with make_client(endpoint).with_options(timeout=file_reads.timeout(60.0), max_retries=0) as client:
        with _file_content_stream(client, container_id, file_id) as upstream:
            content = bytearray()
            for block in upstream.iter_bytes():
                file_reads.check()
                content.extend(block)
            return httpx.Response(200, content=bytes(content), headers={
                "content-type": upstream.headers.get("content-type", "application/octet-stream")})


def _file_content_stream(client, container_id, file_id):
    if container_id:
        return client.containers.files.content.with_streaming_response.retrieve(
            file_id=file_id, container_id=container_id)
    return client.files.with_streaming_response.content(file_id)


def _download_generated_to_path(endpoint, container_id, file_id, destination, *, cancelled=None, on_bytes=None):
    from . import file_reads
    digest = hashlib.sha256()
    size = 0
    with make_client(endpoint).with_options(timeout=file_reads.timeout(60.0), max_retries=0) as client:
        with _file_content_stream(client, container_id, file_id) as upstream, destination.open('wb') as output:
            for block in upstream.iter_bytes():
                file_reads.check()
                if cancelled and cancelled():
                    raise InterruptedError('File saving interrupted')
                output.write(block)
                digest.update(block)
                size += len(block)
                if on_bytes:
                    on_bytes(size)
            output.flush()
            os.fsync(output.fileno())
            return {'sha256': digest.hexdigest(), 'size_bytes': size,
                    'content_type': upstream.headers.get('content-type', 'application/octet-stream')}


# Retention uses the streaming sink. In-memory callers keep the simple API.
download_generated_file.to_path = _download_generated_to_path
