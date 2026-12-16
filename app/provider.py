from __future__ import annotations

import hashlib
import logging
import os
import tempfile
import zipfile
from pathlib import Path
from typing import Any, BinaryIO, Iterable
from urllib.parse import unquote

import httpx

from .config import EndpointConfig, ModelConfig
from . import file_transfers
from .file_bundles import MAX_CONTAINER_FILES
from .response_stream import ResumableResponseStream
from .upload_session import UploadSession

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


MAX_FILE_BYTES = file_transfers.MAX_FILE_BYTES
SHARDED_FILE_PREFIX = file_transfers.SHARDED_FILE_PREFIX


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
        return with_options(max_retries=0)
    return client


def _value(value: Any, name: str) -> Any:
    return value.get(name) if isinstance(value, dict) else getattr(value, name, None)


def _upload_bytes(client: Any, endpoint: EndpointConfig, session: UploadSession,
                  handle: BinaryIO, filename: str, size: int) -> str:
    can_split = size > file_transfers.PART_BYTES
    try:
        uploaded = session.send(
            lambda: client.files.create(file=(filename, handle), purpose="assistants"),
            handle, size_bytes=size, fallback_to_parts=can_split,
        )
    except Exception as exc:
        if not can_split or not session.can_retry_as_parts(exc):
            raise
        return file_transfers.upload_parts(client, endpoint, session, handle, filename, size)
    file_id = _value(uploaded, "id")
    if not file_id:
        raise RuntimeError(f"Azure returned no file ID for {filename}")
    return str(file_id)


def upload_file(
    endpoint: EndpointConfig,
    file_path: Path,
    original_name: str,
    *, cache_dir=None, on_progress=None, cancel_event=None,
) -> str:
    session = UploadSession(cache_dir=cache_dir, on_progress=on_progress, cancel_event=cancel_event)
    session.check()
    size = file_path.stat().st_size
    if size > MAX_FILE_BYTES:
        raise ValueError(f"{original_name} exceeds the 512 MB file upload limit. Its local copy is intact.")
    client = make_client(endpoint)
    try:
        upload_client = _without_retries(client)
        try:
            with file_path.open("rb") as handle:
                return _upload_bytes(upload_client, endpoint, session, handle, original_name, size)
        except Exception as exc:
            if not _is_invalid_extension_error(exc):
                raise
            return _upload_file_as_archive(upload_client, endpoint, session, file_path, original_name)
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
    endpoint: EndpointConfig,
    session: UploadSession,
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
        size = archive.tell()
        if size > MAX_FILE_BYTES:
            raise ValueError("The ZIP wrapper exceeds the 512 MB file upload limit. The local file is intact.")
        return _upload_bytes(client, endpoint, session, archive, f"{safe_name}.zip", size)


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
        provider_file_ids = list(dict.fromkeys(provider_file_ids))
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
    create_input_container: Any = None,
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
    return ResumableResponseStream(
        client, arguments, on_diagnostics,
        seed_file_ids=list(dict.fromkeys(provider_file_ids)),
        code_interpreter_memory_limit=code_interpreter_memory_limit,
        create_input_container=create_input_container,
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
