"""Recover the same Azure background response without replaying generation POSTs."""
from __future__ import annotations

import copy
import io
import logging
import os
import re
import threading
import time
import uuid
from types import SimpleNamespace
from typing import Any, Callable

import httpx

from .diagnostics import aggregate_usage, error_details, field, response_details

logger = logging.getLogger("chat.stream")
RELIABILITY_REVISION = "2026-10-26-r8"
TERMINAL_STATUSES = {"completed", "failed", "incomplete", "cancelled"}
DURABLE_START_MODES = {"auto", "always", "never"}


def _nonnegative_env(name: str, default: int) -> int:
    try:
        return max(0, int(os.environ.get(name, str(default))))
    except ValueError:
        return default


def _choice_env(name: str, default: str, allowed: set[str]) -> str:
    value = os.environ.get(name, default).strip().lower()
    return value if value in allowed else default


def _last_code_container(value: Any) -> str | None:
    found = []
    def visit(item):
        if isinstance(item, dict):
            if item.get("type") == "code_interpreter_call" and item.get("container_id"):
                found.append(str(item["container_id"]))
            for child in item.values():
                visit(child)
        elif isinstance(item, list):
            for child in item:
                visit(child)
    raw = value if isinstance(value, dict) else (value.model_dump() if value is not None else {})
    visit(raw)
    return found[-1] if found else None


def _raw(value: Any) -> Any:
    if isinstance(value, dict):
        return copy.deepcopy(value)
    dump = getattr(value, "model_dump", None)
    if callable(dump):
        return dump()
    return value


def _output_text(items: list[dict[str, Any]]) -> str:
    chunks: list[str] = []
    for item in items:
        if item.get("type") != "message":
            continue
        for content in item.get("content") or []:
            if isinstance(content, dict) and content.get("type") == "output_text":
                chunks.append(str(content.get("text") or ""))
    return "".join(chunks)


_SANDBOX_PATH_RE = re.compile(r"(?:sandbox:)?(/mnt/data/[^\s)\]>'\"`]+)")


def _sandbox_paths(text: str) -> list[str]:
    """Return unique /mnt/data paths mentioned in streamed assistant text."""
    seen: set[str] = set()
    paths: list[str] = []
    for match in _SANDBOX_PATH_RE.finditer(text or ""):
        path = match.group(1).rstrip(".,;:")
        if path and path not in seen:
            seen.add(path)
            paths.append(path)
    return paths


def _assistant_replay_text(items: list[dict[str, Any]], streamed_text: str) -> str:
    """Build an Azure-safe assistant transcript for timeout recovery.

    OpenAI's native Responses schema can replay response output items, but the
    Azure endpoint used by this application has rejected output-only fields on
    those objects (for example ``input[n].status``).  A plain assistant message
    is accepted by both APIs and preserves the user-visible progress without
    feeding provider response objects back as request input.
    """
    completed_text = _output_text(items)
    if streamed_text:
        # Streaming can include a final partial assistant paragraph that never
        # became response.output_item.done before a provider timeout.
        if completed_text and streamed_text.startswith(completed_text):
            return streamed_text
        if completed_text and completed_text not in streamed_text:
            return completed_text + streamed_text
        return streamed_text
    return completed_text


class LocalPartialResponse:
    """Replayable output observed before a provider-terminal timeout.

    Azure can return a failed terminal Response with an empty output array even
    after thousands of streamed events. Keep the completed streamed output
    items as a synthetic response so they can both be replayed as context and
    merged into the final saved response after a successful continuation.
    """

    def __init__(self, response_id: str, items: list[dict[str, Any]], model: str | None = None,
                 streamed_text: str = "") -> None:
        self.id = response_id
        self.status = "incomplete"
        self.output = copy.deepcopy(items)
        completed_text = _output_text(self.output)
        self.output_text = streamed_text or completed_text
        extra_text = streamed_text
        if completed_text and streamed_text.startswith(completed_text):
            extra_text = streamed_text[len(completed_text):]
        elif streamed_text == completed_text:
            extra_text = ""
        if extra_text:
            # This synthetic item is only for the locally combined response so
            # streamed text and sandbox links are not lost when Azure's failed
            # terminal object contains output=[]. It is not replayed as a raw
            # provider output item in the continuation request.
            self.output.append({
                "type": "message", "role": "assistant", "status": "completed",
                "content": [{"type": "output_text", "text": extra_text, "annotations": []}],
            })
        self.model = model

    def model_dump(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "status": self.status,
            "model": self.model,
            "output": copy.deepcopy(self.output),
            "usage": None,
        }


class CombinedResponse:
    def __init__(self, responses: list[Any], final_response: Any) -> None:
        self._responses = [*responses, final_response]
        self._final = final_response
        self.id = field(final_response, "id", "")
        self.output_text = "".join(str(field(r, "output_text", "") or "") for r in self._responses)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._final, name)

    def model_dump(self) -> dict[str, Any]:
        raw = dict(self._final.model_dump())
        raw["output"] = [item for r in self._responses for item in r.model_dump().get("output", [])]
        raw["usage"] = aggregate_usage([response_details(r) for r in self._responses])
        return raw


class ResumableResponseStream:
    """Stream a stored response, with polling as a recovery fallback.

    A provider-terminal failure is never blindly retried. Once Azure has
    definitively marked a stored response terminal failed, one bounded successor
    may continue from observed work. Code Interpreter failures cross a fresh
    checkpoint-seeded container boundary so later work does not depend on a
    stale sandbox.

    Text and web-only requests can use background streaming. File-producing
    requests use foreground streaming to preserve file publication, and fall
    back to status polling by their stored ID if the connection is lost.
    Azure only permits a background stream to be resumed when the
    original creation request used stream=true. If that stream disconnects
    after exposing its response ID, the same response is resumed or polled by
    ID. The generation POST is never repeated automatically when its outcome is
    uncertain.
    """

    def __init__(self, client: Any, arguments: dict[str, Any],
                 on_diagnostics: Callable[[dict[str, Any]], None] | None = None, *,
                 seed_file_ids: list[str] | None = None,
                 code_interpreter_memory_limit: str = "4g",
                 create_input_container: Callable[..., Any] | None = None) -> None:
        self.client = client
        self.create_input_container = create_input_container
        self.base_arguments = dict(arguments)
        self._include = list(arguments.get("include") or [])
        self._pending_arguments: dict[str, Any] | None = dict(arguments)
        self.current_stream: Any | None = None
        self.current_iterator: Any | None = None
        self.response_id: str | None = None
        self.sequence_number: int | None = None
        self.last_response: Any | None = None
        self.terminal = False
        self.closed = False
        self._stop = threading.Event()
        self._cancel_requested = threading.Event()
        self._lock = threading.RLock()
        self._polling = False
        self.resume_failures = 0
        self.stream_attach_failures = 0
        self.continuations = 0
        self.timeout_continuations = 0
        self.provider_failure_continuations = 0
        self.container_rollovers = 0
        self.failure_container_rollovers = 0
        self.prior_responses: list[Any] = []
        self.seed_file_ids = list(dict.fromkeys(seed_file_ids or []))
        self.code_interpreter_memory_limit = (
            code_interpreter_memory_limit
            if code_interpreter_memory_limit in {"1g", "4g", "16g", "64g"}
            else "4g"
        )
        self._current_arguments: dict[str, Any] = dict(arguments)
        self._segment_items: list[dict[str, Any]] = []
        self._segment_item_keys: set[str] = set()
        self._segment_text = ""
        self._timeout_fallback_arguments: dict[str, Any] | None = None
        self._last_rollover_checkpoint_source: dict[str, Any] | None = None
        self.max_resume_attempts = _nonnegative_env("APP_STREAM_RESUME_ATTEMPTS", 60)
        self.recovery_seconds = _nonnegative_env("APP_RESPONSE_RECOVERY_SECONDS", 900)
        self.max_continuations = _nonnegative_env("APP_MAX_AUTO_CONTINUATIONS", 1)
        # A provider-side long-run timeout is different from an uncertain POST:
        # Azure has explicitly marked the stored response failed. One bounded
        # continuation is safe because we replay only output items that were
        # already observed as complete, rather than resubmitting the unknown POST.
        self.max_timeout_continuations = _nonnegative_env("APP_MAX_TIMEOUT_CONTINUATIONS", 1)
        self.max_provider_failure_continuations = _nonnegative_env("APP_MAX_PROVIDER_FAILURE_CONTINUATIONS", 1)
        self.max_container_rollovers = _nonnegative_env("APP_MAX_CONTAINER_ROLLOVERS", 1)
        self.durable_start_mode = _choice_env(
            "APP_DURABLE_START_MODE", "auto", DURABLE_START_MODES
        )
        self.durable_start_max_output_tokens = _nonnegative_env(
            "APP_DURABLE_START_MAX_OUTPUT_TOKENS", 65536
        )
        self._on_diagnostics = on_diagnostics
        self._diagnostics: dict[str, Any] = {
            "responses": [], "requests": [], "transport_errors": [],
            "reliability_revision": RELIABILITY_REVISION,
            "continuations": 0, "timeout_continuations": 0,
            "provider_failure_continuations": 0,
            "container_rollovers": 0,
            "failure_container_rollovers": 0,
            "reconnects": 0, "mode": "stream",
            "live_stream_attaches": 0,
            "start_mode": None,
            "durable_start_mode": self.durable_start_mode,
            "durable_start_max_output_tokens": self.durable_start_max_output_tokens,
            "max_auto_continuations": self.max_continuations,
            "max_timeout_continuations": self.max_timeout_continuations,
            "max_provider_failure_continuations": self.max_provider_failure_continuations,
            "max_container_rollovers": self.max_container_rollovers,
            "timeout_replay_mode": "azure_safe_assistant_transcript",
            "terminal_server_error_recovery": "fresh_container_checkpoint_rollover",
            "timeout_recovery": "fresh_container_checkpoint_rollover",
            "failure_checkpoint_strategy": "backend_commit_then_latest_published",
            "container_overflow_recovery": "fresh_container_with_latest_checkpoint",
            "timeout_replay_fallbacks": 0,
            "create_retries": 0,
            "request_counts": {},
            "file_execution_mode": (
                'foreground' if arguments.get('background') is False else 'background'
            ) if any(field(tool, 'type') == 'code_interpreter'
                     for tool in arguments.get('tools', [])) else None,
        }
        if self._include:
            self._diagnostics["include"] = list(self._include)

    @classmethod
    def resume_existing(cls, client, response_id, *, on_diagnostics=None, diagnostics=None):
        stream = cls(client, {}, on_diagnostics)
        stream._pending_arguments = None
        stream.response_id = response_id
        stream._polling = True
        stream.max_continuations = 0  # Attaching must never create paid work.
        stream.max_timeout_continuations = 0
        stream.max_provider_failure_continuations = 0
        stream.max_container_rollovers = 0
        stream._include = list((diagnostics or {}).get("include") or [])
        if not stream._include and bool((diagnostics or {}).get("code_interpreter")):
            stream._include = ["code_interpreter_call.outputs"]
        if diagnostics:
            for key in stream._diagnostics:
                if key in diagnostics:
                    stream._diagnostics[key] = copy.deepcopy(diagnostics[key])
            if diagnostics.get('file_execution_mode') == 'foreground':
                stream._current_arguments['background'] = False
        stream._diagnostics["mode"] = "polling after restart"
        return stream

    def __iter__(self) -> "ResumableResponseStream":
        return self

    def current_container_id(self) -> str | None:
        with self._lock:
            return (
                _last_code_container({"output": self._segment_items})
                or self._tool_container(self._current_arguments)
                or self._tool_container(self.base_arguments)
            )

    def diagnostics(self) -> dict[str, Any]:
        with self._lock:
            result = copy.deepcopy(self._diagnostics)
            result.update(response_id=self.response_id, sequence_number=self.sequence_number,
                          continuations=self.continuations,
                          timeout_continuations=self.timeout_continuations,
                          provider_failure_continuations=self.provider_failure_continuations,
                          container_rollovers=self.container_rollovers,
                          failure_container_rollovers=self.failure_container_rollovers)
            result["usage"] = aggregate_usage(result["responses"])
            return result

    def _notify(self) -> None:
        if self._on_diagnostics:
            try:
                self._on_diagnostics(self.diagnostics())
            except Exception:
                # A diagnostic write failure must not trigger a second request.
                logger.warning("Could not persist request diagnostics", exc_info=True)

    def _request_client(self, *, short: bool = False) -> Any:
        # SDK retries can duplicate a POST whose outcome is unknown. Recovery
        # here is exclusively GET against the ID of the original response.
        options: dict[str, Any] = {"max_retries": 0}
        if short:
            options["timeout"] = httpx.Timeout(60.0, connect=15.0)
        return self.client.with_options(**options)

    def _record_http(self, value: Any, operation: str, client_request_id: str | None = None) -> None:
        response = field(value, "response")
        headers = field(response, "headers", {}) or {}
        row: dict[str, Any] = {"operation": operation, "at": time.time()}
        if client_request_id:
            row["client_request_id"] = client_request_id
        for key in ("x-request-id", "apim-request-id", "x-ms-request-id", "x-ms-region"):
            if headers.get(key):
                row[key] = headers[key]
        if field(value, "_request_id"):
            row["x-request-id"] = field(value, "_request_id")
        if field(response, "status_code"):
            row["http_status"] = field(response, "status_code")
        self._diagnostics["requests"].append(row)
        counts = self._diagnostics['request_counts']
        counts[operation] = counts.get(operation, 0) + 1
        if operation == "create_started":
            self._diagnostics.update(phase="submitting_response", response_create_started=True)
        requests = self._diagnostics["requests"]
        self._diagnostics["requests"] = (
            [r for r in requests if r["operation"].startswith("create")]
            + [r for r in requests if not r["operation"].startswith("create")][-100:]
        )
        self._notify()

    def _remember(self, response: Any) -> None:
        if response is None:
            return
        self.last_response = response
        details = response_details(response)
        if details.get("id"):
            if self.response_id != details['id']:
                self._diagnostics.pop('provider_terminal_at', None)
            self.response_id = details["id"]
            self._diagnostics["phase"] = "receiving_response"
            rows = self._diagnostics["responses"]
            previous = next((r for r in rows if r.get("id") == self.response_id), None)
            now = time.time()
            if previous is None:
                details['first_observed_at'] = now
                details['last_changed_at'] = now
                rows.append(details)
            elif any(previous.get(key) != value for key, value in details.items()):
                previous.update(details)
                previous['last_changed_at'] = now
            else:
                return
            if details.get('status') in TERMINAL_STATUSES:
                self._diagnostics['provider_terminal_at'] = now
                self._diagnostics['phase'] = 'saving_files'
        self._notify()

    def _remember_completed_item(self, item: Any) -> None:
        raw = _raw(item)
        if not isinstance(raw, dict):
            return
        item_id = raw.get("id")
        key = str(item_id) if item_id else repr(raw)
        if key in self._segment_item_keys:
            return
        self._segment_item_keys.add(key)
        self._segment_items.append(raw)

    @staticmethod
    def _is_container_file_overflow(response: Any) -> bool:
        if field(response, "status") != "failed":
            return False
        detail = error_details(field(response, "error") or response)
        message = str(detail.get("message") or "").lower()
        code = str(detail.get("code") or "").lower()
        return (
            code == "array_above_max_length"
            and "container" in message
            and "too many files" in message
        ) or ("container has too many files" in message)

    @staticmethod
    def _tool_container(arguments: dict[str, Any]) -> str | None:
        for tool in arguments.get("tools") or []:
            if tool.get("type") == "code_interpreter" and isinstance(tool.get("container"), str):
                return tool["container"]
        return None

    @staticmethod
    def _container_file_citations(value: Any) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        def visit(item: Any) -> None:
            if isinstance(item, dict):
                if item.get("type") == "container_file_citation" and item.get("file_id"):
                    found.append(item)
                for child in item.values():
                    visit(child)
            elif isinstance(item, list):
                for child in item:
                    visit(child)
        visit(value)
        return found

    @staticmethod
    def _container_file_row(item: Any) -> dict[str, Any]:
        path = str(field(item, "path", "") or "")
        return {
            "file_id": str(field(item, "id", "") or ""),
            "path": path,
            "filename": path.rsplit("/", 1)[-1] if path else "",
            "bytes": field(item, "bytes"),
            "created_at": field(item, "created_at"),
            "source": str(field(item, "source", "") or ""),
        }

    def _recent_container_files(self, container_id: str | None, *, max_pages: int = 8) -> list[dict[str, Any]]:
        """Read recent container-file metadata without touching file bytes.

        The Container Files API is the provider's authoritative list of files that
        are actually downloadable.  This intentionally does not trust paths that
        merely appeared in assistant text.
        """
        if not container_id:
            return []
        client = self._request_client(short=True)
        listing = client.containers.files.list(container_id, limit=100, order="desc")
        rows: list[dict[str, Any]] = []
        pages = getattr(listing, "iter_pages", None)
        if callable(pages):
            for page_index, page in enumerate(pages()):
                if page_index >= max_pages:
                    break
                data = field(page, "data")
                values = data if data is not None else page
                try:
                    iterator = iter(values)
                except TypeError:
                    iterator = iter(())
                for item in iterator:
                    row = self._container_file_row(item)
                    if row["file_id"]:
                        rows.append(row)
            return rows
        data = field(listing, "data")
        values = data if data is not None else listing
        try:
            iterator = iter(values)
        except TypeError:
            iterator = iter(())
        for item in iterator:
            row = self._container_file_row(item)
            if row["file_id"]:
                rows.append(row)
        return rows

    def _checkpoint_citations_across_segments(self) -> list[dict[str, Any]]:
        values: list[Any] = [{"output": self._segment_items}]
        for response in self.prior_responses:
            try:
                values.append(response.model_dump())
            except Exception:
                continue
        found: list[dict[str, Any]] = []
        for value in values:
            for citation in self._container_file_citations(value):
                name = str(citation.get("filename") or citation.get("path") or "")
                if "checkpoint" in name.lower() and name.lower().endswith(".zip"):
                    found.append(citation)
        return found

    def _latest_published_checkpoint(self, container_id: str | None) -> dict[str, Any] | None:
        """Return the newest provider-published checkpoint, never a text-only path."""
        if not container_id:
            return None
        try:
            rows = self._recent_container_files(container_id)
        except Exception as exc:
            self._diagnostics["checkpoint_inventory_error"] = error_details(exc)
            rows = []
        candidates = [row for row in rows
                      if row.get("source") != "user"
                      and "checkpoint" in str(row.get("filename") or "").lower()
                      and str(row.get("filename") or "").lower().endswith(".zip")]
        if candidates:
            candidates.sort(key=lambda row: float(row.get("created_at") or 0), reverse=True)
            row = candidates[0]
            return {
                "container_id": container_id,
                "file_id": row["file_id"],
                "filename": row["filename"],
                "path": row.get("path"),
                "expected_bytes": row.get("bytes"),
                "created_at": row.get("created_at"),
                "origin": row.get("source"),
            }
        # A citation remains useful if listing is temporarily unavailable.
        citations = [row for row in self._checkpoint_citations_across_segments()
                     if str(row.get("container_id") or "") == str(container_id)]
        return dict(citations[-1]) if citations else None

    def _download_container_file_bytes(self, container_id: str, file_id: str) -> bytes:
        client = self._request_client(short=True)
        with client.containers.files.content.with_streaming_response.retrieve(
            file_id=file_id, container_id=container_id
        ) as upstream:
            payload = bytearray()
            for block in upstream.iter_bytes():
                payload.extend(block)
            return bytes(payload)

    def _commit_backend_recovery_checkpoint(self, container_id: str | None) -> tuple[bytes | None, str | None, dict[str, Any] | None]:
        """Commit one provider-visible recovery ZIP before abandoning a failed sandbox.

        The main model has repeatedly announced checkpoint paths that never existed.
        A terminal provider failure is therefore treated as a hard persistence
        boundary.  This tiny sidecar turn runs only after the original stored
        response is definitively terminal, so it cannot race the main response.
        """
        if not container_id:
            return None, None, None
        model = self._current_arguments.get("model") or self.base_arguments.get("model")
        if not model:
            return None, None, None
        token = uuid.uuid4().hex[:12]
        target_name = f"__chat_recovery_checkpoint_{token}.zip"
        target_path = f"/mnt/data/{target_name}"
        try:
            before = {row["file_id"] for row in self._recent_container_files(container_id)}
        except Exception:
            before = set()
        prompt = (
            "Recovery checkpoint commit only. Do not continue the user's analysis and do not use web search. "
            f"Using Code Interpreter in the existing container, create exactly {target_path}. "
            "Package the current recoverable WORK PRODUCT needed to resume this task: modified source/code, notebooks, "
            "small configs, manifests, generated intermediate artifacts that matter, and a short RECOVERY_STATE.txt explaining "
            "what has been completed and what remains. Exclude unchanged large input datasets/archives, caches, virtual "
            "environments, node_modules, __pycache__, disposable extraction trees, and prior checkpoint ZIPs. Do not create "
            "a temporary directory full of copies; stream files directly into one ZIP. Close it, reopen it, verify it is a "
            "nonempty regular file, run a ZIP integrity test, then link ONLY that exact path."
        )
        try:
            client = self.client.with_options(
                max_retries=0, timeout=httpx.Timeout(180.0, connect=15.0)
            )
            result = client.responses.create(
                model=model,
                input=prompt,
                tools=[{"type": "code_interpreter", "container": container_id}],
                tool_choice="required",
                text={"verbosity": "low"},
                max_output_tokens=4096,
                store=True,
                include=["code_interpreter_call.outputs"],
            )
            status = str(field(result, "status", "completed") or "completed")
            if status not in {"completed", ""}:
                raise RuntimeError(f"Recovery checkpoint response ended with status {status!r}.")
            raw = _raw(result)
            candidates: list[dict[str, Any]] = []
            for citation in self._container_file_citations(raw):
                name = str(citation.get("filename") or citation.get("path") or "").rsplit("/", 1)[-1]
                if name == target_name or name.endswith("-" + target_name):
                    candidates.append({
                        "container_id": str(citation.get("container_id") or container_id),
                        "file_id": str(citation.get("file_id") or ""),
                        "filename": name,
                        "path": citation.get("path") or citation.get("sandbox_path"),
                    })
            rows = self._recent_container_files(container_id)
            exact = [row for row in rows if row.get("path") == target_path
                     or row.get("filename") == target_name
                     or str(row.get("filename") or "").endswith("-" + target_name)]
            if exact:
                candidates.extend({
                    "container_id": container_id,
                    "file_id": row["file_id"],
                    "filename": row["filename"],
                    "path": row.get("path"),
                    "expected_bytes": row.get("bytes"),
                } for row in exact)
            # If Azure provider-prefixes the path and omits the annotation, the
            # sidecar was instructed to create exactly one new ZIP. A unique new
            # assistant ZIP is therefore a safe identity match.
            if not candidates:
                delta = [row for row in rows if row["file_id"] not in before
                         and row.get("source") != "user"
                         and str(row.get("filename") or "").lower().endswith(".zip")]
                if len(delta) == 1:
                    row = delta[0]
                    candidates.append({
                        "container_id": container_id,
                        "file_id": row["file_id"],
                        "filename": row["filename"],
                        "path": row.get("path"),
                        "expected_bytes": row.get("bytes"),
                    })
            unique = {(row.get("container_id"), row.get("file_id")): row for row in candidates
                      if row.get("container_id") and row.get("file_id")}
            if len(unique) != 1:
                raise FileNotFoundError("Azure did not publish the backend recovery checkpoint as one downloadable file.")
            source = dict(next(iter(unique.values())))
            payload = self._download_container_file_bytes(source["container_id"], source["file_id"])
            if not payload:
                raise ValueError("Backend recovery checkpoint downloaded as zero bytes.")
            self._diagnostics["failure_checkpoint_commit"] = {
                "status": "saved",
                "container_id": container_id,
                "response_id": field(result, "id"),
                "checkpoint_name": target_name,
                "provider_file_id": source.get("file_id"),
                "bytes": len(payload),
            }
            return payload, target_name, source
        except Exception as exc:
            self._diagnostics["failure_checkpoint_commit"] = {
                "status": "failed",
                "container_id": container_id,
                **error_details(exc),
            }
            return None, None, None

    def _copy_latest_checkpoint_to_fresh_container(
        self,
        old_container_id: str | None,
        *,
        commit_recovery: bool = False,
        reason: str = "container_file_limit",
    ) -> tuple[str, str | None]:
        """Create a clean CI container seeded with inputs plus one verified checkpoint.

        For provider-terminal failures we first ask the still-live old sandbox to
        commit one compact recovery ZIP and download it immediately. If that
        commit cannot be published, fall back only to the newest provider-published
        checkpoint. Text-only /mnt/data links are never treated as checkpoint state.
        """
        checkpoint_bytes: bytes | None = None
        checkpoint_name: str | None = None
        checkpoint_file_id: str | None = None
        checkpoint_container_id: str | None = old_container_id
        checkpoint_source = "none"

        if commit_recovery and old_container_id:
            checkpoint_bytes, checkpoint_name, source = self._commit_backend_recovery_checkpoint(old_container_id)
            if checkpoint_bytes and source:
                checkpoint_file_id = str(source.get("file_id") or "") or None
                checkpoint_container_id = str(source.get("container_id") or old_container_id)
                checkpoint_source = "backend_commit"

        if not checkpoint_bytes and old_container_id:
            latest = self._latest_published_checkpoint(old_container_id)
            if latest:
                checkpoint_file_id = str(latest.get("file_id") or "") or None
                checkpoint_name = str(latest.get("filename") or latest.get("path") or "checkpoint.zip").split("/")[-1]
                checkpoint_container_id = str(latest.get("container_id") or old_container_id or "") or None
                if checkpoint_file_id and checkpoint_container_id:
                    try:
                        payload = self._download_container_file_bytes(checkpoint_container_id, checkpoint_file_id)
                        if payload:
                            checkpoint_bytes = payload
                            checkpoint_source = "latest_published"
                    except Exception as exc:
                        self._diagnostics["container_rollover_checkpoint_download_error"] = error_details(exc)

        client = self._request_client(short=True)
        create_kwargs: dict[str, Any] = {
            "name": f"chat-rollover-{uuid.uuid4().hex[:12]}",
            "memory_limit": self.code_interpreter_memory_limit,
        }
        if self.seed_file_ids:
            create_kwargs["file_ids"] = list(self.seed_file_ids)
        if self.create_input_container:
            create_kwargs.setdefault("file_ids", [])
            created = self.create_input_container(client, **create_kwargs)
        else:
            created = client.containers.create(**create_kwargs)
        fresh_id = str(field(created, "id", "") or "")
        if not fresh_id:
            raise RuntimeError("Azure created no fresh Code Interpreter container for recovery.")

        uploaded_id = None
        uploaded_name = checkpoint_name
        self._last_rollover_checkpoint_source = None
        if checkpoint_bytes and checkpoint_name:
            # Normalize the name so provider-prefixed cfile names from the old
            # sandbox do not become increasingly nested prefixes after rollovers.
            uploaded_name = checkpoint_name
            if "__chat_recovery_checkpoint_" in checkpoint_name:
                uploaded_name = checkpoint_name[checkpoint_name.index("__chat_recovery_checkpoint_"):]
            uploaded = client.containers.files.create(
                fresh_id, file=(uploaded_name, io.BytesIO(checkpoint_bytes))
            )
            uploaded_id = field(uploaded, "id")
            if uploaded_id:
                self._last_rollover_checkpoint_source = {
                    "type": "container_file_citation",
                    "container_id": fresh_id,
                    "file_id": str(uploaded_id),
                    "filename": uploaded_name,
                    "sandbox_path": f"/mnt/data/{uploaded_name}",
                }

        self._diagnostics["container_rollover"] = {
            "reason": reason,
            "old_container_id": old_container_id,
            "new_container_id": fresh_id,
            "seed_file_count": len(self.seed_file_ids),
            "checkpoint_source": checkpoint_source,
            "checkpoint_name": uploaded_name,
            "checkpoint_bytes": len(checkpoint_bytes or b""),
            "checkpoint_file_id": checkpoint_file_id,
            "fresh_checkpoint_file_id": uploaded_id,
        }
        return fresh_id, uploaded_name if checkpoint_bytes else None

    def _container_overflow_continuation_arguments(self, response: Any) -> dict[str, Any] | None:
        if not self.response_id or not (self._segment_items or self._segment_text):
            return None
        old_container_id = (
            _last_code_container({"output": self._segment_items})
            or self._tool_container(self._current_arguments)
            or self._tool_container(self.base_arguments)
        )
        fresh_container_id, checkpoint_name = self._copy_latest_checkpoint_to_fresh_container(old_container_id)
        continuation = copy.deepcopy(self._current_arguments or self.base_arguments)
        history = self._input_items(continuation.get("input"))
        replay_text = _assistant_replay_text(self._segment_items, self._segment_text)
        if replay_text:
            history.append({"role": "assistant", "content": replay_text})
        linked_paths = _sandbox_paths(replay_text)
        checkpoint_note = (
            f" The latest verified checkpoint copied into the new sandbox is /mnt/data/{checkpoint_name}."
            if checkpoint_name else
            " No verified checkpoint could be copied, so reconstruct only what is necessary from the original inputs and the streamed progress above."
        )
        missing = ", ".join(linked_paths[-10:])
        missing_note = (
            " Previously announced output paths include: " + missing +
            ". Recreate any of those that were not actually written before continuing."
            if missing else ""
        )
        history.append({
            "role": "user",
            "content": (
                "Azure stopped the previous response because its Code Interpreter container exceeded the 1000-file hard limit. "
                "Continue the original task in this NEW clean container. Do not repeat completed analysis. "
                "Never extract an archive wholesale or create large temporary trees. Inspect archive member lists in place, "
                "read members directly with zipfile/tarfile where possible, extract only a small working set, delete disposable "
                "temporary files immediately, and keep the container comfortably below 700 files."
                + checkpoint_note + missing_note
            ),
        })
        continuation["input"] = history
        continuation["tools"] = copy.deepcopy(continuation.get("tools", []))
        for tool in continuation["tools"]:
            if tool.get("type") == "code_interpreter":
                tool["container"] = fresh_container_id
        # Never chain from the terminally failed overflow response. Preserve the
        # original parent, if any, that was already present in current arguments.
        return continuation

    def _fresh_container_after_failed_reuse_arguments(self) -> dict[str, Any] | None:
        """Continue an already-salvaged segment when its old CI container cannot be reused."""
        if not (self._segment_items or self._segment_text):
            return None
        old_container_id = (
            _last_code_container({"output": self._segment_items})
            or self._tool_container(self._current_arguments)
            or self._tool_container(self.base_arguments)
        )
        fresh_container_id, checkpoint_name = self._copy_latest_checkpoint_to_fresh_container(old_container_id)
        continuation = copy.deepcopy(self._current_arguments or self.base_arguments)
        history = self._input_items(continuation.get("input"))
        replay_text = _assistant_replay_text(self._segment_items, self._segment_text)
        if replay_text:
            history.append({"role": "assistant", "content": replay_text})
        checkpoint_note = (
            f" The latest verified checkpoint copied into the new sandbox is /mnt/data/{checkpoint_name}."
            if checkpoint_name else
            " No checkpoint could be copied from the old sandbox, so reconstruct only the minimum necessary state from the original inputs and streamed progress."
        )
        history.append({
            "role": "user",
            "content": (
                "The previous Azure response had already failed, and Azure would not let the automatic continuation reuse its old Code Interpreter container. "
                "Continue the original task in this NEW clean container. Do not redo completed analysis. Inspect the original inputs and any copied checkpoint first, then finish the remaining work."
                + checkpoint_note
            ),
        })
        continuation["input"] = history
        continuation["tools"] = copy.deepcopy(continuation.get("tools", []))
        for tool in continuation["tools"]:
            if tool.get("type") == "code_interpreter":
                tool["container"] = fresh_container_id
        self._diagnostics["failed_reuse_rollover"] = {
            "old_container_id": old_container_id,
            "new_container_id": fresh_container_id,
            "checkpoint_name": checkpoint_name,
        }
        return continuation

    def _rollover_status_event(self, label: str) -> Any:
        source = self._last_rollover_checkpoint_source
        self._last_rollover_checkpoint_source = None
        return SimpleNamespace(type="app.status", label=label, annotation=source)

    def _failure_rollover_continuation_arguments(
        self, response: Any, *, failure_description: str
    ) -> dict[str, Any] | None:
        """Continue a terminal provider failure in a new checkpoint-seeded sandbox."""
        if not self.response_id or not (self._segment_items or self._segment_text):
            return None
        old_container_id = (
            _last_code_container({"output": self._segment_items})
            or self._tool_container(self._current_arguments)
            or self._tool_container(self.base_arguments)
        )
        if not old_container_id:
            # Non-Code-Interpreter requests still use the safe transcript replay.
            return self._timeout_continuation_arguments(
                response, failure_description=failure_description
            )

        fresh_container_id, checkpoint_name = self._copy_latest_checkpoint_to_fresh_container(
            old_container_id,
            commit_recovery=True,
            reason="provider_terminal_failure",
        )
        self.failure_container_rollovers += 1
        self._diagnostics["failure_container_rollovers"] = self.failure_container_rollovers

        continuation = copy.deepcopy(self._current_arguments or self.base_arguments)
        history = self._input_items(continuation.get("input"))
        replay_text = _assistant_replay_text(self._segment_items, self._segment_text)
        if replay_text:
            history.append({"role": "assistant", "content": replay_text})
        linked_paths = _sandbox_paths(replay_text)
        checkpoint_note = (
            f" The backend committed and copied a verified recovery checkpoint into the new sandbox at /mnt/data/{checkpoint_name}. "
            "Inspect that ZIP first and resume from it."
            if checkpoint_name else
            " No provider-published checkpoint could be recovered, so reconstruct only the minimum missing state from the original inputs and the streamed progress above."
        )
        missing_note = ""
        if linked_paths:
            missing_note = (
                " Earlier assistant text mentioned these sandbox paths: "
                + ", ".join(linked_paths[-12:])
                + ". Treat those names as claims, not facts. Do not say any of them exists until you have created and verified the exact file in a completed Code Interpreter call."
            )
        history.append({
            "role": "user",
            "content": (
                f"The previous Azure response {failure_description}. Continue the original task in this NEW clean Code Interpreter sandbox. "
                "Do not redo completed research unnecessarily. Preserve correctness over speed. "
                "For every future checkpoint or final artifact: create the exact file first, close it, reopen it, verify nonzero bytes (and ZIP integrity when applicable), and only then mention or link its /mnt/data path. "
                "Never preannounce a future checkpoint filename."
                + checkpoint_note + missing_note
            ),
        })
        continuation["input"] = history
        continuation["tools"] = copy.deepcopy(continuation.get("tools", []))
        for tool in continuation["tools"]:
            if tool.get("type") == "code_interpreter":
                tool["container"] = fresh_container_id

        # Keep the schema-minimal retry on the SAME fresh sandbox. A definite
        # 400 input-schema rejection proves no continuation work started.
        fallback = copy.deepcopy(self._current_arguments or self.base_arguments)
        fallback_history = self._input_items(fallback.get("input"))
        fallback_history.append({
            "role": "user",
            "content": (
                f"The previous Azure response {failure_description}. Continue the original task in the new Code Interpreter workspace. "
                "Inspect the recovery checkpoint and original inputs first. Do not reference a sandbox file until you have actually created and verified it."
                + checkpoint_note
            ),
        })
        fallback["input"] = fallback_history
        fallback["tools"] = copy.deepcopy(fallback.get("tools", []))
        for tool in fallback["tools"]:
            if tool.get("type") == "code_interpreter":
                tool["container"] = fresh_container_id
        self._timeout_fallback_arguments = fallback
        self._diagnostics["failure_rollover"] = {
            "old_container_id": old_container_id,
            "new_container_id": fresh_container_id,
            "checkpoint_name": checkpoint_name,
            "referenced_sandbox_paths": linked_paths,
        }
        return continuation

    @staticmethod
    def _is_provider_timeout(response: Any) -> bool:
        if field(response, "status") != "failed":
            return False
        detail = error_details(field(response, "error") or response)
        message = str(detail.get("message") or "").lower()
        code = str(detail.get("code") or "").lower()
        return "timed out" in message or "timeout" in message or code in {
            "timeout", "request_timeout"
        }

    @staticmethod
    def _is_recoverable_terminal_server_error(response: Any) -> bool:
        """A stored response that Azure has definitively marked failed may be continued safely.

        This is intentionally narrower than transport retry logic.  We never resubmit an
        uncertain POST.  The response must already be terminal ``failed`` and carry a
        provider/internal server error code.
        """
        if field(response, "status") != "failed":
            return False
        detail = error_details(field(response, "error") or response)
        code = str(detail.get("code") or "").strip().lower()
        return code in {"server_error", "internal_error", "internal_server_error"}

    @staticmethod
    def _is_container_unusable_rejection(error: Any) -> bool:
        detail = error_details(error)
        status = field(error, "status_code") or detail.get("http_status")
        code = str(detail.get("code") or "").strip().lower()
        message = str(detail.get("message") or "").strip().lower()
        if status != 400:
            return False
        return (
            code == "array_above_max_length"
            or "container is expired" in message
            or "container has too many files" in message
            or "too many files" in message and "container" in message
        )

    @staticmethod
    def _input_items(value: Any) -> list[Any]:
        if value is None:
            return []
        if isinstance(value, list):
            return copy.deepcopy(value)
        # A string input is shorthand for a user message. Convert it to the
        # explicit item form before appending replayed response output items.
        return [{"role": "user", "content": str(value)}]

    def _timeout_continuation_arguments(self, response: Any, *, failure_description: str = "timed out") -> dict[str, Any] | None:
        if not self.response_id or not (self._segment_items or self._segment_text):
            return None
        continuation = copy.deepcopy(self._current_arguments or self.base_arguments)
        history = self._input_items(continuation.get("input"))
        replay_text = _assistant_replay_text(self._segment_items, self._segment_text)
        if replay_text:
            # Deliberately replay as the simple message-input form. Do not put
            # raw response.output_item.done dictionaries into Azure request
            # input. Azure has rejected output-only fields such as ``status``
            # even though the public OpenAI Responses schema can normalize
            # those objects for stateless replay.
            history.append({"role": "assistant", "content": replay_text})

        linked_paths = _sandbox_paths(replay_text)
        missing_file_instruction = ""
        if linked_paths:
            quoted = ", ".join(linked_paths[:20])
            missing_file_instruction = (
                " The earlier streamed assistant text referenced these /mnt/data paths: "
                f"{quoted}. Before doing more analysis, inspect the attached Code Interpreter "
                "container and verify every referenced path that was intended as a checkpoint. "
                "If a checkpoint path was announced but was never actually written, create a "
                "recovery checkpoint at that exact path from the current recoverable project "
                "state, verify it is a nonempty regular file, and only then continue."
            )
        history.append({
            "role": "user",
            "content": (
                f"The provider {failure_description} before the original task finished. Continue from the "
                "completed work above and finish the original request. Do not repeat completed "
                "analysis or recreate files that already exist unless needed to finish the task."
                + missing_file_instruction
            ),
        })
        continuation["input"] = history

        # Keep a schema-minimal fallback ready. A 400 validation rejection is
        # definitive evidence that Azure did not start a paid continuation, so
        # one retry with only ordinary message inputs is safe. This fallback
        # intentionally drops the assistant transcript if Azure ever tightens
        # its accepted input schema further.
        fallback = copy.deepcopy(self._current_arguments or self.base_arguments)
        fallback_history = self._input_items(fallback.get("input"))
        fallback_history.append({
            "role": "user",
            "content": (
                f"The previous Azure response {failure_description} after substantial work. Continue the "
                "original request from the existing Code Interpreter workspace. Inspect /mnt/data "
                "and existing checkpoints first so completed work is not repeated."
                + missing_file_instruction
            ),
        })
        fallback["input"] = fallback_history

        # Do not chain from the failed response itself. Preserve only the parent
        # that the current segment originally had. The public Responses API can
        # replay normalized output items, but this Azure deployment rejected an
        # output-only ``status`` field in request input, so timeout recovery uses
        # an ordinary assistant transcript plus the existing container instead.
        container_id = _last_code_container({"output": self._segment_items})
        if container_id:
            continuation["tools"] = copy.deepcopy(continuation.get("tools", []))
            for tool in continuation["tools"]:
                if tool.get("type") == "code_interpreter":
                    tool["container"] = container_id
            fallback["tools"] = copy.deepcopy(fallback.get("tools", []))
            for tool in fallback["tools"]:
                if tool.get("type") == "code_interpreter":
                    tool["container"] = container_id
            self._diagnostics["timeout_continuation_container_id"] = container_id
        item_types: dict[str, int] = {}
        for item in self._segment_items:
            item_type = str(item.get("type") or "unknown")
            item_types[item_type] = item_types.get(item_type, 0) + 1
        self._diagnostics["timeout_observed_item_types"] = item_types
        self._diagnostics["timeout_replayed_assistant_chars"] = len(replay_text)
        self._diagnostics["timeout_referenced_sandbox_paths"] = linked_paths
        self._timeout_fallback_arguments = fallback
        return continuation

    @staticmethod
    def _is_input_schema_rejection(error: Any) -> bool:
        details = error_details(error)
        status = field(error, "status_code") or details.get("http_status")
        code = str(details.get("code") or "").lower()
        message = str(details.get("message") or "").lower()
        return status == 400 and (
            code in {"unknown_parameter", "invalid_request_error", "invalid_request"}
            or "unknown parameter" in message
            or "invalid input" in message
        )

    def _record_error(self, error: Any) -> None:
        self._diagnostics["transport_errors"].append({"at": time.time(), **error_details(error)})
        self._diagnostics["transport_errors"] = self._diagnostics["transport_errors"][-30:]
        self._notify()

    def _close_current(self) -> None:
        with self._lock:
            stream = self.current_stream
            self.current_stream = None
            self.current_iterator = None
        if stream is not None:
            try:
                stream.close()
            except Exception:
                pass

    def _attach(self, stream: Any) -> None:
        with self._lock:
            if self.closed:
                stream.close()
                return
            self.current_stream = stream
            self.current_iterator = iter(stream)

    def _should_use_durable_start(self, arguments: dict[str, Any]) -> bool:
        """Choose resumable background streaming when the request permits it."""
        if not arguments.get("background"):
            return False
        if self.durable_start_mode == "always":
            return True
        if self.durable_start_mode == "never":
            return False

        # Tool loops can run for a long time even with a small text budget or
        # moderate reasoning. Their lifetime must not depend on one SSE POST.
        if any(field(tool, "type") in {"code_interpreter", "web_search", "web_search_preview"}
               for tool in (arguments.get("tools") or [])):
            return True

        reasoning = arguments.get("reasoning") or {}
        effort = str(field(reasoning, "effort", "") or "").strip().lower()
        if effort in {"high", "xhigh", "max"}:
            return True

        threshold = self.durable_start_max_output_tokens
        if threshold <= 0:
            return False
        try:
            return int(arguments.get("max_output_tokens") or 0) >= threshold
        except (TypeError, ValueError):
            return False

    def _start_streaming(self, arguments: dict[str, Any], client_request_id: str) -> None:
        self._diagnostics["start_mode"] = "stream"
        self._diagnostics["mode"] = "stream"
        self._notify()
        stream = self._request_client().responses.create(
            **arguments, extra_headers={"X-Client-Request-Id": client_request_id}
        )
        self._record_http(stream, "create", client_request_id)
        self._attach(stream)

    def _attach_background_stream(self) -> bool:
        """Attach to the already-created response without submitting another generation."""
        try:
            self._resume()
        except Exception as exc:
            self.stream_attach_failures += 1
            self._record_error(exc)
            return False
        self._polling = False
        self.stream_attach_failures = 0
        self._diagnostics["mode"] = "background streaming"
        self._diagnostics["live_stream_attaches"] += 1
        self._notify()
        return True

    def _start_durable_streaming(self, arguments: dict[str, Any], client_request_id: str) -> None:
        # Azure can resume only responses that were originally created with
        # both background=true and stream=true. The response.created event
        # exposes the durable ID near the start of this same connection.
        create_arguments = dict(arguments)
        create_arguments["background"] = True
        create_arguments["store"] = True
        create_arguments["stream"] = True

        self._diagnostics["start_mode"] = "durable_background_streaming"
        self._diagnostics["mode"] = "background streaming"
        self._notify()
        stream = self._request_client().responses.create(
            **create_arguments,
            extra_headers={"X-Client-Request-Id": client_request_id},
        )
        self._record_http(stream, "create_background_stream", client_request_id)
        self._attach(stream)
        self._diagnostics["live_stream_attaches"] += 1
        self._notify()

    def _start(self, arguments: dict[str, Any]) -> None:
        self._close_current()
        previous_state = (
            self.response_id, self.sequence_number, self.last_response,
            copy.deepcopy(self._current_arguments),
            copy.deepcopy(self._segment_items), set(self._segment_item_keys), self._segment_text,
        )
        self._current_arguments = copy.deepcopy(arguments)
        self._segment_items = []
        self._segment_item_keys = set()
        self._segment_text = ""
        self.response_id = None
        self.sequence_number = None
        self.last_response = None
        self.terminal = False
        self.resume_failures = 0
        self.stream_attach_failures = 0
        self._polling = False
        client_request_id = str(uuid.uuid4())
        self._record_http(None, "create_started", client_request_id)
        try:
            if self._should_use_durable_start(arguments):
                self._start_durable_streaming(arguments, client_request_id)
            else:
                self._start_streaming(arguments, client_request_id)
        except Exception:
            # If an automatic continuation cannot be submitted, retain the last
            # known provider-terminal response so the caller can still salvage
            # its partial output and generated files. Never hide an hour of work
            # merely because the continuation POST itself failed.
            if previous_state[2] is not None:
                (self.response_id, self.sequence_number, self.last_response,
                 self._current_arguments, self._segment_items,
                 self._segment_item_keys, self._segment_text) = previous_state
            raise

    def _resume(self) -> None:
        # The include set belongs to the original POST. Background stream resume
        # replays that stored response and Azure rejects `include` on the
        # streaming GET. Keep include on ordinary snapshot retrievals only.
        arguments: dict[str, Any] = {"response_id": self.response_id, "stream": True}
        if self.sequence_number is not None:
            arguments["starting_after"] = self.sequence_number
        stream = self._request_client().responses.retrieve(**arguments)
        self._record_http(stream, "resume")
        self._attach(stream)

    def _retrieve(self) -> Any:
        options = {"include": list(self._include)} if self._include else {}
        response = self._request_client(short=True).responses.retrieve(
            response_id=self.response_id, **options
        )
        self._record_http(response, "retrieve")
        self._remember(response)
        return response

    @staticmethod
    def _terminal_event(response: Any) -> Any:
        return SimpleNamespace(type=f"response.{field(response, 'status')}", response=response)

    @staticmethod
    def _recoverable(error: Any) -> bool:
        status = field(error, "status_code")
        if isinstance(status, int):
            return status in {408, 409, 429} or status >= 500
        code = error_details(error).get("code")
        code = code.lower() if isinstance(code, str) else code
        return code in {None, "server_error", "internal_error", "internal_server_error",
                        "rate_limit_exceeded", "timeout", "request_timeout"}

    def _recover(self, error: Any = None, *, prefer_polling: bool = False) -> bool:
        if self.closed or not self.response_id:
            return False
        capacity_error = (
            not self._polling and error is not None and error_details(error).get("code") == "no_capacity"
        )
        if error is not None and not (capacity_error or self._recoverable(error)):
            return False
        self._close_current()
        if capacity_error:
            # Check for a stored completion once. The capacity error ends the stream.
            response = None
            try:
                response = self._retrieve()
            except Exception as exc:
                self._record_error(exc)
            if self.closed or field(response, "status") != "completed":
                self.terminal = True
                return False
            self.current_iterator = iter([self._terminal_event(response)])
            self._polling = False
            return True

        deadline = time.monotonic() + self.recovery_seconds
        while not self.closed and self.resume_failures < self.max_resume_attempts:
            if time.monotonic() >= deadline:
                break
            self.resume_failures += 1
            if self._stop.wait(min(0.4 * 2 ** min(self.resume_failures - 1, 4), 5.0)):
                return False
            try:
                response = self._retrieve()
                status = field(response, "status")
                if status in TERMINAL_STATUSES:
                    self.current_iterator = iter([self._terminal_event(response)])
                    self._polling = False
                    return True
                if status not in {"queued", "in_progress"}:
                    return False
                self.resume_failures = 0
                if (not (prefer_polling or self._polling)
                        and self._current_arguments.get('background') is not False):
                    try:
                        self._resume()
                        self._diagnostics["reconnects"] += 1
                        self._diagnostics["live_stream_attaches"] += 1
                        self._diagnostics["mode"] = "background streaming"
                        self._notify()
                        return True
                    except Exception as exc:
                        self._record_error(exc)
                        # A rejected stream/cursor does not invalidate the
                        # healthy saved response we just retrieved. Even a
                        # 400/404 from the streaming route can fall back to
                        # ordinary status GETs against that same response ID.
                # A healthy status GET confirms the job is still alive. Poll
                # for its final result if its event stream is unavailable.
                self._polling = True
                self.resume_failures = 0
                self._diagnostics["mode"] = "polling"
                self._notify()
                return True
            except Exception as exc:
                self._record_error(exc)
                if not self._recoverable(exc):
                    return False
        return False

    def _poll_event(self) -> Any:
        if self._stop.wait(5.0):
            raise StopIteration
        response = self._retrieve()
        status = field(response, "status")
        if status in TERMINAL_STATUSES:
            return self._terminal_event(response)
        if status not in {"queued", "in_progress"}:
            raise RuntimeError(f"Unexpected Azure response status: {status}")
        self.resume_failures = 0
        if (status == "in_progress" and self.stream_attach_failures < 3
                and self._current_arguments.get('background') is not False):
            if self._attach_background_stream():
                return SimpleNamespace(type="app.status", response=response,
                    label="Connected to Azure live stream")
        return SimpleNamespace(type="app.snapshot" if field(response, "output_text") else "app.status", response=response, label="Waiting for Azure, checking saved response")

    def __next__(self) -> Any:
        while not self.closed and not self.terminal:
            if self._pending_arguments is not None:
                arguments, self._pending_arguments = self._pending_arguments, None
                try:
                    self._start(arguments)
                except Exception as exc:
                    self._record_error(exc)
                    fallback = self._timeout_fallback_arguments
                    if fallback is not None and self._is_input_schema_rejection(exc):
                        self._timeout_fallback_arguments = None
                        self._diagnostics["timeout_replay_fallbacks"] = (
                            int(self._diagnostics.get("timeout_replay_fallbacks") or 0) + 1
                        )
                        self._diagnostics["timeout_replay_fallback_reason"] = error_details(exc)
                        self._pending_arguments = fallback
                        self._notify()
                        return SimpleNamespace(
                            type="app.status",
                            label="Azure rejected replay metadata; retrying continuation with minimal safe context",
                        )
                    if (self.prior_responses and self._is_container_unusable_rejection(exc)
                            and self.container_rollovers < self.max_container_rollovers):
                        try:
                            rollover = self._fresh_container_after_failed_reuse_arguments()
                        except Exception as rollover_exc:
                            self._diagnostics["failed_reuse_rollover_error"] = error_details(rollover_exc)
                            self._notify()
                            rollover = None
                        if rollover is not None:
                            self.container_rollovers += 1
                            self._diagnostics["container_rollovers"] = self.container_rollovers
                            self._diagnostics["failed_reuse_rejection"] = error_details(exc)
                            self._pending_arguments = rollover
                            self._notify()
                            return self._rollover_status_event(
                                "Azure rejected the old Code Interpreter container; continuing in a clean sandbox"
                            )
                    # For any other create failure the outcome may be unknown, so do not POST again.
                    raise
                else:
                    # A successful continuation creation means the fallback is
                    # no longer needed. Never leave it armed for unrelated
                    # later request errors.
                    self._timeout_fallback_arguments = None
            try:
                event = self._poll_event() if self._polling else next(self.current_iterator)
            except StopIteration:
                if self.closed:
                    break
                if self._recover():
                    continue
                raise RuntimeError("The Azure connection ended and the saved response could not be retrieved.")
            except Exception as exc:
                self._record_error(exc)
                if self._recover(exc):
                    continue
                if self.closed:
                    break
                raise

            event_type = str(field(event, "type", ""))
            response = field(event, "response")
            event_id = field(response, "id")
            sequence = field(event, "sequence_number")
            if isinstance(sequence, int):
                if (self.sequence_number is not None and sequence <= self.sequence_number
                        and (not event_id or event_id == self.response_id)):
                    continue
                self.sequence_number = sequence
                if event_type not in {"error", "response.created"}:
                    self.resume_failures = 0
            self._remember(response)
            if event_type == "response.output_item.done":
                self._remember_completed_item(field(event, "item"))
            elif event_type == "response.output_text.delta":
                self._segment_text += str(field(event, "delta", "") or "")

            if self._cancel_requested.is_set():
                self.close()
                self._cancel_remote()
                break
            if self.closed:
                # Stop can race with the event that first reveals Azure's ID.
                self._cancel_remote()
                break
            if event_type == "error":
                self._record_error(event)
                if self._recover(event, prefer_polling=True):
                    continue
                return event

            if event_type == "response.incomplete" and (
                field(field(response, "incomplete_details"), "reason") == "max_output_tokens"
                and self.response_id and self.continuations < self.max_continuations
            ):
                self.prior_responses.append(response)
                self.continuations += 1
                continuation = {
                    **copy.deepcopy(self._current_arguments or self.base_arguments),
                    "previous_response_id": self.response_id,
                    "input": "Continue where the previous response stopped. Finish the original request without repeating completed material.",
                }
                container_id = (_last_code_container(response)
                                or _last_code_container({"output": self._segment_items})
                                or self._tool_container(self._current_arguments))
                if container_id:
                    continuation["tools"] = copy.deepcopy(continuation.get("tools", []))
                    for tool in continuation["tools"]:
                        if tool.get("type") == "code_interpreter":
                            tool["container"] = container_id
                    self._diagnostics["continuation_container_id"] = container_id
                self._pending_arguments = continuation
                self._notify()
                return SimpleNamespace(type="app.status", response=response,
                    label=f"Continuing in an additional request ({self.continuations}/{self.max_continuations})")

            if (event_type == "response.failed" and self._is_container_file_overflow(response)
                    and self.container_rollovers < self.max_container_rollovers):
                partial = LocalPartialResponse(
                    self.response_id or "", self._segment_items,
                    model=str(field(response, "model", "") or "") or None,
                    streamed_text=self._segment_text,
                )
                try:
                    continuation = self._container_overflow_continuation_arguments(response)
                except Exception as exc:
                    self._diagnostics["container_rollover_error"] = error_details(exc)
                    self._notify()
                    continuation = None
                if continuation is not None:
                    self.prior_responses.append(partial)
                    self.container_rollovers += 1
                    self._diagnostics["container_rollovers"] = self.container_rollovers
                    self._pending_arguments = continuation
                    self._notify()
                    return self._rollover_status_event(
                        "Code Interpreter reached its file limit; moved saved work to a clean sandbox "
                        f"({self.container_rollovers}/{self.max_container_rollovers})"
                    )

            if (event_type == "response.failed" and self._is_provider_timeout(response)
                    and self.timeout_continuations < self.max_timeout_continuations):
                try:
                    continuation = self._failure_rollover_continuation_arguments(
                        response, failure_description="timed out"
                    )
                except Exception as exc:
                    self._diagnostics["failure_rollover_error"] = error_details(exc)
                    self._notify()
                    continuation = self._timeout_continuation_arguments(response)
                if continuation is not None:
                    partial = LocalPartialResponse(
                        self.response_id or "", self._segment_items,
                        model=str(field(response, "model", "") or "") or None,
                        streamed_text=self._segment_text,
                    )
                    self.prior_responses.append(partial)
                    self.timeout_continuations += 1
                    self._diagnostics["timeout_continuations"] = self.timeout_continuations
                    self._diagnostics["timeout_replayed_item_count"] = len(self._segment_items)
                    self._diagnostics["timeout_replayed_text_chars"] = len(self._segment_text)
                    self._pending_arguments = continuation
                    self._notify()
                    return self._rollover_status_event(
                        "Azure timed out after a long run; checkpointed work and moved to a clean sandbox "
                        f"({self.timeout_continuations}/{self.max_timeout_continuations})"
                    )

            if (event_type == "response.failed"
                    and not self._is_provider_timeout(response)
                    and self._is_recoverable_terminal_server_error(response)
                    and self.provider_failure_continuations < self.max_provider_failure_continuations):
                try:
                    continuation = self._failure_rollover_continuation_arguments(
                        response, failure_description="failed with a terminal Azure server error"
                    )
                except Exception as exc:
                    self._diagnostics["failure_rollover_error"] = error_details(exc)
                    self._notify()
                    continuation = self._timeout_continuation_arguments(
                        response, failure_description="failed with a terminal Azure server error"
                    )
                if continuation is not None:
                    partial = LocalPartialResponse(
                        self.response_id or "", self._segment_items,
                        model=str(field(response, "model", "") or "") or None,
                        streamed_text=self._segment_text,
                    )
                    self.prior_responses.append(partial)
                    self.provider_failure_continuations += 1
                    self._diagnostics["provider_failure_continuations"] = self.provider_failure_continuations
                    self._diagnostics["provider_failure_replayed_item_count"] = len(self._segment_items)
                    self._diagnostics["provider_failure_replayed_text_chars"] = len(self._segment_text)
                    self._diagnostics["provider_failure_terminal_error"] = error_details(field(response, "error") or response)
                    self._pending_arguments = continuation
                    self._notify()
                    return self._rollover_status_event(
                        "Azure terminally failed a long-running response; checkpointed work and moved to a clean sandbox "
                        f"({self.provider_failure_continuations}/{self.max_provider_failure_continuations})"
                    )

            if event_type in {f"response.{s}" for s in TERMINAL_STATUSES}:
                self.terminal = True
                if self.prior_responses and response is not None:
                    response = CombinedResponse(self.prior_responses, response)
                    self.last_response = response
                    return SimpleNamespace(type=event_type, response=response)
            return event
        raise StopIteration

    def close(self) -> None:
        """Release local resources. A network failure is not a user cancellation."""
        self.closed = True
        self._stop.set()
        self._close_current()

    def dispose(self) -> None:
        self.close()
        close_client = getattr(self.client, "close", None)
        if callable(close_client):
            close_client()

    def _cancel_remote(self) -> None:
        if self.response_id and not self.terminal:
            try:
                result = self._request_client(short=True).responses.cancel(self.response_id)
                self._remember(result)
                self._diagnostics["cancel_status"] = field(result, "status", "unknown")
            except Exception as exc:
                self._diagnostics["cancel_error"] = error_details(exc)
            self._notify()

    def cancel(self) -> None:
        self._cancel_requested.set()
        self._stop.set()
        if self.response_id or self._pending_arguments is not None:
            self.close()
            self._cancel_remote()
        # If creation is in flight, wait for the first provider result to learn
        # the durable response ID, then cancel that saved response.
