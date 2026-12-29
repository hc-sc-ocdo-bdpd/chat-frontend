"""Azure OpenAI v1 transport. No implicit retries of response creation."""

from __future__ import annotations

import json
import mimetypes
import re
import ssl
from pathlib import Path
from urllib.parse import quote

import httpx

from .config import Deployment, Options


def foundry_tls(ca_file: Path, issues: list[str]) -> ssl.SSLContext:
    """Keep HTTPX's normal trust roots and optionally trust the local IT bundle."""
    context = httpx.create_ssl_context()
    try:
        if ca_file.is_file():
            context.load_verify_locations(cafile=str(ca_file))
    except OSError:
        issues.append(
            "Cannot read certs/organization.pem. Use an IT-approved PEM CA certificate "
            "and restart the app. Only the default certificates are active."
        )
        # Discard even a partially loaded bundle.
        return httpx.create_ssl_context()
    return context


class ProviderError(Exception):
    def __init__(self, message, status=0):
        super().__init__(message)
        self.status = status


def segment(value):
    if (
        not isinstance(value, str)
        or not re.fullmatch(r"[a-zA-Z0-9_.-]+", value)
        or value in {".", ".."}
    ):
        raise ProviderError("Foundry returned an invalid resource ID.")
    return quote(value, safe="")


def error_message(data):
    if isinstance(data, dict):
        e = data.get("error") or data
        if isinstance(e, dict):
            return str(e.get("message") or e.get("code") or "Unknown provider error")[
                :600
            ]
    return "No error details were provided."


async def check(response):
    if response.is_success:
        return
    await response.aread()
    try:
        msg = error_message(response.json())
    except (ValueError, UnicodeDecodeError):
        msg = "Check your resource endpoint and network."
    if response.status_code in {401, 403}:
        msg = "Check the API key, resource permissions and network rules."
    if response.status_code == 429:
        msg = "Quota or rate limit reached. Wait before trying again. " + msg
    raise ProviderError(f"Foundry {response.status_code} · {msg}", response.status_code)


async def events(response):
    """Decode SSE across arbitrary TCP chunks, including comments and multi-line data."""
    lines = []
    async for line in response.aiter_lines():
        if line.startswith("data:"):
            lines.append(line[5:].lstrip(" "))
        elif not line and lines:
            data = "\n".join(lines)
            if data == "[DONE]":
                return
            yield json.loads(data)
            lines.clear()
    if lines and lines != ["[DONE]"]:
        yield json.loads("\n".join(lines))


def request_body(
    dep: Deployment,
    options: Options,
    history: list,
    instructions: str,
    file_ids: list[str],
):
    dep.model.validate_options(options)
    # Keep the first response ID recoverable, even after a server restart. Long
    # persistent tasks start by polling to avoid the Azure background + SSE latency.
    body = {
        "model": dep.model.id,
        "input": history,
        "instructions": instructions,
        "store": True,
        "background": True,
        "stream": dep.stream and not options.persistent,
    }
    tools = []
    reasoning = {}
    if options.persistent:
        tools.append({"type": "clock"})
        reasoning["experimental"] = {"persistent": {"deadline": "24h"}}
    elif options.effort != "auto":
        reasoning["effort"] = options.effort
    if options.pro:
        reasoning["mode"] = "pro"
    if reasoning:
        body["reasoning"] = reasoning
    if options.verbosity != "auto":
        body["text"] = {"verbosity": options.verbosity}
    if options.limit:
        body["max_output_tokens"] = options.limit
    if options.code:
        container = {"type": "auto"}
        if file_ids:
            container["file_ids"] = file_ids
        tools.append({"type": "code_interpreter", "container": container})
    if options.search:
        tools.append({"type": "web_search"})
    if tools:
        body["tools"] = tools
    return body


class Azure:
    def __init__(self, dep, transport=None, *, tls: ssl.SSLContext):
        self.client = httpx.AsyncClient(
            base_url=dep.url,
            headers={"api-key": dep.key.get_secret_value()},
            transport=transport,
            verify=tls,
            timeout=httpx.Timeout(90, write=600, connect=20),
            follow_redirects=False,
        )

    async def get(self, path, **params):
        r = await self.client.get(path, params=params)
        await check(r)
        return r.json()

    async def cancel(self, rid):
        r = await self.client.post(f"responses/{segment(rid)}/cancel", timeout=30)
        await check(r)
        return r.json()

    async def create(self, body):
        async with self.client.stream(
            "POST",
            "responses",
            json=body,
            timeout=httpx.Timeout(180, connect=25, write=300),
        ) as r:
            await check(r)
            if "text/event-stream" in r.headers.get("content-type", ""):
                async for event in events(r):
                    yield event
            else:
                yield {"type": "snapshot", "response": json.loads(await r.aread())}

    async def upload(self, path, name):
        with path.open("rb") as file:
            r = await self.client.post(
                "files",
                data={"purpose": "assistants"},
                files={
                    "file": (
                        name,
                        file,
                        mimetypes.guess_type(name)[0] or "application/octet-stream",
                    )
                },
                timeout=httpx.Timeout(600, connect=20),
            )
        await check(r)
        return segment(r.json().get("id"))

    async def listing(self, cid):
        after = None
        for _ in range(12):
            args = {"limit": 100, "order": "desc"}
            if after:
                args["after"] = after
            data = await self.get(f"containers/{segment(cid)}/files", **args)
            for item in data.get("data", []):
                yield item
            if not data.get("has_more"):
                return
            if not data.get("data"):
                break
            after = data["data"][-1]["id"]
        # An incomplete listing cannot establish uniqueness.
        raise ProviderError("Foundry returned an incomplete container file listing.")

    async def download(self, cid, fid):
        prefix = f"containers/{segment(cid)}/" if cid else ""
        async with self.client.stream(
            "GET", f"{prefix}files/{segment(fid)}/content"
        ) as r:
            await check(r)
            async for block in r.aiter_bytes(256 * 1024):
                yield block
