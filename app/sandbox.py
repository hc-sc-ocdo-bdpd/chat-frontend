"""Foundry download addresses in a virtual namespace separate from local paths."""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import quote, unquote

ROOT = "/mnt/data/"
# Match Markdown destinations and bare sandbox URLs outside code samples.
_ADDRESS = re.compile(
    r"(?P<code>```[\s\S]*?```|~~~[\s\S]*?~~~|`[^`\n]*`)"
    r"|(?m:^[ \t]{0,3}\[[^\]\r\n]+\]:[ \t]*<?(?P<ref>(?:sandbox:)?/mnt/data/[^\s<>]+))"
    r"|\]\(\s*(?:<(?P<angle>(?:sandbox:)?/mnt/data/[^<>\r\n]+)>"
    r"|(?P<link>(?:sandbox:)?/mnt/data/(?:[^()<>\r\n]|\([^()<>\r\n]*\))+)\))"
    r"|(?<![\w=:/`])(?P<bare>sandbox:/mnt/data/[^\s`<>()\[\]\"']+)"
)
_TITLE = re.compile(r"""[ \t]+(?:"[^"]*"|'[^']*')$""")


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


def address(value, *, relative=False):
    """Canonical, case-sensitive path, decoded exactly once; never normalize '..'."""
    if not isinstance(value, str) or not value:
        return None
    try:
        path = unquote(value.removeprefix("sandbox:"), errors="strict")
    except UnicodeError:
        return None
    if relative and not path.startswith("/"):
        path = ROOT + path
    if not path.startswith(ROOT) or re.search(r"[\x00-\x1f\x7f\\]", path):
        return None
    if any(part in {"", ".", ".."} for part in path[len(ROOT) :].split("/")):
        return None
    return path


def destinations(text):
    for match in _ADDRESS.finditer(text or ""):
        kind = match.lastgroup
        if kind == "code":
            continue
        raw = match[kind]
        if kind == "link":
            raw = raw.rstrip()
            if raw.endswith(('"', "'")):
                raw = _TITLE.sub("", raw).rstrip()
        elif kind == "bare":
            raw = raw.rstrip(".,;:!?*")
        start = match.start(kind)
        if (
            kind == "bare"
            and text[start - 1 : start] == "["
            and text.startswith("](", match.end())
        ):
            continue  # URL used as a link label, not a second destination
        plain = kind == "bare" and text[start - 1 : start] != "<"
        yield start, start + len(raw), address(raw), plain


def links(text):
    for _, _, path, _ in destinations(text):
        if path:
            yield path


def by_name(paths):
    groups = defaultdict(set)
    for path in paths:
        if path:
            groups[clean(path)].add(path)
    return groups


def download_name(source, groups, used):
    """Assign a unique Windows-compatible name for the file card and ZIP."""
    name = source["name"]
    path = source.get("path")
    if path and len(groups[name]) > 1:
        folders = path[len(ROOT) :].split("/")[:-1]
        name = " - ".join([*folders, name])
    return unique_name(re.sub(r'[<>:"/\\|?*]', "_", name), used)


def present(answer, outputs, *, final=True):
    """Map source paths to download names without changing stored history.

    Uniqueness depends on all links and outputs in the turn, including
    failed or pending transfers and links without a recorded file.
    """
    if not outputs or not answer or "/mnt/data/" not in answer:
        return answer
    paths = by_name(links(answer))
    counts = Counter(f["name"] for f in outputs)
    bound = defaultdict(list)
    loose = defaultdict(list)
    for f in outputs:
        src = json.loads(f["source"] or "{}")
        if src.get("path"):
            bound[src["path"]].append(f["name"])
        elif final and not src.get("unbound"):
            loose[src.get("name") or f["name"]].append(f["name"])
    # Legacy citations with only a filename can identify a single root link.
    for name, names in loose.items():
        path = ROOT + name
        if paths[name] == {path} and path not in bound:
            bound[path] = names

    result = []
    offset = 0
    for start, end, path, bare in destinations(answer):
        names = bound.get(path, ())
        raw = answer[start:end]
        if len(names) == 1 and counts[names[0]] == 1:
            name = names[0]
            # The Markdown client matches the decoded basename to the file card.
            target = raw
            if path.split("/")[-1] != name or re.search(r"[\s()]", raw):
                target = "sandbox:" + ROOT + quote(name, safe="")
            if bare:
                label = re.sub(r"([\\`*_\[\]<>])", r"\\\1", name)
                target = f"[{label}]({target})"
        else:
            # Unresolved links render as text without a filename fallback.
            target = raw if bare else "#file-unavailable"
        result.extend((answer[offset:start], target))
        offset = end
    result.append(answer[offset:])
    return "".join(result)
