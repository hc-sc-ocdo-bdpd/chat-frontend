"""Sandbox link parsing shared by file discovery and recovery."""
from __future__ import annotations

import posixpath
import re
from urllib.parse import unquote


def container_path(value: str, *, decode: bool = False) -> str:
    if not isinstance(value, str):
        return ""
    value = value.strip()
    if value.lower().startswith("sandbox:"):
        value, decode = value[8:], True
    if decode:
        value = unquote(value)
    if not value.startswith("/") or "\\" in value or any(ord(c) < 32 for c in value):
        return ""
    path = "/" + posixpath.normpath(value).lstrip("/")
    return path if path.startswith("/mnt/data/") else ""


def link_target(value: str) -> str:
    value = value.strip()
    if value.startswith("<"):
        end = value.find(">")
        if end < 0:
            return ""
        value = value[1:end]
    else:
        value = re.sub(r'''\s+(?:"(?:\\.|[^"\n])*"|'(?:\\.|[^'\n])*')\s*$''', "", value)
    value = re.sub(r"\\([()\[\] ])", r"\1", value)
    return container_path(value, decode=True)


def linked_paths(text: str) -> set[str]:
    paths = set()
    for match in re.finditer(r"\[[^\]\n]*\]\\?\(", text or ""):
        start = match.end()
        escaped_outer = match.group().endswith(r'\(')
        depth, escaped, angle, quote = 1, False, False, None
        for index in range(start, len(text)):
            char = text[index]
            if char == "\n":
                break
            if escaped:
                escaped = False
                continue
            if char == "\\":
                # Some model output escapes the outer closing parenthesis too.
                if escaped_outer and depth == 1 and text[index:index + 2] == "\\)":
                    path = link_target(text[start:index])
                    if path:
                        paths.add(path)
                    break
                escaped = True
                continue
            if quote:
                if char == quote:
                    quote = None
                continue
            if not angle and char in {'"', "'"} and index > start and text[index - 1].isspace():
                quote = char
                continue
            if char == "<" and index == start:
                angle = True
            elif char == ">":
                angle = False
            elif not angle and char == "(":
                depth += 1
            elif not angle and char == ")":
                depth -= 1
                if depth == 0:
                    path = link_target(text[start:index])
                    if path:
                        paths.add(path)
                    break
    return paths
