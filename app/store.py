"""All SQLite writes run on the ASGI event loop, in short, non-awaiting transactions."""

from __future__ import annotations

import json
import sqlite3
import time
import unicodedata
import uuid
from pathlib import Path

from . import sandbox
from .legacy import import_history

ACTIVE = ("preparing", "submitting", "running", "cancelling")
SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS projects(
 id TEXT PRIMARY KEY, name TEXT NOT NULL, instructions TEXT NOT NULL DEFAULT '', model TEXT, updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS chats(
 id TEXT PRIMARY KEY, title TEXT NOT NULL, project TEXT REFERENCES projects(id) ON DELETE SET NULL,
 model TEXT NOT NULL, updated REAL NOT NULL, pinned INTEGER DEFAULT 0, unread INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS turns(
 id TEXT PRIMARY KEY, chat TEXT NOT NULL REFERENCES chats(id) ON DELETE CASCADE,
 model TEXT NOT NULL, resource TEXT, prompt TEXT NOT NULL, options TEXT DEFAULT '{}',
 inputs TEXT DEFAULT '[]', context TEXT DEFAULT '[]', instructions TEXT DEFAULT '',
 state TEXT NOT NULL, stage TEXT DEFAULT '', started REAL NOT NULL, ended REAL,
 response TEXT, answer TEXT DEFAULT '', summary TEXT DEFAULT '', refs TEXT DEFAULT '[]',
 deadline TEXT, usage TEXT, error TEXT, containers TEXT DEFAULT '[]');
CREATE UNIQUE INDEX IF NOT EXISTS active_chat ON turns(chat)
 WHERE state IN ('preparing','submitting','running','cancelling');
CREATE INDEX IF NOT EXISTS history ON turns(chat, started);
CREATE TABLE IF NOT EXISTS files(
 id TEXT PRIMARY KEY, name TEXT NOT NULL, size INTEGER NOT NULL, path TEXT NOT NULL,
 created REAL NOT NULL, kind TEXT NOT NULL, active INTEGER DEFAULT 1, status TEXT DEFAULT 'ready',
 project TEXT REFERENCES projects(id) ON DELETE CASCADE,
 chat TEXT REFERENCES chats(id) ON DELETE CASCADE, turn TEXT REFERENCES turns(id) ON DELETE CASCADE,
 sha TEXT, source TEXT, error TEXT);
CREATE INDEX IF NOT EXISTS by_chat ON files(chat);
CREATE INDEX IF NOT EXISTS by_project ON files(project);
CREATE INDEX IF NOT EXISTS by_turn ON files(turn);
CREATE TABLE IF NOT EXISTS uploads(
 file TEXT REFERENCES files(id) ON DELETE CASCADE, resource TEXT, remote TEXT, checked REAL,
 PRIMARY KEY(file, resource));
CREATE TABLE IF NOT EXISTS upload_variants(
 file TEXT REFERENCES files(id) ON DELETE CASCADE, resource TEXT, signature TEXT,
 remote TEXT, checked REAL, PRIMARY KEY(file, resource));
"""


def fold(value):
    # SQLite's built-in lower() only folds ASCII.
    return unicodedata.normalize("NFC", value or "").casefold()


def uid():
    return uuid.uuid4().hex


def pack(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def public_file(f):
    return {
        k: f[k]
        for k in (
            "id",
            "kind",
            "name",
            "size",
            "active",
            "status",
            "error",
            "turn",
            "chat",
            "project",
            "created",
        )
    }


def public_turn(row, outputs=()):
    t = {
        k: v
        for k, v in row.items()
        if k not in ("instructions", "context", "resource", "containers", "response")
    }
    for key in ("options", "inputs", "refs", "usage"):
        t[key] = json.loads(t[key]) if t[key] else None
    t["answer"] = sandbox.present(
        row["answer"], outputs, final=row["state"] not in ACTIVE
    )
    t["recoverable"] = bool(row["response"] and row["state"] == "interrupted")
    return t


class Store:
    def __init__(self, data: Path):
        self.data = data
        self.blobs = data / "files-v2"
        self.blobs.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(data / "chat-v2.sqlite3", timeout=10)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("fold", 1, fold, deterministic=True)
        self.db.executescript(
            "PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;" + SCHEMA
        )
        if not self.one("SELECT 1 FROM meta WHERE key='imported'"):
            with self.db:
                import_history(self)
                self.db.execute("INSERT INTO meta VALUES ('imported','yes')")
        for f in self.blobs.glob("*.part"):
            if not self.one(
                """SELECT 1 FROM files WHERE id=? AND kind='output'
                   AND status='saving' AND sha IS NOT NULL AND size>0""",
                f.stem,
            ):
                f.unlink(missing_ok=True)
        self.sweep()

    def all(self, query, *values):
        return [dict(row) for row in self.db.execute(query, values).fetchall()]

    def one(self, query, *values):
        row = self.db.execute(query, values).fetchone()
        return dict(row) if row else None

    def row(self, table, id):
        return self.one(f"SELECT * FROM {table} WHERE id=?", id)

    def insert(self, table, **fields):
        self.db.execute(
            f"INSERT INTO {table} ({','.join(fields)}) VALUES ({','.join('?' for _ in fields)})",
            tuple(fields.values()),
        )

    def update(self, table, id, **fields):
        columns = ", ".join(f"{k}=?" for k in fields)
        self.db.execute(
            f"UPDATE {table} SET {columns} WHERE id=?", (*fields.values(), id)
        )

    def checkpoint(self, id, **fields):
        with self.db:
            self.update("turns", id, **fields)

    def finish(self, id, state, error=None):
        with self.db:
            now = time.time()
            self.update("turns", id, state=state, error=error, stage="", ended=now)
            self.db.execute(
                "UPDATE chats SET updated=?,unread=1 WHERE id=(SELECT chat FROM turns WHERE id=?)",
                (now, id),
            )

    def path(self, f):
        path = (self.data / f["path"]).resolve()
        path.relative_to(self.data)
        return path

    def forget(self, files):
        # Imported files outside the managed blob directory remain untouched.
        for f in files:
            if self.path(f).parent == self.blobs:
                self.path(f).unlink(missing_ok=True)

    def sweep(self):
        files = self.all(
            "SELECT * FROM files WHERE chat IS NULL AND project IS NULL AND created<?",
            time.time() - 7 * 86400,
        )
        with self.db:
            self.db.executemany(
                "DELETE FROM files WHERE id=?", [(f["id"],) for f in files]
            )
        self.forget(files)

    def listing(self, search=""):
        query = """SELECT c.*, (SELECT id FROM turns t WHERE t.chat=c.id AND t.state IN
         ('preparing','submitting','running','cancelling')) AS running FROM chats c"""
        if search:
            return self.all(
                query + """ WHERE instr(fold(c.title), ?1)
                  OR EXISTS (SELECT 1 FROM files f WHERE f.chat=c.id AND instr(fold(f.name), ?1))
                  OR EXISTS (SELECT 1 FROM projects p WHERE p.id=c.project AND instr(fold(p.name), ?1))
                  OR EXISTS (SELECT 1 FROM files f WHERE f.project=c.project AND instr(fold(f.name), ?1))
                  OR EXISTS (SELECT 1 FROM turns t WHERE t.chat=c.id
                             AND (instr(fold(t.prompt), ?1) OR instr(fold(t.answer), ?1)))
                  ORDER BY pinned DESC,updated DESC LIMIT 120""",
                fold(search),
            )
        return self.all(query + " ORDER BY pinned DESC,updated DESC")

    def detail(self, id):
        chat = self.row("chats", id)
        files = self.all("SELECT * FROM files WHERE chat=? ORDER BY created,rowid", id)
        outputs = {}
        for f in files:
            if f["kind"] == "output":
                outputs.setdefault(f["turn"], []).append(f)
        return dict(
            **chat,
            turns=[
                public_turn(t, outputs.get(t["id"], ()))
                for t in self.all(
                    "SELECT * FROM turns WHERE chat=? ORDER BY started,rowid", id
                )
            ],
            files=[public_file(f) for f in files],
        )

    def busy(self, chat=None, project=None):
        return self.one(
            """SELECT 1 FROM turns JOIN chats ON chats.id=turns.chat
        WHERE (turns.chat=? OR chats.project=?) AND state IN ('preparing','submitting','running','cancelling')""",
            chat,
            project,
        )
