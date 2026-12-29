"""Read the previous repo's app.db once. Keep its message order, project links and saved files."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path


def import_history(store):
    path = store.data / "app.db"
    if not path.is_file():
        return
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as old:
        old.row_factory = sqlite3.Row
        tables = {
            r[0]
            for r in old.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }

        def rows(table, order="created_at"):
            if table in tables:
                for r in old.execute(f"SELECT * FROM {table} ORDER BY {order},rowid"):
                    yield dict(r)

        if not {"messages", "conversations"}.issubset(tables):
            return
        for p in rows("projects"):
            store.insert(
                "projects",
                id=p["id"],
                name=p["name"],
                instructions=p["instructions"],
                model=p["default_model_id"],
                updated=p["updated_at"],
            )
        for c in rows("conversations"):
            project = c.get("project_id")
            store.insert(
                "chats",
                id=c["id"],
                title=c["title"],
                model=c["model_id"],
                updated=c["updated_at"],
                project=project if store.row("projects", project) else None,
            )
        last = {}
        turn_map = {}
        for m in rows("messages"):
            chat = m["conversation_id"]
            if m["role"] not in ("user", "assistant"):
                continue
            try:
                meta = json.loads(m.get("metadata_json") or "{}")
            except ValueError:
                meta = {}
            if not isinstance(meta, dict):
                meta = {}
            is_user = m["role"] == "user"
            if is_user or chat not in last:
                last[chat] = m["id"]
                store.insert(
                    "turns",
                    id=m["id"],
                    chat=chat,
                    prompt=m["content"] if is_user else "",
                    model=meta.get("model_id") or store.row("chats", chat)["model"],
                    started=m["created_at"],
                    ended=m["created_at"],
                    state="imported",
                    inputs=json.dumps(
                        (meta.get("attachment_ids") or []) if is_user else []
                    ),
                )
            turn_map[m["id"]] = last[chat]
            if not is_user:
                store.update(
                    "turns", last.pop(chat), answer=m["content"], ended=m["created_at"]
                )
        for table, folder, kind in [
            ("project_files", "uploads", "project"),
            ("attachments", "uploads", "input"),
            ("generated_files", "generated", "output"),
        ]:
            for f in rows(table):
                relative = Path(folder) / f["stored_name"]
                path = (store.data / relative).resolve()
                if (
                    not path.is_relative_to((store.data / folder).resolve())
                    or not path.is_file()
                ):
                    continue
                if path.stat().st_size != f["size_bytes"]:
                    continue
                store.insert(
                    "files",
                    id=f["id"],
                    chat=f.get("conversation_id"),
                    turn=turn_map.get(f.get("message_id")),
                    project=f.get("project_id"),
                    name=f["original_name"],
                    size=f["size_bytes"],
                    sha=f.get("sha256"),
                    path=str(relative),
                    kind=kind,
                    created=f["created_at"],
                    active=f.get("is_active", 0),
                )
