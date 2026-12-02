"""Log collector (日志采集器).

Tails a live log file across rename-rotations, journals every complete line
into a local SQLite outbox *before* delivery, ships lines to the receiver in
order, and marks them acked only when the receiver confirms.

Deletion advice is computed purely from local state, so it keeps working while
the receiver is offline:

  * active live file            -> retain
  * rotated, still open by writer -> retain
  * closed, lines unacknowledged -> retain
  * closed, all lines acked      -> deletable

Because the outbox is durable, a restart resumes delivery of unacknowledged
lines even if the source file was already deleted (the premature-deletion
drill).
"""

import asyncio
import json
import os
import sqlite3
import stat as statmod
import threading
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse

LOG_DIR = os.environ.get("LOG_DIR", "/logs")
LIVE_NAME = os.environ.get("LIVE_NAME", "app.log")
DB_PATH = os.environ.get("DB_PATH", "/data/collector.db")
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://localhost:8001")
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "0.5"))
SEND_INTERVAL = float(os.environ.get("SEND_INTERVAL", "1.0"))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "200"))

LIVE_PATH = os.path.join(LOG_DIR, LIVE_NAME)
HINT_PATH = os.path.join(LOG_DIR, ".writer_open.json")

os.makedirs(LOG_DIR, exist_ok=True)
os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)

lock = threading.Lock()
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.row_factory = sqlite3.Row
with db:
    db.execute("PRAGMA journal_mode=WAL")
    db.execute(
        """CREATE TABLE IF NOT EXISTS files(
               file_id      TEXT PRIMARY KEY,
               ino          INTEGER NOT NULL,
               dev          INTEGER NOT NULL,
               path         TEXT NOT NULL,
               state        TEXT NOT NULL,          -- active | rotated_open | closed
               on_disk      INTEGER NOT NULL DEFAULT 1,
               total_lines  INTEGER NOT NULL DEFAULT 0,
               read_offset  INTEGER NOT NULL DEFAULT 0,
               first_seen   REAL NOT NULL,
               closed_at    REAL,
               note         TEXT NOT NULL DEFAULT ''
           )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS lines(
               file_id      TEXT NOT NULL,
               seq          INTEGER NOT NULL,
               text         TEXT NOT NULL,
               acked        INTEGER NOT NULL DEFAULT 0,
               journaled_at REAL NOT NULL,
               PRIMARY KEY(file_id, seq)
           )"""
    )

stats = {"batches_acked": 0, "lines_acked": 0, "send_failures": 0, "last_error": ""}


# --------------------------------------------------------------------------
# DB helpers
# --------------------------------------------------------------------------
def fresh(file_id):
    with lock:
        return db.execute("SELECT * FROM files WHERE file_id=?", (file_id,)).fetchone()


def files_rows():
    with lock:
        return db.execute("SELECT * FROM files ORDER BY first_seen, file_id").fetchall()


def acked_count(file_id):
    with lock:
        return db.execute(
            "SELECT COUNT(*) AS c FROM lines WHERE file_id=? AND acked=1", (file_id,)
        ).fetchone()["c"]


# --------------------------------------------------------------------------
# Tailing
# --------------------------------------------------------------------------
def scan_logs():
    """Adopt new files, follow renames (rotation), mark vanished files."""
    present = {}
    try:
        names = sorted(os.listdir(LOG_DIR))
    except FileNotFoundError:
        return
    for name in names:
        if not (name == LIVE_NAME or name.startswith(LIVE_NAME + ".")):
            continue
        path = os.path.join(LOG_DIR, name)
        try:
            st = os.stat(path)
        except FileNotFoundError:
            continue
        if not statmod.S_ISREG(st.st_mode):
            continue
        present[st.st_ino] = (path, st)

    now = time.time()
    with lock:
        rows = db.execute("SELECT * FROM files").fetchall()
        by_ino = {r["ino"]: r for r in rows}
        for ino, (path, st) in present.items():
            row = by_ino.get(ino)
            if row is None:
                state = "active" if path == LIVE_PATH else "rotated_open"
                db.execute(
                    "INSERT INTO files(file_id,ino,dev,path,state,on_disk,first_seen)"
                    " VALUES(?,?,?,?,?,1,?)",
                    (f"ino{ino}", ino, st.st_dev, path, state, now),
                )
            else:
                updates = {}
                if row["path"] != path:  # renamed underneath us == rotation
                    updates["path"] = path
                    if row["state"] == "active" and path != LIVE_PATH:
                        updates["state"] = "rotated_open"
                if not row["on_disk"]:
                    updates["on_disk"] = 1
                if updates:
                    sets = ", ".join(f"{k}=?" for k in updates)
                    db.execute(
                        f"UPDATE files SET {sets} WHERE file_id=?",
                        (*updates.values(), row["file_id"]),
                    )
        for row in rows:
            if row["on_disk"] and row["ino"] not in present:
                note = row["note"]
                if row["state"] != "closed":
                    note = (note + "; " if note else "") + (
                        "file removed before close; unjournaled tail lost"
                    )
                db.execute(
                    "UPDATE files SET on_disk=0, state='closed', note=? WHERE file_id=?",
                    (note, row["file_id"]),
                )
        db.commit()


def read_new_lines(row):
    """Journal complete (newline-terminated) lines from the saved offset.

    Line inserts and the offset bump commit in one transaction, so a crash
    can never lose or double-journal a line.
    """
    try:
        with open(row["path"], "rb") as fh:
            fh.seek(row["read_offset"])
            buf = fh.read()
    except FileNotFoundError:
        return
    if not buf:
        return
    parts = buf.split(b"\n")
    complete, remainder = parts[:-1], parts[-1]
    consumed = len(buf) - len(remainder)
    if not complete:
        return
    fid = row["file_id"]
    seq = row["total_lines"]
    now = time.time()
    with lock:
        for raw in complete:
            db.execute(
                "INSERT OR IGNORE INTO lines(file_id,seq,text,journaled_at)"
                " VALUES(?,?,?,?)",
                (fid, seq, raw.decode("utf-8", "replace"), now),
            )
            seq += 1
        db.execute(
            "UPDATE files SET total_lines=?, read_offset=? WHERE file_id=?",
            (seq, row["read_offset"] + consumed, fid),
        )
        db.commit()


# --------------------------------------------------------------------------
# Close detection: writer hint file (primary) + /proc cross-check
# --------------------------------------------------------------------------
def hint_open_names():
    """Names the writer process currently holds open for write, or None."""
    try:
        with open(HINT_PATH, encoding="utf-8") as fh:
            return set(json.load(fh).get("open_for_write", []))
    except Exception:
        return None


def count_proc_write_fds(ino, dev):
    """How many write-mode fds to this inode exist in /proc (best effort)."""
    mypid = os.getpid()
    count = 0
    try:
        pids = [p for p in os.listdir("/proc") if p.isdigit()]
    except FileNotFoundError:
        return 0
    for pid in pids:
        if int(pid) == mypid:
            continue
        fd_dir = f"/proc/{pid}/fd"
        try:
            fds = os.listdir(fd_dir)
        except (FileNotFoundError, PermissionError):
            continue
        for fd in fds:
            try:
                st = os.stat(os.path.join(fd_dir, fd))
            except (FileNotFoundError, PermissionError):
                continue
            if st.st_ino != ino or st.st_dev != dev:
                continue
            try:
                with open(f"/proc/{pid}/fdinfo/{fd}", encoding="ascii") as fh:
                    for line in fh:
                        if line.startswith("flags:"):
                            if int(line.split()[1], 8) & 0o3:
                                count += 1
                            break
            except (FileNotFoundError, PermissionError, ValueError):
                continue
    return count


def writer_still_open(row):
    name = os.path.basename(row["path"])
    hint = hint_open_names()
    hint_open = (name in hint) if hint is not None else False
    proc_fds = count_proc_write_fds(row["ino"], row["dev"])
    return hint_open or proc_fds > 0, {"hint": hint_open, "proc_fds": proc_fds}


def maybe_close(row):
    still_open, _ = writer_still_open(row)
    if still_open:
        return
    read_new_lines(fresh(row["file_id"]))  # final drain to EOF
    row = fresh(row["file_id"])
    try:
        with open(row["path"], "rb") as fh:
            fh.seek(row["read_offset"])
            tail = fh.read()
    except FileNotFoundError:
        tail = b""
    with lock:
        seq = row["total_lines"]
        if tail:  # writer closed without a trailing newline: last partial line is final
            db.execute(
                "INSERT OR IGNORE INTO lines(file_id,seq,text,journaled_at)"
                " VALUES(?,?,?,?)",
                (row["file_id"], seq, tail.decode("utf-8", "replace"), time.time()),
            )
            seq += 1
        db.execute(
            "UPDATE files SET state='closed', total_lines=?, read_offset=read_offset+?,"
            " closed_at=? WHERE file_id=?",
            (seq, len(tail), time.time(), row["file_id"]),
        )
        db.commit()


async def tailer():
    while True:
        try:
            scan_logs()
            for row in files_rows():
                if not row["on_disk"]:
                    continue
                if row["state"] in ("active", "rotated_open"):
                    read_new_lines(row)
                if row["state"] == "rotated_open":
                    maybe_close(row)
        except Exception as exc:  # keep the loop alive
            stats["last_error"] = f"tailer: {exc}"
        await asyncio.sleep(POLL_INTERVAL)


# --------------------------------------------------------------------------
# Delivery
# --------------------------------------------------------------------------
async def sender():
    async with httpx.AsyncClient(base_url=RECEIVER_URL, timeout=3.0) as client:
        while True:
            try:
                with lock:
                    rows = db.execute(
                        """SELECT l.file_id AS file_id, l.seq AS seq, l.text AS text,
                                  f.path AS path, f.state AS state,
                                  f.total_lines AS total_lines
                           FROM lines l JOIN files f ON f.file_id = l.file_id
                           WHERE l.acked = 0
                           ORDER BY l.file_id, l.seq"""
                    ).fetchall()
                by_file = {}
                for r in rows:
                    by_file.setdefault(r["file_id"], []).append(r)
                for fid, lines in by_file.items():
                    meta = lines[0]
                    for i in range(0, len(lines), BATCH_SIZE):
                        chunk = lines[i : i + BATCH_SIZE]
                        payload = {
                            "file_id": fid,
                            "path": meta["path"],
                            "lines": [{"seq": r["seq"], "text": r["text"]} for r in chunk],
                        }
                        if meta["state"] == "closed" and chunk[-1]["seq"] == meta["total_lines"] - 1:
                            payload["final_total"] = meta["total_lines"]
                        resp = await client.post("/ingest", json=payload)
                        if resp.status_code != 200:
                            raise RuntimeError(f"ingest rejected: HTTP {resp.status_code}")
                        with lock:
                            db.executemany(
                                "UPDATE lines SET acked=1 WHERE file_id=? AND seq=?",
                                [(fid, r["seq"]) for r in chunk],
                            )
                            db.commit()
                        stats["batches_acked"] += 1
                        stats["lines_acked"] += len(chunk)
            except Exception as exc:
                stats["send_failures"] += 1
                stats["last_error"] = f"sender: {exc}"
            await asyncio.sleep(SEND_INTERVAL)


# --------------------------------------------------------------------------
# Views / API
# --------------------------------------------------------------------------
def view_of(row):
    acked = acked_count(row["file_id"])
    pending = row["total_lines"] - acked
    _, open_detail = (writer_still_open(row) if row["state"] == "rotated_open" and row["on_disk"]
                      else ((False, {"hint": None, "proc_fds": 0})))
    deletable = False
    if not row["on_disk"]:
        reason = "already deleted"
    elif row["state"] == "active":
        reason = "active live file (still being written)"
    elif row["state"] == "rotated_open":
        reason = "rotated but still open by the writer"
    elif pending > 0:
        reason = f"closed but {pending} line(s) not yet acknowledged"
    else:
        deletable, reason = True, "closed and all lines acknowledged"
    return {
        "name": os.path.basename(row["path"]),
        "file_id": row["file_id"],
        "path": row["path"],
        "state": row["state"],
        "on_disk": bool(row["on_disk"]),
        "total_lines": row["total_lines"],
        "acked": acked,
        "pending": pending,
        "deletable": deletable,
        "reason": reason,
        "open_writers": open_detail,
        "note": row["note"],
    }


@asynccontextmanager
async def lifespan(_app):
    tasks = [asyncio.create_task(tailer()), asyncio.create_task(sender())]
    yield
    for t in tasks:
        t.cancel()


app = FastAPI(title="log-collector", version="1.0.0", lifespan=lifespan)


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse("/docs")


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/files")
def list_files():
    return {"files": [view_of(r) for r in files_rows()]}


@app.get("/deletable")
def deletable():
    views = [view_of(r) for r in files_rows()]
    return {
        "deletable": [v["name"] for v in views if v["deletable"]],
        "retain": [{"name": v["name"], "reason": v["reason"]} for v in views
                   if not v["deletable"] and v["on_disk"]],
    }


@app.get("/files/{name}")
def file_detail(name: str):
    for r in files_rows():
        if os.path.basename(r["path"]) == name:
            view = view_of(r)
            with lock:
                view["pending_lines"] = [
                    {"seq": x["seq"], "text": x["text"]}
                    for x in db.execute(
                        "SELECT seq,text FROM lines WHERE file_id=? AND acked=0"
                        " ORDER BY seq LIMIT 50",
                        (r["file_id"],),
                    ).fetchall()
                ]
            return view
    raise HTTPException(404, f"unknown file {name!r}")


@app.get("/files/{name}/unsafe_legacy_advice")
def unsafe_legacy_advice(name: str):
    """DRILL ONLY: the buggy legacy advisor — 'closed == deletable'.

    It ignores unacknowledged lines. Acting on it can delete a file whose
    lines are not yet confirmed at the receiver; the collector's durable
    outbox is what still saves the day after a restart.
    """
    for r in files_rows():
        if os.path.basename(r["path"]) == name:
            return {
                "name": name,
                "deletable": r["state"] == "closed" and bool(r["on_disk"]),
                "rule": "closed == deletable (acknowledgements ignored)",
                "warning": "UNSAFE legacy behaviour, kept for the drill",
            }
    raise HTTPException(404, f"unknown file {name!r}")


@app.delete("/files/{name}")
def delete_file(name: str, force: bool = False):
    for r in files_rows():
        if os.path.basename(r["path"]) == name:
            view = view_of(r)
            if not r["on_disk"]:
                return {"deleted": False, "detail": "already deleted"}
            if r["path"] == LIVE_PATH:
                raise HTTPException(409, "refusing to delete the live file")
            if not view["deletable"] and not force:
                raise HTTPException(
                    409,
                    f"not deletable: {view['reason']} "
                    "(retry with ?force=true to simulate an operator acting on bad advice)",
                )
            os.remove(r["path"])
            with lock:
                db.execute("UPDATE files SET on_disk=0 WHERE file_id=?", (r["file_id"],))
                db.commit()
            return {
                "deleted": True,
                "forced": force and not view["deletable"],
                "pending_lines_kept_in_journal": view["pending"],
            }
    raise HTTPException(404, f"unknown file {name!r}")


@app.get("/stats")
def get_stats():
    return {**stats, "receiver_url": RECEIVER_URL}


@app.post("/admin/reset")
def reset():
    with lock:
        db.execute("DELETE FROM lines")
        db.execute("DELETE FROM files")
        db.commit()
    stats.update(batches_acked=0, lines_acked=0, send_failures=0, last_error="")
    return {"ok": True}
