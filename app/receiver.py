"""Log receiver (接收端).

Stores complete lines per file in original order. Ingestion is idempotent:
the same (file_id, seq) re-delivered is recorded only once, so lost
acknowledgements and the resulting retries never duplicate rows.

Failure simulation modes (POST /admin/mode):
  * normal   - store, then ack (HTTP 200)
  * offline  - reject every ingest with HTTP 503 (nothing is stored)
  * ack_loss - store and commit, then drop the receipt (HTTP 500)
"""

import os
import sqlite3
import threading
import time

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel

DB_PATH = os.environ.get("DB_PATH", "/data/receiver.db")
os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)

lock = threading.Lock()
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.row_factory = sqlite3.Row
with db:
    db.execute("PRAGMA journal_mode=WAL")
    db.execute(
        """CREATE TABLE IF NOT EXISTS lines(
               file_id     TEXT NOT NULL,
               seq         INTEGER NOT NULL,
               text        TEXT NOT NULL,
               received_at REAL NOT NULL,
               PRIMARY KEY(file_id, seq)
           )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS files(
               file_id     TEXT PRIMARY KEY,
               path        TEXT,
               final_total INTEGER
           )"""
    )

MODE = {"mode": "normal"}  # normal | offline | ack_loss
stats = {"batches_acked": 0, "lines_offered": 0, "lines_stored": 0, "duplicates": 0}

app = FastAPI(title="log-receiver", version="1.0.0")


class Line(BaseModel):
    seq: int
    text: str


class Batch(BaseModel):
    file_id: str
    path: str | None = None
    lines: list[Line]
    final_total: int | None = None


class ModeIn(BaseModel):
    mode: str


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse("/docs")


@app.get("/health")
def health():
    return {"ok": True}


@app.post("/ingest")
def ingest(batch: Batch):
    if MODE["mode"] == "offline":
        raise HTTPException(503, "receiver offline (simulated)")
    stored = duplicates = 0
    with lock:
        for line in batch.lines:
            cur = db.execute(
                "INSERT OR IGNORE INTO lines(file_id,seq,text,received_at)"
                " VALUES(?,?,?,?)",
                (batch.file_id, line.seq, line.text, time.time()),
            )
            if cur.rowcount:
                stored += 1
            else:
                duplicates += 1
        db.execute(
            "INSERT INTO files(file_id,path) VALUES(?,?)"
            " ON CONFLICT(file_id) DO UPDATE SET path=excluded.path",
            (batch.file_id, batch.path),
        )
        if batch.final_total is not None:
            db.execute(
                "UPDATE files SET final_total=? WHERE file_id=?",
                (batch.final_total, batch.file_id),
            )
        db.commit()
    stats["lines_offered"] += len(batch.lines)
    stats["lines_stored"] += stored
    stats["duplicates"] += duplicates
    if MODE["mode"] == "ack_loss":
        # committed above, but the receipt never reaches the collector
        raise HTTPException(500, "ack lost after commit (simulated)")
    stats["batches_acked"] += 1
    return {"ok": True, "stored": stored, "duplicates": duplicates}


@app.get("/lines")
def get_lines(file_id: str, limit: int = 10000):
    with lock:
        rows = db.execute(
            "SELECT seq,text,received_at FROM lines WHERE file_id=? ORDER BY seq LIMIT ?",
            (file_id, limit),
        ).fetchall()
    return {
        "file_id": file_id,
        "count": len(rows),
        "lines": [{"seq": r["seq"], "text": r["text"]} for r in rows],
    }


@app.get("/files")
def list_files():
    out = []
    with lock:
        files = db.execute("SELECT * FROM files ORDER BY path").fetchall()
        for f in files:
            rows = db.execute(
                "SELECT seq FROM lines WHERE file_id=? ORDER BY seq", (f["file_id"],)
            ).fetchall()
            seqs = [r["seq"] for r in rows]
            have = set(seqs)
            missing = [s for s in range(seqs[-1] + 1) if s not in have] if seqs else []
            final_total = f["final_total"]
            out.append(
                {
                    "file_id": f["file_id"],
                    "path": f["path"],
                    "count": len(seqs),
                    "max_seq": seqs[-1] if seqs else None,
                    "missing_seqs": missing[:50],
                    "final_total": final_total,
                    "complete": final_total is not None
                    and len(seqs) == final_total
                    and not missing,
                }
            )
    return {"files": out}


@app.get("/stats")
def get_stats():
    return {**stats, "mode": MODE["mode"]}


@app.get("/admin/mode")
def get_mode():
    return {"mode": MODE["mode"]}


@app.post("/admin/mode")
def set_mode(body: ModeIn):
    if body.mode not in ("normal", "offline", "ack_loss"):
        raise HTTPException(400, "mode must be one of: normal, offline, ack_loss")
    MODE["mode"] = body.mode
    return {"mode": MODE["mode"]}


@app.post("/admin/reset")
def reset():
    with lock:
        db.execute("DELETE FROM lines")
        db.execute("DELETE FROM files")
        db.commit()
    MODE["mode"] = "normal"
    stats.update(batches_acked=0, lines_offered=0, lines_stored=0, duplicates=0)
    return {"ok": True}
