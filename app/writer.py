"""Sample log writer (样例写进程).

Simulates a long-running process that rotates its log by rename *without*
reopening it: after `app.log` becomes `app.log.N`, the old file descriptor
stays open and can still append late lines to the rotated file until
POST /close_old closes it.

Everything is driven over HTTP so the whole drill can be run from /docs.
The writer also maintains /logs/.writer_open.json listing the files it
currently holds open for writing — the collector uses it (plus a /proc
cross-check) to decide when a rotated file is really closed.
"""

import json
import os
import threading
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse

LOG_DIR = os.environ.get("LOG_DIR", "/logs")
LIVE_NAME = os.environ.get("LIVE_NAME", "app.log")
LIVE_PATH = os.path.join(LOG_DIR, LIVE_NAME)
HINT_PATH = os.path.join(LOG_DIR, ".writer_open.json")

lock = threading.Lock()
state = {
    "counter": 0,
    "rotations": 0,
    "live_f": None,
    "old": [],          # [{"name": str, "f": file, "open": bool}]
    "files_lines": {},  # name -> [text, ...]  (ground truth for the drill)
}


def _write_hint():
    names = [LIVE_NAME] + [o["name"] for o in state["old"] if o["open"]]
    tmp = HINT_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump({"open_for_write": names, "updated": time.time()}, fh)
    os.replace(tmp, HINT_PATH)


def _open_live():
    state["live_f"] = open(LIVE_PATH, "a", buffering=1, encoding="utf-8")
    state["files_lines"].setdefault(LIVE_NAME, [])


def _write_lines(fh, name, n, tag):
    written = []
    for _ in range(n):
        state["counter"] += 1
        text = f"{tag}-{state['counter']:06d}"
        fh.write(text + "\n")
        written.append(text)
    fh.flush()
    state["files_lines"].setdefault(name, []).extend(written)
    return written


@asynccontextmanager
async def lifespan(_app):
    os.makedirs(LOG_DIR, exist_ok=True)
    with lock:
        _open_live()
        _write_hint()
    yield
    with lock:
        try:
            state["live_f"].close()
        except Exception:
            pass
        for o in state["old"]:
            try:
                o["f"].close()
            except Exception:
                pass


app = FastAPI(title="log-writer", version="1.0.0", lifespan=lifespan)


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse("/docs")


@app.get("/health")
def health():
    return {"ok": True}


@app.post("/write")
def write(n: int = 1, tag: str = "live"):
    """Append n lines to the current live file."""
    with lock:
        if state["live_f"] is None:
            raise HTTPException(409, "live file not open")
        return {"file": LIVE_NAME, "written": _write_lines(state["live_f"], LIVE_NAME, n, tag)}


@app.post("/rotate")
def rotate():
    """Rename app.log -> app.log.N and open a fresh app.log.

    The old descriptor is kept open: late lines can still be appended to the
    rotated file via /write_old until /close_old is called.
    """
    with lock:
        state["rotations"] += 1
        rotated = f"{LIVE_NAME}.{state['rotations']}"
        old_fh = state["live_f"]
        old_fh.flush()
        os.rename(LIVE_PATH, os.path.join(LOG_DIR, rotated))
        state["files_lines"][rotated] = state["files_lines"].pop(LIVE_NAME, [])
        state["old"].append({"name": rotated, "f": old_fh, "open": True})
        _open_live()
        _write_hint()
        return {"rotated_to": rotated, "old_fd_kept_open": True}


@app.post("/write_old")
def write_old(n: int = 1, tag: str = "late", index: int = -1):
    """Append n lines through the kept-open descriptor of a rotated file."""
    with lock:
        open_old = [o for o in state["old"] if o["open"]]
        if not open_old:
            raise HTTPException(409, "no rotated file is still open")
        try:
            target = open_old[index]
        except IndexError:
            raise HTTPException(404, f"no open rotated file at index {index}")
        written = _write_lines(target["f"], target["name"], n, tag)
        return {"file": target["name"], "written": written}


@app.post("/close_old")
def close_old(index: int = -1):
    """Close the descriptor of a rotated file (the writer is done with it)."""
    with lock:
        open_old = [o for o in state["old"] if o["open"]]
        if not open_old:
            raise HTTPException(409, "no rotated file is still open")
        try:
            target = open_old[index]
        except IndexError:
            raise HTTPException(404, f"no open rotated file at index {index}")
        target["f"].close()
        target["open"] = False
        _write_hint()
        return {"closed": target["name"]}


@app.get("/state")
def get_state():
    with lock:
        return {
            "counter": state["counter"],
            "rotations": state["rotations"],
            "open_rotated": [o["name"] for o in state["old"] if o["open"]],
            "files": {
                name: {"lines": len(texts), "texts": list(texts)}
                for name, texts in state["files_lines"].items()
            },
        }


@app.post("/admin/reset")
def reset():
    with lock:
        for fh in [state["live_f"], *[o["f"] for o in state["old"]]]:
            try:
                fh.close()
            except Exception:
                pass
        for name in os.listdir(LOG_DIR):
            if name == LIVE_NAME or name.startswith(LIVE_NAME + "."):
                try:
                    os.remove(os.path.join(LOG_DIR, name))
                except FileNotFoundError:
                    pass
        state.update(counter=0, rotations=0, old=[], files_lines={})
        _open_live()
        _write_hint()
    return {"ok": True}
