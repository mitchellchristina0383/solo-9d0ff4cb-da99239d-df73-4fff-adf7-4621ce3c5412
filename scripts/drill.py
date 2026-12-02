#!/usr/bin/env python3
"""End-to-end drill for the log-rotation deletion-advice demo.

Usage:
    python3 drill.py phase1   # everything up to the premature deletion
    python3 drill.py phase2   # run after the collector has been restarted

Service URLs come from COLLECTOR / RECEIVER / WRITER env vars.
Exit code is 0 only if every check passed.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request

C = os.environ.get("COLLECTOR", "http://localhost:8000")
R = os.environ.get("RECEIVER", "http://localhost:8001")
W = os.environ.get("WRITER", "http://localhost:8002")

FAILURES = []


def req(method, base, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            return exc.code, json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            return exc.code, {}


def check(desc, cond, detail=""):
    print(f"  [{'PASS' if cond else 'FAIL'}] {desc}" + (f" -- {detail}" if detail and not cond else ""))
    if not cond:
        FAILURES.append(desc)


def wait_until(desc, fn, timeout=45.0, interval=0.5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(interval)
    check(desc, False, f"timeout after {timeout}s")
    raise SystemExit(1)


def cfile(name):
    _, body = req("GET", C, "/files")
    for f in body["files"]:
        if f["name"] == name:
            return f
    return None


def writer_files():
    _, st = req("GET", W, "/state")
    return st["files"]


def receiver_texts():
    """name -> [text, ...] as stored at the receiver, in stored order."""
    _, body = req("GET", R, "/files")
    out = {}
    for f in body["files"]:
        name = f["path"].rsplit("/", 1)[-1]
        _, lines = req("GET", R, f"/lines?file_id={f['file_id']}")
        out[name] = [l["text"] for l in lines["lines"]]
    return out


def step(title):
    print(f"\n=== {title} ===")


def reset_all():
    req("POST", W, "/admin/reset")
    req("POST", C, "/admin/reset")
    req("POST", R, "/admin/reset")
    time.sleep(2.0)  # let the collector re-adopt the fresh live file


def phase1():
    step("0. reset all services")
    reset_all()

    step("1. writer appends 5 lines to the live file")
    req("POST", W, "/write?n=5")
    wait_until("live file journaled+acked",
               lambda: (f := cfile("app.log")) and f["total_lines"] >= 5 and f["pending"] == 0 and f)
    check("live file is active, not deletable",
          cfile("app.log")["state"] == "active" and not cfile("app.log")["deletable"])
    check("receiver stored the 5 lines in order",
          receiver_texts().get("app.log") == writer_files()["app.log"]["texts"])

    step("2. rotate by rename; writer keeps the old fd open")
    req("POST", W, "/rotate")
    req("POST", W, "/write_old?n=3")   # late lines land in app.log.1
    req("POST", W, "/write?n=4")       # new live file keeps flowing
    wait_until("app.log.1 seen as rotated_open with 8 lines",
               lambda: (f := cfile("app.log.1")) and f["state"] == "rotated_open"
               and f["total_lines"] == 8 and f)
    wait_until("new live file fully delivered while old file still open",
               lambda: (f := cfile("app.log")) and f["acked"] == 4 and f)
    check("old file still open -> retain",
          not cfile("app.log.1")["deletable"]
          and "still open" in cfile("app.log.1")["reason"])
    check("new file delivered while old file still open",
          cfile("app.log.1")["state"] == "rotated_open"
          and receiver_texts().get("app.log") == writer_files()["app.log"]["texts"])
    check("old file's 8 lines (5 + 3 late) received in order",
          receiver_texts().get("app.log.1") == writer_files()["app.log.1"]["texts"])

    step("3. receiver goes offline; advisor must still answer locally")
    req("POST", R, "/admin/mode", {"mode": "offline"})
    req("POST", W, "/write_old?n=2")  # app.log.1 -> 10 lines
    req("POST", W, "/write?n=2")      # app.log   -> 6 lines
    time.sleep(2.5)                   # collector journals, delivery fails
    f1 = cfile("app.log.1")
    check("offline: old file journaled up to 10 lines, pending > 0",
          f1["total_lines"] == 10 and f1["pending"] > 0, str(f1))
    _, deletable = req("GET", C, "/deletable")
    check("offline: /deletable answers and keeps everything",
          deletable["deletable"] == [] and len(deletable["retain"]) >= 2, str(deletable))

    step("4. writer closes the old file while receiver is still offline")
    req("POST", W, "/close_old")
    wait_until("app.log.1 closed",
               lambda: (f := cfile("app.log.1")) and f["state"] == "closed" and f)
    check("closed but unacknowledged -> still retain",
          not cfile("app.log.1")["deletable"]
          and "not yet acknowledged" in cfile("app.log.1")["reason"])

    step("5. receiver back online -> acks flow -> old file becomes deletable")
    req("POST", R, "/admin/mode", {"mode": "normal"})
    wait_until("app.log.1 deletable",
               lambda: (f := cfile("app.log.1")) and f["deletable"] and f)
    check("reason: closed and all lines acknowledged",
          cfile("app.log.1")["reason"] == "closed and all lines acknowledged")
    check("receiver has exactly the 10 lines, in order",
          receiver_texts().get("app.log.1") == writer_files()["app.log.1"]["texts"])

    step("6. ack_loss mode: receipts dropped after commit; resend must not duplicate")
    req("POST", W, "/rotate")          # live(6) -> app.log.2
    req("POST", W, "/write_old?n=3")   # app.log.2 -> 9
    req("POST", W, "/write?n=2")       # new live
    req("POST", R, "/admin/mode", {"mode": "ack_loss"})
    time.sleep(3.0)                    # collector retries against dropped receipts
    req("POST", R, "/admin/mode", {"mode": "normal"})
    req("POST", W, "/close_old")
    wait_until("app.log.2 deletable",
               lambda: (f := cfile("app.log.2")) and f["deletable"] and f)
    _, rstats = req("GET", R, "/stats")
    check("receiver saw duplicate deliveries (lost acks caused retries)",
          rstats["duplicates"] > 0, str(rstats))
    check("same line resent recorded only once (app.log.2 == 9 lines, in order)",
          receiver_texts().get("app.log.2") == writer_files()["app.log.2"]["texts"])

    step("7. premature deletion drill: close, take receiver offline, follow bad advice")
    # live gen3 already has 2 acked lines from step 6; everything written
    # after this point cannot be acked until the receiver comes back.
    req("POST", R, "/admin/mode", {"mode": "offline"})
    req("POST", W, "/write?n=3")       # live gen3 -> 5 lines (2 acked, 3 pending)
    req("POST", W, "/rotate")          # gen3 -> app.log.3
    req("POST", W, "/write_old?n=4")   # app.log.3 -> 9 lines (2 acked, 7 pending)
    req("POST", W, "/write?n=1")       # new live
    req("POST", W, "/close_old")
    wait_until("app.log.3 closed with 7 pending lines",
               lambda: (f := cfile("app.log.3")) and f["state"] == "closed"
               and f["total_lines"] == 9 and f["pending"] == 7 and f)
    _, legacy = req("GET", C, "/files/app.log.3/unsafe_legacy_advice")
    check("legacy advisor (unsafely) says deletable right after close",
          legacy["deletable"] is True, str(legacy))
    code, _ = req("DELETE", C, "/files/app.log.3")
    check("safe advisor refuses the delete (409)", code == 409, f"got {code}")
    code, deleted = req("DELETE", C, "/files/app.log.3?force=true")
    check("operator forces the delete anyway (simulating the bad advice)",
          code == 200 and deleted["deleted"] and deleted["pending_lines_kept_in_journal"] == 7,
          f"code={code} body={deleted}")
    check("file gone from disk, journal keeps the 7 pending lines",
          cfile("app.log.3")["on_disk"] is False and cfile("app.log.3")["pending"] == 7)
    print("\n*** now restart the collector (docker compose restart collector), "
          "then run: drill.py phase2 ***")


def phase2():
    step("8. after collector restart (receiver still offline)")
    f3 = wait_until("app.log.3 known again, deleted, 7 pending",
                    lambda: (f := cfile("app.log.3")) and f["state"] == "closed"
                    and not f["on_disk"] and f["pending"] == 7 and f)
    check("journal survived the restart with the 7 undelivered lines",
          f3["total_lines"] == 9 and f3["acked"] == 2, str(f3))
    _, detail = req("GET", C, "/files/app.log.3")
    check("pending lines in the journal match the writer's last 7 lines",
          [l["text"] for l in detail["pending_lines"]]
          == writer_files()["app.log.3"]["texts"][-7:])

    step("9. receiver recovers -> collector backfills from the journal")
    req("POST", R, "/admin/mode", {"mode": "normal"})
    wait_until("app.log.3 fully acknowledged after recovery",
               lambda: (f := cfile("app.log.3")) and f["pending"] == 0 and f["acked"] == 9 and f)
    check("deleted file's 7 pending lines backfilled exactly once, in order",
          receiver_texts().get("app.log.3") == writer_files()["app.log.3"]["texts"])

    step("10. final consistency across every file")
    wait_until("nothing pending anywhere",
               lambda: all(f["pending"] == 0 for f in req("GET", C, "/files")[1]["files"]))
    received = receiver_texts()
    ok = True
    for name, info in writer_files().items():
        if received.get(name) != info["texts"]:
            ok = False
            check(f"receiver == writer for {name}", False,
                  f"receiver={received.get(name)} writer={info['texts']}")
    check("every file: receiver holds exactly the writer's lines, in order, once", ok)
    _, deletable = req("GET", C, "/deletable")
    check("app.log.1 and app.log.2 reported deletable",
          sorted(deletable["deletable"]) == ["app.log.1", "app.log.2"], str(deletable))
    _, rfiles = req("GET", R, "/files")
    complete = {f["path"].rsplit("/", 1)[-1]: f["complete"] for f in rfiles["files"]}
    check("receiver confirms closed files complete (final_total matched)",
          all(complete.get(n) for n in ("app.log.1", "app.log.2", "app.log.3")), str(complete))
    _, rstats = req("GET", R, "/stats")
    check("duplicates were absorbed (exactly-once stored)", rstats["duplicates"] > 0
          and rstats["lines_stored"] == rstats["lines_offered"] - rstats["duplicates"],
          str(rstats))


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ("phase1", "phase2"):
        print(__doc__)
        return 2
    {"phase1": phase1, "phase2": phase2}[sys.argv[1]]()
    print(f"\n{'ALL CHECKS PASSED' if not FAILURES else f'{len(FAILURES)} CHECK(S) FAILED'}")
    return 0 if not FAILURES else 1


if __name__ == "__main__":
    sys.exit(main())
