"""End-to-end real-process test; an isolated temporary SQLite DB only."""
import json, pathlib, signal, sqlite3, subprocess, sys, tempfile, select
binary = pathlib.Path(sys.argv[1]).resolve()
workers = []
def read(p):
    ready, _, _ = select.select([p.stdout], [], [], 12)
    assert ready, f"worker {p.pid} timed out"
    raw = p.stdout.readline()
    assert raw, f"worker {p.pid} exited: {p.poll()}"
    return json.loads(raw)
def spawn(db, label, *flags):
    p = subprocess.Popen([binary, db, label, *flags], stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, text=True, bufsize=1)
    workers.append(p)
    assert read(p)["ready"] == label
    return p
def send(p, **message):
    p.stdin.write(json.dumps(message) + "\n")
    p.stdin.flush()
def ask(p, **message):
    send(p, **message)
    return read(p)
def apply(p, op, delta, agent="agent-1"):
    return ask(p, kind="apply", agent=agent, operation=op, delta=delta)
def state(p, agent="agent-1"):
    return ask(p, kind="read", agent=agent)["ok"]
def kill(p):
    p.send_signal(signal.SIGKILL)
    assert p.wait(timeout=10) == -signal.SIGKILL
try:
    with tempfile.TemporaryDirectory() as d:
        db = str(pathlib.Path(d) / "actors.sqlite")
        a = spawn(db, "worker-a")
        b = spawn(db, "worker-b")
        result = apply(a, "op-1", 7)
        assert result == {"worker":"worker-a","agent":"agent-1","ok":{"result":7,"duplicate":False}}
        kill(a)
        assert state(b) == {"count":7,"effects":1}, "acknowledged state lost"
        assert apply(b, "op-1", 7)["ok"] == {"result":7,"duplicate":True}
        assert "different input" in apply(b, "op-1", 9)["error"]
        assert state(b, "agent-2") == {"count":0,"effects":0}
        assert apply(b, "op-1", 99, "agent-2")["ok"]["result"] == 99
        assert state(b) == {"count":7,"effects":1}
        # Second worker dies after commit before ACK. The client cannot tell if
        # the operation succeeded, so uses the SAME operation ID on retry.
        c = spawn(db, "worker-c", "--crash-after-commit")
        send(c, kind="apply", agent="agent-1", operation="op-2", delta=5)
        assert c.wait(timeout=12) == 88
        assert c.stdout.read() == "", "unexpected acknowledgment"
        assert apply(b, "op-2", 5)["ok"] == {"result":12,"duplicate":True}
        assert state(b) == {"count":12,"effects":2}
        # Two live workers race the same synthetic effect; the DB uniqueness
        # boundary, not cross-process actor ownership, enforces deduplication.
        e = spawn(db, "worker-e")
        for p in (b,e): send(p, kind="apply", agent="agent-1", operation="op-3", delta=3)
        results = [read(p)["ok"] for p in (b,e)]
        assert sorted(x["duplicate"] for x in results) == [False,True]
        assert all(x["result"] == 15 for x in results)
        assert state(b) == {"count":15,"effects":3}
        assert apply(e, "op-4", 0)["ok"] == {"result":15,"duplicate":False}
        assert "overflow" in apply(e, "overflow", 9223372036854775807)["error"]
        assert state(b) == {"count":15,"effects":4}
        assert apply(e, "op-1", 7)["ok"]["result"] == 7  # original response
        with sqlite3.connect(db) as conn:
            assert conn.execute("pragma integrity_check").fetchone()[0] == "ok"
            assert conn.execute("select count(*) from effect_log where agent='agent-1'").fetchone()[0] == 4
        print("PASS: distinct Ractor workers; SIGKILL after ACK; commit-before-ACK exit; retry; concurrent duplicate race; collision & overflow; per-key isolation; SQLite integrity")
finally:
    for p in workers:
        if p.poll() is None:
            p.terminate()
            try: p.wait(timeout=3)
            except subprocess.TimeoutExpired: p.kill(); p.wait(timeout=3)
