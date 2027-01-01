"""Exercise the real Ractor CLI against a dedicated, empty PostgreSQL test DB."""
import json
import os
import pathlib
import select
import signal
import subprocess
import sys
import tempfile
import time

BINARY = pathlib.Path(sys.argv[1]).resolve()
DSN = os.environ["ACTOR_TEST_POSTGRES_URL"]
WORKERS = []


def sql(query):
    return subprocess.check_output(
        ["psql", "-X", "-v", "ON_ERROR_STOP=1", "-At", DSN, "-c", query], text=True
    ).strip()


def read(p):
    ready, _, _ = select.select([p.stdout], [], [], 35)
    assert ready, f"worker {p.pid} timed out"
    line = p.stdout.readline()
    assert line, f"worker {p.pid} exited: {p.poll()}"
    return json.loads(line)


def spawn(label, *flags):
    p = subprocess.Popen(
        [BINARY, "--postgres", label, *flags],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1,
    )
    WORKERS.append(p)
    assert read(p)["ready"] == label
    return p


def send(p, **message):
    p.stdin.write(json.dumps(message) + "\n")
    p.stdin.flush()


def ask(p, **message):
    send(p, **message)
    return read(p)


def acquire(p, expected, agent="agent-1"):
    return ask(p, kind="acquire", agent=agent, expected_epoch=expected)


def apply(p, epoch, operation, delta, agent="agent-1"):
    return ask(p, kind="apply", agent=agent, epoch=epoch, operation=operation, delta=delta)


def state(p, agent="agent-1"):
    return ask(p, kind="read", agent=agent)["ok"]


def wait_for(path):
    deadline = time.monotonic() + 15
    while not path.exists():
        assert time.monotonic() < deadline, "actor never reached pre-transaction barrier"
        time.sleep(0.01)


def kill(p):
    p.send_signal(signal.SIGKILL)
    assert p.wait(timeout=10) == -signal.SIGKILL


assert sql("SELECT current_database()").startswith("ractor_fencing_test_")
assert sql("SELECT count(*) FROM pg_tables WHERE schemaname='public'") == "0", "requires empty test database"
try:
    with tempfile.TemporaryDirectory() as temp:
        barrier = pathlib.Path(temp)
        a = spawn("worker-a", "--pause-before-apply", temp)
        b = spawn("worker-b")
        assert a.pid != b.pid
        assert acquire(a, 0)["ok"] == {"owner": "worker-a", "epoch": 1}
        send(a, kind="apply", agent="agent-1", epoch=1, operation="X", delta=7)
        wait_for(barrier / "waiting")
        # A's actor has received X but has not started the DB transaction.
        # B can acquire and commit independently of A's pause.
        assert acquire(b, 1)["ok"] == {"owner": "worker-b", "epoch": 2}
        assert apply(b, 2, "Y", 5)["ok"] == {"result": 5, "duplicate": False}
        (barrier / "release").touch()
        assert "stale owner" in read(a)["error"]
        assert "stale owner" in apply(a, 1, "Y", 5)["error"]
        assert "stale owner" in apply(a, 2, "X", 7)["error"]
        assert "placement changed" in acquire(a, 1)["error"]
        assert state(b) == {"owner": "worker-b", "epoch": 2, "count": 5, "effects": 1, "outbox": 1}
        assert sql("SELECT operation||':'||epoch FROM operation_ledger WHERE agent='agent-1'") == "Y:2"
        assert sql("SELECT operation||':'||epoch FROM outbox_intent WHERE agent='agent-1'") == "Y:2"
        assert apply(b, 2, "Y", 5)["ok"] == {"result": 5, "duplicate": True}
        assert "different input" in apply(b, 2, "Y", 9)["error"]
        assert apply(b, 2, "X", 7)["ok"] == {"result": 12, "duplicate": False}
        assert acquire(a, 0, "agent-2")["ok"]["epoch"] == 1
        assert apply(a, 1, "Y", 99, "agent-2")["ok"]["result"] == 99
        assert state(a, "agent-2")["count"] == 99
        assert state(b)["count"] == 12
        # Force a DB-side failure after application updated state and ledger,
        # before the intent insert can complete. The transaction must roll back.
        sql("""
            CREATE FUNCTION reject_test_intent() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF NEW.operation = 'rollback' THEN RAISE EXCEPTION 'test rollback'; END IF;
              RETURN NEW;
            END $$;
            CREATE TRIGGER reject_test_intent BEFORE INSERT ON outbox_intent
              FOR EACH ROW EXECUTE FUNCTION reject_test_intent();
        """)
        baseline = state(b)
        assert "error" in apply(b, 2, "rollback", 123)
        assert state(b) == baseline
        assert sql("SELECT count(*) FROM operation_ledger WHERE operation='rollback'") == "0"
        assert sql("SELECT count(*) FROM outbox_intent WHERE operation='rollback'") == "0"
        sql("DROP TRIGGER reject_test_intent ON outbox_intent; DROP FUNCTION reject_test_intent()")
        assert apply(b, 2, "rollback", 1)["ok"]["result"] == 13
        assert "overflow" in apply(b, 2, "overflow", 9223372036854775807)["error"]
        # A and B race a compare-and-swap acquisition of another key.
        for p in (a, b):
            send(p, kind="acquire", agent="race", expected_epoch=0)
        replies = [read(p) for p in (a, b)]
        assert sum("ok" in r for r in replies) == 1
        assert sum("placement changed" in r.get("error", "") for r in replies) == 1
        # Crash after acknowledged commit, then distinct process takes over.
        kill(b)
        c = spawn("worker-c", "--crash-after-commit")
        assert acquire(c, 2)["ok"]["epoch"] == 3
        assert state(c)["count"] == 13
        send(c, kind="apply", agent="agent-1", epoch=3, operation="Z", delta=10)
        assert c.wait(timeout=35) == 88
        assert c.stdout.read() == "", "commit-before-ACK hook acknowledged unexpectedly"
        d = spawn("worker-d")
        assert acquire(d, 3)["ok"]["epoch"] == 4
        assert apply(d, 4, "Z", 10)["ok"] == {"result": 23, "duplicate": True}
        assert state(d) == {"owner":"worker-d","epoch":4,"count":23,"effects":4,"outbox":4}
        assert sql("SELECT string_agg(operation||':'||epoch,',' ORDER BY operation COLLATE \"C\") FROM outbox_intent WHERE agent='agent-1'") == "X:2,Y:2,Z:3,rollback:2"
        print("PASS: real two-worker fenced takeover; stale writes/replay rejected; idempotency; CAS race; per-key isolation; DB-trigger rollback; SIGKILL; commit-before-ACK restart; coherent readback")
finally:
    for process in WORKERS:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
