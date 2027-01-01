"""Real-process PostgreSQL delivery/ACK crash tests, dedicated empty DB only."""
import json
import os
import pathlib
import select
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
    raw = p.stdout.readline()
    assert raw, f"worker {p.pid} exited: {p.poll()}"
    return json.loads(raw)


def spawn(label, *flags):
    p = subprocess.Popen(
        [BINARY, "--postgres", label, *flags], stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, text=True, bufsize=1,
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
    return ask(p, kind="acquire", agent=agent, expected_epoch=expected)["ok"]


def apply(p, epoch, operation, delta, agent="agent-1"):
    return ask(p, kind="apply", agent=agent, epoch=epoch, operation=operation, delta=delta)


def dispatch(p, agent="agent-1"):
    return ask(p, kind="dispatch", agent=agent)


def crash(p, exit_code, **message):
    send(p, **message)
    assert p.wait(timeout=35) == exit_code
    assert p.stdout.read() == "", "unexpected acknowledgment"


def state(p, agent="agent-1"):
    return ask(p, kind="read", agent=agent)["ok"]


def receipt(agent, operation, result, epoch, duplicate):
    return {
        "event": {"agent": agent, "operation": operation},
        "result": result, "epoch": epoch,
        "duplicate_delivery": duplicate, "acknowledged": True,
    }


def status(agent, operation):
    return sql(
        "SELECT o.acknowledged::text || ':' || count(c.operation)::text "
        "FROM outbox_intent o LEFT JOIN synthetic_consumer c USING(agent,operation) "
        f"WHERE o.agent='{agent}' AND o.operation='{operation}' GROUP BY o.acknowledged"
    )


def wait_for(path):
    deadline = time.monotonic() + 15
    while not path.exists():
        assert time.monotonic() < deadline, "dispatcher did not reach delivery barrier"
        time.sleep(0.01)


assert sql("SELECT current_database()").startswith("ractor_fencing_test_")
assert sql("SELECT count(*) FROM pg_tables WHERE schemaname='public'") == "0", "requires empty test database"

# Reproduce the prior published schema and its still-undelivered intent.
# Startup must preserve that row, making it pending without inventing effects.
sql("""
    CREATE TABLE placement (
        agent TEXT PRIMARY KEY, owner TEXT, epoch BIGINT NOT NULL CHECK(epoch>=0),
        CHECK ((epoch=0 AND owner IS NULL) OR (epoch>0 AND owner IS NOT NULL)));
    CREATE TABLE agent_state (
        agent TEXT PRIMARY KEY REFERENCES placement(agent), count BIGINT NOT NULL);
    CREATE TABLE operation_ledger (
        agent TEXT NOT NULL REFERENCES placement(agent), operation TEXT NOT NULL,
        delta BIGINT NOT NULL, result BIGINT NOT NULL, epoch BIGINT NOT NULL,
        PRIMARY KEY(agent,operation));
    CREATE TABLE outbox_intent (
        agent TEXT NOT NULL, operation TEXT NOT NULL, result BIGINT NOT NULL,
        epoch BIGINT NOT NULL, PRIMARY KEY(agent,operation),
        FOREIGN KEY(agent,operation) REFERENCES operation_ledger(agent,operation));
    INSERT INTO placement VALUES ('legacy','old-worker',1);
    INSERT INTO agent_state VALUES ('legacy',41);
    INSERT INTO operation_ledger VALUES ('legacy','old-op',41,41,1);
    INSERT INTO outbox_intent VALUES ('legacy','old-op',41,1);
""")
try:
    a = spawn("owner-a", "--crash-after-commit")
    assert status("legacy", "old-op") == "false:0"
    assert acquire(a, 0) == {"owner": "owner-a", "epoch": 1}
    crash(a, 88, kind="apply", agent="agent-1", epoch=1, operation="first", delta=7)
    # The actor died without a client response before any dispatch occurred.
    assert status("agent-1", "first") == "false:0"
    b = spawn("owner-b")
    assert acquire(b, 1) == {"owner": "owner-b", "epoch": 2}
    assert apply(b, 2, "first", 7)["ok"] == {"result": 7, "duplicate": True}
    assert "different input" in apply(b, 2, "first", 8)["error"]
    assert state(b)["count"] == 7
    assert state(b)["effects"] == state(b)["outbox"] == 1

    before = spawn("dispatch-before", "--crash-before-delivery")
    crash(before, 89, kind="dispatch", agent="agent-1")
    assert status("agent-1", "first") == "false:0"

    after = spawn("dispatch-after", "--crash-after-delivery")
    crash(after, 90, kind="dispatch", agent="agent-1")
    # Independent synthetic consumer commit survives, but the outbox is still pending.
    assert status("agent-1", "first") == "false:1"
    assert sql("SELECT result||':'||epoch FROM synthetic_consumer WHERE agent='agent-1'") == "7:1"
    d = spawn("dispatcher")
    assert dispatch(d)["ok"] == receipt("agent-1", "first", 7, 1, True)
    assert status("agent-1", "first") == "true:1"
    assert dispatch(d)["ok"] == {"pending": False}
    assert dispatch(d, "legacy")["ok"] == receipt("legacy", "old-op", 41, 1, False)
    assert status("legacy", "old-op") == "true:1"

    # Two distinct worker processes read one pending ID before either delivers.
    # They acquire no actor placement and don't block owner reassignment.
    assert apply(b, 2, "concurrent", 3)["ok"]["result"] == 10
    with tempfile.TemporaryDirectory() as left, tempfile.TemporaryDirectory() as right:
        p = spawn("dispatch-left", "--pause-before-delivery", left)
        q = spawn("dispatch-right", "--pause-before-delivery", right)
        assert p.pid != q.pid
        send(p, kind="dispatch", agent="agent-1")
        send(q, kind="dispatch", agent="agent-1")
        wait_for(pathlib.Path(left) / "waiting")
        wait_for(pathlib.Path(right) / "waiting")
        assert status("agent-1", "concurrent") == "false:0"
        c = spawn("owner-c")
        assert acquire(c, 2) == {"owner": "owner-c", "epoch": 3}
        assert "stale owner" in apply(b, 2, "stale", 100)["error"]
        (pathlib.Path(left) / "release").touch()
        (pathlib.Path(right) / "release").touch()
        replies = [read(p)["ok"], read(q)["ok"]]
        assert sorted(r["duplicate_delivery"] for r in replies) == [False, True]
        assert all(r == receipt("agent-1", "concurrent", 10, 2, r["duplicate_delivery"]) for r in replies)
        assert status("agent-1", "concurrent") == "true:1"
        assert dispatch(d)["ok"] == {"pending": False}

    # Failed event insertion cannot leave state, a ledger row, or a delivery.
    sql("""
        CREATE FUNCTION fail_event() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'test event rollback'; END $$;
        CREATE TRIGGER fail_event BEFORE INSERT ON outbox_intent
          FOR EACH ROW EXECUTE FUNCTION fail_event();
    """)
    baseline = state(c)
    assert "error" in apply(c, 3, "retry", 2)
    assert state(c) == baseline
    assert sql("SELECT count(*) FROM operation_ledger WHERE operation='retry'") == "0"
    assert status("agent-1", "retry") == ""
    assert dispatch(d)["ok"] == {"pending": False}
    sql("DROP TRIGGER fail_event ON outbox_intent; DROP FUNCTION fail_event()")
    assert apply(c, 3, "retry", 2)["ok"]["result"] == 12

    # Failure before consumer commit must leave an undelivered pending row.
    sql("""
        CREATE FUNCTION fail_consumer() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'test delivery rollback'; END $$;
        CREATE TRIGGER fail_consumer BEFORE INSERT ON synthetic_consumer
          FOR EACH ROW EXECUTE FUNCTION fail_consumer();
    """)
    assert "error" in dispatch(d)
    assert status("agent-1", "retry") == "false:0"
    sql("DROP TRIGGER fail_consumer ON synthetic_consumer; DROP FUNCTION fail_consumer()")

    # A failed ACK after consumer commit leaves pending, and a later retry
    # obtains the same receipt, with no second consumer effect.
    sql("""
        CREATE FUNCTION fail_ack() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'test acknowledgment rollback'; END $$;
        CREATE TRIGGER fail_ack BEFORE UPDATE ON outbox_intent
          FOR EACH ROW EXECUTE FUNCTION fail_ack();
    """)
    assert "error" in dispatch(d)
    assert status("agent-1", "retry") == "false:1"
    sql("DROP TRIGGER fail_ack ON outbox_intent; DROP FUNCTION fail_ack()")
    assert dispatch(d)["ok"] == receipt("agent-1", "retry", 12, 3, True)
    assert status("agent-1", "retry") == "true:1"

    # Verify IDs are namespaced by actor key, not operation alone.
    assert acquire(c, 0, "agent-2")["epoch"] == 1
    assert apply(c, 1, "first", 99, "agent-2")["ok"]["result"] == 99
    assert dispatch(d, "agent-2")["ok"] == receipt("agent-2", "first", 99, 1, False)
    assert status("agent-2", "first") == "true:1"
    assert state(c) == {"owner":"owner-c","epoch":3,"count":12,"effects":3,"outbox":3}

    # Corrupt receipt is an explicit fixture fault, not a genuine delivery.
    # An ID collision with different payload must not acknowledge the intent.
    assert acquire(c, 0, "collision-agent")["epoch"] == 1
    assert apply(c, 1, "collision", 2, "collision-agent")["ok"]["result"] == 2
    sql("INSERT INTO synthetic_consumer VALUES ('collision-agent','collision',999,1)")
    assert "different payload" in dispatch(d, "collision-agent")["error"]
    assert status("collision-agent", "collision") == "false:1"
    # Repair only the deliberately corrupt disposable fixture for the retry.
    sql("DELETE FROM synthetic_consumer WHERE agent='collision-agent'")
    assert dispatch(d, "collision-agent")["ok"] == receipt("collision-agent", "collision", 2, 1, False)
    assert status("collision-agent", "collision") == "true:1"
    assert sql("SELECT count(*) FROM outbox_intent WHERE NOT acknowledged") == "0"
    assert sql("SELECT count(*) FROM synthetic_consumer") == "6"
    assert sql("SELECT count(*) FROM outbox_intent") == "6"
    assert sql("SELECT count(*) FROM operation_ledger") == "6"
    assert dispatch(spawn("restart"))["ok"] == {"pending": False}
    print("PASS: transactional outbox; existing-intent migration; crash-before-delivery; crash-after-consumer-before-ACK; stable retry identity; two-dispatcher deduplication after owner handoff; atomic event/consumer/ACK rollback; per-key isolation; mismatched receipt rejection; restart")
finally:
    for process in WORKERS:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
