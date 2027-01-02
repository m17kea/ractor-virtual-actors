"""Real receiver and sender processes, separate disposable PostgreSQL databases."""
import json
import os
import pathlib
import select
import socket
import subprocess
import sys
import tempfile
import threading
import time

BINARY = pathlib.Path(sys.argv[1]).resolve()
SENDER_DSN = os.environ["ACTOR_TEST_POSTGRES_URL"]
RECEIVER_DSN = os.environ["ACTOR_TEST_CONSUMER_POSTGRES_URL"]
PROCESSES = []


def sql(dsn, query):
    return subprocess.check_output(
        ["psql", "-X", "-v", "ON_ERROR_STOP=1", "-At", dsn, "-c", query],
        text=True,
    ).strip()


def sender_sql(query):
    return sql(SENDER_DSN, query)


def receiver_sql(query):
    return sql(RECEIVER_DSN, query)


def read(process):
    ready, _, _ = select.select([process.stdout], [], [], 35)
    assert ready, f"process {process.pid} timed out"
    line = process.stdout.readline()
    assert line, f"process {process.pid} exited: {process.poll()}"
    return json.loads(line)


def child_env():
    return {k: v for k, v in os.environ.items() if not k.startswith("PG") and k not in {
        "ACTOR_TEST_POSTGRES_URL", "ACTOR_TEST_CONSUMER_POSTGRES_URL",
        "ACTOR_TEST_CONSUMER_ADDR", "ACTOR_TEST_CONSUMER_ID",
    }}


def receiver(*flags):
    env = child_env()
    env["ACTOR_TEST_CONSUMER_POSTGRES_URL"] = RECEIVER_DSN
    p = subprocess.Popen(
        [BINARY, "--consumer", "127.0.0.1:0", *flags],
        env=env, stdout=subprocess.PIPE, text=True, bufsize=1,
    )
    PROCESSES.append(p)
    details = read(p)
    assert details["ready"] == "consumer" and details["pid"] == p.pid
    return p, details


def worker_env(details):
    env = child_env()
    env.update(
        ACTOR_TEST_POSTGRES_URL=SENDER_DSN,
        ACTOR_TEST_CONSUMER_ADDR=details["address"],
        ACTOR_TEST_CONSUMER_ID=details["receiver"],
    )
    return env


def worker(label, details, *flags):
    p = subprocess.Popen(
        [BINARY, "--postgres-independent", label, *flags],
        env=worker_env(details), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        text=True, bufsize=1,
    )
    PROCESSES.append(p)
    ready = read(p)
    assert ready["ready"] == label and ready["pid"] == p.pid
    return p


def rejects_worker(details, mode, expected):
    p = subprocess.run(
        [BINARY, mode, "rejected"],
        env=worker_env(details), input="", capture_output=True, text=True, timeout=15,
    )
    assert p.returncode != 0 and not p.stdout and expected in p.stderr, p


def rejects_receiver(dsn, address, expected):
    env = child_env()
    env["ACTOR_TEST_CONSUMER_POSTGRES_URL"] = dsn
    p = subprocess.run(
        [BINARY, "--consumer", address], env=env, capture_output=True,
        text=True, timeout=15,
    )
    assert p.returncode != 0 and not p.stdout and expected in p.stderr, p


def send(p, **message):
    p.stdin.write(json.dumps(message) + "\n")
    p.stdin.flush()


def ask(p, **message):
    send(p, **message)
    return read(p)


def acquire(p, expected, agent="agent"):
    return ask(p, kind="acquire", agent=agent, expected_epoch=expected)["ok"]


def apply(p, epoch, operation, delta, agent="agent"):
    return ask(p, kind="apply", agent=agent, operation=operation, epoch=epoch, delta=delta)


def dispatch(p, operation=None, agent="agent"):
    return ask(p, kind="dispatch", agent=agent, operation=operation)


def receipt(agent, operation, result, epoch, duplicate):
    return {
        "event": {"agent": agent, "operation": operation}, "result": result,
        "epoch": epoch, "duplicate_delivery": duplicate, "acknowledged": True,
    }


def local_status(agent, operation):
    return sender_sql(
        "SELECT o.acknowledged::text || ':' || count(r.operation)::text "
        "FROM outbox_intent o LEFT JOIN independent_receipt r USING(agent,operation) "
        f"WHERE o.agent='{agent}' AND o.operation='{operation}' GROUP BY o.acknowledged"
    )


def remote_status(agent, operation):
    # Independently query both rows, never use the sender's database for proof.
    return receiver_sql(
        "SELECT count(i.operation)::text||':'||count(e.operation)::text "
        "FROM consumer_inbox i LEFT JOIN consumer_effect e USING(agent,operation) "
        f"WHERE i.agent='{agent}' AND i.operation='{operation}'"
    )


def wait_for(path):
    deadline = time.monotonic() + 15
    while not path.exists():
        assert time.monotonic() < deadline, "dispatcher did not reach delivery barrier"
        time.sleep(0.01)


def raw_delivery(details, receiver_id, agent, operation, result, epoch):
    host, port = details["address"].rsplit(":", 1)
    with socket.create_connection((host, int(port)), timeout=5) as stream:
        message = {"receiver": receiver_id, "event": {
            "agent": agent, "operation": operation, "result": result, "epoch": epoch,
        }}
        stream.sendall(json.dumps(message).encode() + b"\n")
        return json.loads(stream.makefile("rb").readline())


sender_db = sender_sql("SELECT current_database()")
receiver_db = receiver_sql("SELECT current_database()")
assert sender_db.startswith("ractor_fencing_test_") and receiver_db.startswith("ractor_consumer_test_")
assert sender_db != receiver_db
for dsn in (SENDER_DSN, RECEIVER_DSN):
    assert sql(dsn, "SELECT count(*) FROM pg_tables WHERE schemaname='public'") == "0", "requires empty fixtures"

try:
    # A receiver process, not the dispatcher, exits immediately after its own
    # transaction commits, before it can transmit the receipt.
    crashing_receiver, original = receiver("--crash-after-consumer-commit")
    a = worker("a", original)
    assert acquire(a, 0) == {"owner": "a", "epoch": 1}
    assert apply(a, 1, "first", 7)["ok"] == {"result": 7, "duplicate": False}
    assert dispatch(a)["error"].startswith("retryable_delivery:")
    assert crashing_receiver.wait(timeout=10) == 91
    assert local_status("agent", "first") == "false:0"
    assert remote_status("agent", "first") == "1:1"
    assert receiver_sql("SELECT result||':'||epoch FROM consumer_effect WHERE operation='first'") == "7:1"
    assert dispatch(a)["error"].startswith("retryable_delivery:")  # endpoint still down
    assert local_status("agent", "first") == "false:0"

    # New independent process, same durable receiver DB/identity, different
    # ephemeral address. Sender recovery doesn't need the receiver credential.
    r1, current = receiver()
    assert current["receiver"] == original["receiver"]
    assert r1.pid != crashing_receiver.pid
    b = worker("b", current)
    assert acquire(b, 1) == {"owner": "b", "epoch": 2}
    assert apply(b, 2, "first", 7)["ok"] == {"result": 7, "duplicate": True}
    assert dispatch(b)["ok"] == receipt("agent", "first", 7, 1, True)
    assert local_status("agent", "first") == "true:1"
    assert remote_status("agent", "first") == "1:1"
    assert dispatch(b)["ok"] == {"pending": False}
    assert sender_sql("SELECT to_regclass('public.consumer_inbox') IS NULL") == "t"
    assert sender_sql("SELECT to_regclass('public.synthetic_consumer') IS NULL") == "t"
    assert receiver_sql("SELECT to_regclass('public.outbox_intent') IS NULL") == "t"
    assert receiver_sql("SELECT to_regclass('public.placement') IS NULL") == "t"

    # Never silently switch a sender database to synthetic or different sink.
    rejects_worker(current, "--postgres", "different delivery destination")
    wrong = dict(current, receiver="00000000-0000-0000-0000-000000000000")
    rejects_worker(wrong, "--postgres-independent", "different delivery destination")
    rejects_receiver(SENDER_DSN, "127.0.0.1:0", "ractor_consumer_test_")
    rejects_receiver(RECEIVER_DSN, "0.0.0.0:0", "127.0.0.1")
    rejected = raw_delivery(current, wrong["receiver"], "wrong-recipient", "op", 3, 1)
    assert rejected["status"] == "permanent" and remote_status("wrong-recipient", "op") == "0:0"

    assert apply(b, 2, "race", 8)["ok"]["result"] == 15
    r2, second = receiver()
    assert second["receiver"] == current["receiver"] and r2.pid != r1.pid
    # Two different dispatchers and two different receiver processes contend
    # for the same event in the same consumer DB, using stable identity.
    with tempfile.TemporaryDirectory() as left, tempfile.TemporaryDirectory() as right:
        p = worker("dispatch-left", current, "--pause-before-delivery", left)
        q = worker("dispatch-right", second, "--pause-before-delivery", right)
        send(p, kind="dispatch", agent="agent")
        send(q, kind="dispatch", agent="agent")
        wait_for(pathlib.Path(left) / "waiting")
        wait_for(pathlib.Path(right) / "waiting")
        assert local_status("agent", "race") == "false:0"
        c = worker("c", current)
        assert acquire(c, 2) == {"owner": "c", "epoch": 3}
        assert "stale owner" in apply(b, 2, "stale", 100)["error"]
        (pathlib.Path(left) / "release").touch()
        (pathlib.Path(right) / "release").touch()
        replies = [read(p)["ok"], read(q)["ok"]]
        assert sorted(reply["duplicate_delivery"] for reply in replies) == [False, True]
        assert all(reply == receipt("agent", "race", 15, 2, reply["duplicate_delivery"]) for reply in replies)
    assert local_status("agent", "race") == "true:1"
    assert remote_status("agent", "race") == "1:1"

    # A failure applying the effect after inbox INSERT rolls both back.
    assert apply(c, 3, "temporary", 2)["ok"]["result"] == 17
    receiver_sql("""
        CREATE FUNCTION fail_effect() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture effect rollback'; END $$;
        CREATE TRIGGER fail_effect BEFORE INSERT ON consumer_effect
        FOR EACH ROW EXECUTE FUNCTION fail_effect();
    """)
    assert dispatch(c, "temporary")["error"].startswith("retryable_delivery:")
    assert local_status("agent", "temporary") == "false:0"
    assert remote_status("agent", "temporary") == "0:0"
    receiver_sql("DROP TRIGGER fail_effect ON consumer_effect; DROP FUNCTION fail_effect()")

    # Consumer committed, but local ACK transaction failed after its receipt
    # insert, so the local evidence rolls back too. Retry deduplicates remotely.
    sender_sql("""
        CREATE FUNCTION fail_ack() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture ack rollback'; END $$;
        CREATE TRIGGER fail_ack BEFORE UPDATE ON outbox_intent
        FOR EACH ROW EXECUTE FUNCTION fail_ack();
    """)
    assert dispatch(c, "temporary")["error"].startswith("retryable_delivery:")
    assert local_status("agent", "temporary") == "false:0"
    assert remote_status("agent", "temporary") == "1:1"
    sender_sql("DROP TRIGGER fail_ack ON outbox_intent; DROP FUNCTION fail_ack()")
    assert dispatch(c, "temporary")["ok"] == receipt("agent", "temporary", 17, 3, True)

    # Explicit dispatch-process crash after a remote receipt but before ACK.
    assert apply(c, 3, "dispatch-crash", 1)["ok"]["result"] == 18
    after = worker("dispatch-crash", current, "--crash-after-delivery")
    send(after, kind="dispatch", agent="agent", operation="dispatch-crash")
    assert after.wait(timeout=15) == 90 and after.stdout.read() == ""
    assert local_status("agent", "dispatch-crash") == "false:0"
    assert remote_status("agent", "dispatch-crash") == "1:1"
    assert dispatch(c, "dispatch-crash")["ok"] == receipt("agent", "dispatch-crash", 18, 3, True)

    # A well-formed but mismatched receipt cannot manufacture local ACK
    # evidence. This intentionally untrusted local fixture illustrates why
    # exact payload validation is needed (and why authentication is a future gate).
    assert apply(c, 3, "wrong-receipt", 1)["ok"]["result"] == 19
    with socket.socket() as mock:
        mock.bind(("127.0.0.1", 0))
        mock.listen(1)
        mock.settimeout(10)
        seen = []
        def mismatched_receipt():
            connection, _ = mock.accept()
            with connection:
                connection.settimeout(5)
                req = json.loads(connection.makefile("rb").readline())
                seen.append(req)
                altered = dict(req["event"], result=req["event"]["result"] + 1)
                response = {"status":"receipt", "receiver":req["receiver"],
                            "event":altered, "duplicate":False}
                connection.sendall(json.dumps(response).encode() + b"\n")
        peer = threading.Thread(target=mismatched_receipt)
        peer.start()
        bad_endpoint = dict(current, address=f"127.0.0.1:{mock.getsockname()[1]}")
        bad = worker("mismatched-receipt", bad_endpoint)
        bad_result = dispatch(bad, "wrong-receipt")["error"]
        assert bad_result.startswith("permanent_delivery: receipt destination, ID or payload mismatch")
        peer.join(timeout=12)
        assert not peer.is_alive() and len(seen) == 1
        assert seen[0]["event"]["operation"] == "wrong-receipt"
    assert local_status("agent", "wrong-receipt") == "false:0"
    assert remote_status("agent", "wrong-receipt") == "0:0"
    assert dispatch(c, "wrong-receipt")["ok"] == receipt("agent", "wrong-receipt", 19, 3, False)

    # A poison event is a permanent mismatch, not automatically retried or
    # acknowledged; its exact pending payload and the contradictory receipt
    # survive. The operator can explicitly dispatch another event.
    assert apply(c, 3, "z-first", 2)["ok"]["result"] == 21
    assert apply(c, 3, "a-second", 3)["ok"]["result"] == 24
    receiver_sql("""
        INSERT INTO consumer_inbox VALUES ('agent','z-first',999,3);
        INSERT INTO consumer_effect VALUES ('agent','z-first',999,3);
    """)
    failure = dispatch(c, "z-first")["error"]
    assert failure.startswith("permanent_delivery:") and "different payload" in failure
    assert local_status("agent", "z-first") == "false:0"
    assert sender_sql("SELECT result||':'||epoch FROM outbox_intent WHERE operation='z-first'") == "21:3"
    assert receiver_sql("SELECT result||':'||epoch FROM consumer_effect WHERE operation='z-first'") == "999:3"
    assert dispatch(c, "a-second")["ok"] == receipt("agent", "a-second", 24, 3, False)
    assert acquire(c, 0, "other")["epoch"] == 1
    assert apply(c, 1, "first", 99, "other")["ok"]["result"] == 99
    assert dispatch(c, agent="other")["ok"] == receipt("other", "first", 99, 1, False)
    assert remote_status("agent", "first") == remote_status("other", "first") == "1:1"
    assert sender_sql("SELECT count(*) FROM outbox_intent WHERE NOT acknowledged") == "1"
    assert sender_sql("SELECT count(*) FROM independent_receipt") == "7"
    assert receiver_sql("SELECT count(*) FROM consumer_inbox") == "8"
    assert receiver_sql("SELECT count(*) FROM consumer_effect") == "8"
    assert receiver_sql("SELECT count(*) FROM consumer_effect e JOIN consumer_inbox i USING(agent,operation) WHERE e.result=i.result AND e.epoch=i.epoch") == "8"
    assert ask(c, kind="read", agent="agent")["ok"] == {
        "owner": "c", "epoch": 3, "count": 24, "effects": 7, "outbox": 7,
    }
    print("PASS: independent receiver process and database; receiver crash after atomic inbox+effect commit before response; endpoint unavailable retry; stable durable receiver binding; two receivers and dispatchers after owner handoff; receiver transaction rollback; sender receipt/ACK rollback; dispatcher crash; mismatched receipt rejected; permanent mismatch retained; explicit independent event selection; per-key isolation")
finally:
    for process in PROCESSES:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
