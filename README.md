# Ractor Virtual Actors (experimental prototype)

A small application-layer experiment using Ractor 0.16.7 (MIT) on Tokio.
Upstream reference: https://github.com/slawlor/ractor/tree/f6ea770f605e182f26fab6557dc8782f4d1b8279.
This is an independent experiment, not an official Ractor project. There are no changes to upstream code.

## Goal

Start with the smallest useful virtual actor behaviour: a stable identity
whose committed state survives termination of the worker process, and whose
operation can safely be retried when the reply is lost.

```text
client (agent key, operation id, command)
                |
       local worker registry
                |
        Ractor named actor
                |
          DB transaction
     +---------+----------+
     |                    |
 agent counter       operation ledger
                |
         commit, then reply
```

Each process lazily spawns a local actor by key. The actor verifies the
addressed identity and offloads blocking SQLite operations to Tokio's
blocking pool. A single local SQLite database provides atomic state updates
and synthetic effect logging. Its (agent, operation) primary key and
serialized write transactions make duplicate operations replay the original
response. Reuse of an operation ID with different input is rejected.

This is a **local demonstration, not a distributed virtual actor runtime**.
The harness explicitly sends the same agent identity to another worker.
Both workers may have a live local actor of the same logical key: no cluster
directory, automatic rerouting, leases, fencing or network partition
protection has been implemented. SQLite's local disk semantics are not a
multi-node shared filesystem deployment design. The effect is an atomic
database row, not an actual external API call, email, trade or tool action.

## Run

With Rust 1.101.0, Python 3, and a C compiler (bundled SQLite):

```sh
cargo build --locked
python3 tests/recovery.py target/debug/durable-agent-poc
```

The test uses a disposable temporary database. It starts multiple real OS
processes, kills the first after receiving an acknowledgement, checks that
a second worker reads the same state, checks retries and conflicting IDs,
and injects an exit after commit before the response. Finally two workers
race the same operation, and the database is checked for integrity and the
number of resulting effects. No external service is invoked.

Manual CLI (use a disposable file):

```sh
printf '%s\n' '{"kind":"apply","agent":"agent-1","operation":"op-1","delta":7}' '{"kind":"read","agent":"agent-1"}' \
  | target/debug/durable-agent-poc local-test.sqlite worker-a
```

## Next steps and upstream boundary

1. Replace local SQLite with a tested PostgreSQL backend, durable operation
   ledger, and transactional outbox. Separate acknowledged write, unknown
   outcome, and failed write; use stable idempotency keys and an idempotent
   downstream sink for actual external effects. A generic arbitrary external
   API cannot promise exactly-once execution merely because the actor records
   state.
2. Add a location-transparent grain identifier, activation directory and
   leases with monotonic fencing tokens. Enforce tokens at all write/effect
   boundaries; prove stale owner rejection across process crash and partition,
   reassignment, restart, and concurrent activation tests.
3. Implement authenticated request routing and timeouts for real distinct
   workers, using established infrastructure. Only after local two-process
   semantics are proven consider Kubernetes discovery, rolling-upgrade
   compatibility, metrics, and pod failure tests.

Ractor main already has CI and maintained tests, and has active cluster
hardening work (#449, #452, #466). Its documentation explicitly does not
claim production-ready clustering. Keep app-specific persistence separate;
contribute a minimal reproducible issue, documentation or test upstream
only when the integration reveals an actual gap, checking existing PRs first.

The prototype is intentionally limited to a local demonstration. No upstream fork or pull request is required to use it. Contributions proposing reproducible tests are welcome.

## License

Original project code is available under the MIT License (see LICENSE). Third-party dependencies retain their own terms. No ownership or endorsement by Ractor upstream is implied.
