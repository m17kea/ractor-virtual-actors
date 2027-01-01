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

The SQLite mode is a **local demonstration, not a distributed virtual actor runtime**.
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

## PostgreSQL ownership and fencing experiment

The additional backend demonstrates manually assigned placement, not automatic
failure detection. Each worker process receives an explicit identity and each
write includes the epoch returned by a successful compare-and-swap acquisition.
A logical actor's epoch starts at zero and increases on each successful
assignment (including assignment to the same named worker). A delayed
acquisition with the wrong expected epoch fails.

```text
A acquires agent at epoch 1; accepts X (paused before DB transaction)
B acquires agent at epoch 2 and commits Y -> state + ledger + outbox intent
A resumes X, locks placement, sees epoch 2 -> rejected, no writes
B retries Y -> original response; B retries X -> one new committed intent
```

A write transaction locks the placement row with `SELECT ... FOR UPDATE`
before touching state or even checking prior operation IDs; reassignment uses
the same row lock and holds it through commit. The commit of reassignment
therefore orders against all writers using this path. An old writer that
already acquired the lock may commit before reassignment, but cannot commit
after the replacement owner has acquired and committed. If the assignment
fails, it does not invalidate the previous owner. A single database statement
reads owner, epoch, state and ledger/outbox counts from one snapshot.
Different keys use different placement rows; no global lock is taken on the
normal write path. Schema initialization alone uses an advisory transaction lock.

There is no lease expiry in this milestone: ownership changes only by
explicit compare-and-swap. Neither `now()` (fixed at transaction start) nor
`clock_timestamp()` (wall-clock observation) is a fencing token. A later
lease design must use the database clock for expiry decisions, recheck at the
serialization boundary, and retain the monotonically increasing epoch;
a timestamp check alone cannot fence a delayed writer.

Use a dedicated empty disposable PostgreSQL database named
`ractor_fencing_test_*` (other names are rejected). The native PostgreSQL
client `psql` and Rust 1.101.0 are required. Set the DSN via environment,
not CLI arguments (the prototype uses no TLS; local test database only).
For example, using a disposable local test server:

```sh
createdb -h 127.0.0.1 ractor_fencing_test_local
export ACTOR_TEST_POSTGRES_URL='host=127.0.0.1 dbname=ractor_fencing_test_local'
cargo build --locked
python3 tests/fencing.py target/debug/durable-agent-poc
```

The test refuses a database containing public tables. Recreate a new empty
fixture for every test run, then stop the disposable instance. It uses real
Ractor worker processes; the file barrier is a deterministic test control in
the actor before opening its write transaction. It does not emulate network
partitions. CI runs the harness against a fresh PostgreSQL service.

For manual use with an empty dedicated fixture:

```sh
printf '%s\n' '{"kind":"acquire","agent":"a","expected_epoch":0}' '{"kind":"apply","agent":"a","epoch":1,"operation":"x","delta":7}' '{"kind":"read","agent":"a"}' \
  | target/debug/durable-agent-poc --postgres worker-a
```

Only callers of this database transaction path are fenced. Worker names and
commands are trusted fixture inputs, not authenticated identities, and an
operator explicitly elects the next owner. The outbox stores synthetic intents. The dispatch experiment below adds a
separately committed idempotent consumer receipt; a generic downstream API
cannot promise exactly-once execution merely because its intent is durable.
No external side effects, automated lease expiration, production cluster or
partition tolerance are claimed. Ambiguous commit outcomes require retry with the same operation
ID under the current owner.

## Durable synthetic outbox delivery experiment

PostgreSQL mode extends the existing intent table with a durable pending
marker (unacknowledged by default). Initialization preserves previously
committed intents and treats them as pending. SQLite mode is unchanged:
it demonstrates local state and operation recovery, not outbox dispatch.

The actor commits state, operation ledger and exact event payload atomically;
the event identity is the tuple `(agent, operation)`, not a concatenated
string or a worker- or epoch-specific identifier. Its result and originating
epoch are immutable and retained after acknowledgement. Actor ownership
continues to fence new writes. An intent committed by an earlier valid
owner remains deliverable after reassignment; dispatchers cannot create
or modify actor state.

```text
fenced actor transaction:  state + ledger + pending event   COMMIT
dispatch attempt:          read committed pending event
synthetic consumer:        unique event ID + exact payload  COMMIT
outbox acknowledgement:    verify durable matching receipt  COMMIT
```

The consumer table is a synthetic durable side-effect record in the same
test database, but its write and acknowledgement are independent
transactions. If the process exits before delivery, the event remains
pending. If it exits after the consumer commit but before acknowledgement,
the next attempt delivers the same identity and payload, the consumer
deduplicates, and acknowledgement records the matching receipt. A receipt
with mismatched payload is rejected, never acknowledged.

Dispatch is explicit and can be performed by a process without actor
placement. With the dedicated test DSN configured as above:

```sh
printf '%s\n' '{"kind":"dispatch","agent":"a"}' \
  | target/debug/durable-agent-poc --postgres dispatcher-a
```

A dispatch returns an acknowledged receipt with the event tuple, original
result/epoch and whether delivery was a duplicate, or `{"pending":false}`.
Call it repeatedly to drain pending events, and retry after errors or
process failure. A successful acknowledgement is persisted rather than
deleting history. A failed acknowledgement leaves the intent pending.
The fixture fault switches are `--crash-before-delivery` (exit 89),
`--crash-after-delivery` (exit 90), and `--pause-before-delivery DIR`
for an acceptance-test barrier before the consumer transaction.

Dispatchers do not reserve work or hold database locks across delivery.
Two may read the same pending event and both attempt delivery, but only
one matching consumer effect row is inserted. They can independently ACK
the same durable receipt. This proves **at-least-once retry semantics with
an idempotent synthetic consumer**, conditional on resumed dispatch and a
working database. No delivery order, fair scheduling, automatic retry
service, backoff, poison-event handling, authenticated transport,
remote consumer, or exactly-once external action is implemented.
A real external sink would need to enforce its own stable idempotency
key and durable receipt; an outbox alone is insufficient.

Run the actual multi-process delivery experiment against another empty
dedicated fixture (do not reuse the fencing harness database):

```sh
createdb -h 127.0.0.1 ractor_fencing_test_outbox
export ACTOR_TEST_POSTGRES_URL='host=127.0.0.1 dbname=ractor_fencing_test_outbox'
python3 tests/outbox.py target/debug/durable-agent-poc
```

The harness verifies the previous schema's pending intent survives
upgrade, commit-before-reply and delivery-before-ACK crashes, concurrent
duplicate attempts during owner reassignment, operation isolation,
payload mismatch, and rollback of event insertion, consumer delivery,
and acknowledgement. CI uses a fresh non-C-locale database.

## Next steps and upstream boundary

1. Introduce an independently tested lease/activation policy and database-clock
   expiry, authenticated placement decisions, and a separately deployed
   idempotent downstream sink with an authenticated dispatcher. Add retry
   scheduling and partition scenarios before claiming continuous availability.
2. Implement authenticated request routing and timeouts between workers.
   Only after the actor semantics are proven consider Kubernetes discovery,
   rolling-upgrade compatibility, metrics, and pod failure tests.

Ractor main already has CI and maintained tests, and has active cluster
hardening work (#449, #452, #466). Its documentation explicitly does not
claim production-ready clustering. Keep app-specific persistence separate;
contribute a minimal reproducible issue, documentation or test upstream
only when the integration reveals an actual gap, checking existing PRs first.

The prototype is intentionally limited to local recovery, fenced ownership and synthetic delivery demonstrations. No upstream fork or pull request is required to use it. Contributions proposing reproducible tests are welcome.

## License

Original project code is available under the MIT License (see LICENSE). Third-party dependencies retain their own terms. No ownership or endorsement by Ractor upstream is implied.
