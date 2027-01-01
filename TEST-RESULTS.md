# 31 December 2026 verification

- Ractor 0.16.7, Tokio 1.55.1, rusqlite 0.32.1; Cargo.lock retained.
- Rust 1.101.0, Linux x86_64; bundled SQLite.
- `cargo build --locked`: passed.
- `cargo fmt --check`: passed after formatting.
- `cargo clippy --locked --offline --all-targets -- -D warnings`: passed.
- `cargo build --locked --offline`: passed.
- Real-process recovery harness: initial run and ten consecutive repeat runs passed.
- Cases: two distinct worker processes; actual SIGKILL after acknowledged commit;
  artificial process exit after commit before acknowledgement; read on another
  worker; replay same ID; two live workers racing same ID; same ID/different
  input rejected; different agent keys isolated; integer overflow rolled back;
  original reply replayed; SQLite integrity check.

Not verified: remote network routing, automatic reassignment, single active
owner in the cluster, PostgreSQL, fencing, partitions, pod crash, Kubernetes,
or actual external effects. This is only a proof of the state/idempotency
semantics, not a production-ready runtime.

## PostgreSQL ownership/fencing milestone (31 December 2026)

Validated in an isolated Linux x86_64 cloud checkout based on
`f137884b01ca54f09e26f7952fbbbd6ce1315883`, without changing the published
branch or installing software on the user's laptop. Rust 1.101.0,
Ractor 0.16.7, PostgreSQL 17.12, postgres 0.19.15; PostgreSQL binaries
extracted to disposable fixture storage, bound only to loopback, no production
database accessed. Fixture server stopped after tests.

- `cargo fmt --check`: passed after formatting.
- `cargo clippy --locked --offline --all-targets -- -D warnings`: passed.
- `cargo build --locked` and `cargo build --locked --offline`: passed.
- Initial PostgreSQL and SQLite acceptance runs passed; five consecutive
  repeat runs of both harnesses on fresh databases passed after lint cleanup.
- PostgreSQL: actor A acquired epoch 1 and accepted X at a deterministic
  barrier before connecting to the database; actor B acquired epoch 2 and
  committed Y. A resumed and was rejected, even when trying to replay Y
  or impersonate epoch 2 using A's worker identity. SQL readback showed
  only Y's ledger and outbox row. Same-ID Y retry replayed the original
  result; different input refused; B retried X successfully.
- Independent agent state, competing compare-and-swap acquisition, overflow,
  and a database trigger failing the outbox insert checked. The latter
  proved state and operation ledger rollback after their writes.
- Real SIGKILL of acknowledged worker, takeover by another process,
  process exit 88 after commit but before acknowledgement, and another
  takeover/retry preserved the original result and one intent per operation.
  Final agent-1 state: 23, four operation rows, four outbox rows, epoch 4.
- Existing SQLite SIGKILL/idempotency/concurrent duplicate recovery remained
  intact.

The GitHub Actions service configuration is prepared but not run remotely.
No automated leasing, authentication, arbitrary external exactly-once
effect guarantee, production deployment, network partition or Kubernetes
behaviour was verified. The prototype assumes cooperating processes using
the same transaction API and explicit placement decisions.

## Transactional outbox milestone (1 January 2027, isolated candidate)

Base: `c1d6ff214b7b25a49fc3e04ee5e0877a422fc394`; Rust 1.101.0,
Ractor 0.16.7, PostgreSQL 17.12 and existing dependency lockfile.
The database server ran only on isolated loopback fixture storage and
was stopped after tests. No production database or external service was
accessed; no real side effect was invoked.

- Formatting, strict offline Clippy and locked offline build passed.
- Two initial real-process outbox runs passed, one `en_US.utf8`
  and one `C`. Three subsequent fresh runs of the expanded harness
  passed, two `en_US.utf8` and one `C`.
- Previous schema: startup preserved an existing fenced ledger/outbox
  intent, added the pending marker and delivered it once.
- State+intent commit-before-reply process exit 88, dispatcher exit 89
  before delivery, and dispatcher exit 90 after independent consumer
  commit but before ACK were injected. Recovery on another process used
  the same actor/operation tuple and original epoch/result; one consumer
  row remained and final acknowledgement persisted.
- Two independent dispatchers were forced to read the same pending event
  before either delivered. The actor was reassigned in the meantime and
  a stale write was rejected. Both dispatches acknowledged the same
  committed event; exactly one synthetic receipt row was inserted.
- PostgreSQL-trigger faults after actor state/ledger writes, before
  consumer insert, and before ACK update were exercised. Failed actor
  work rolled back, failed consumer work left pending, and failed ACK
  left a committed consumer receipt with pending intent. Retry recovered
  with stable identity, including rejection of a deliberately mismatched
  receipt in the disposable fixture. Actor keys remained isolated.
- Final fixture readback: six operation rows, six intent rows, six
  synthetic consumer records, no pending events, unchanged durable
  actor state on restart.
- Existing real-process PostgreSQL fencing and SQLite recovery harnesses
  each passed twice during this milestone, including the post-change run.

The CI workflow adds a separate empty en_US.utf8 PostgreSQL database
for the new outbox harness. Candidate only; no remote CI job has run
for this change. Only manual dispatch and synthetic consumer semantics
are proven. No automatic retry scheduler, worker routing/discovery,
real external effect, exactly-once guarantee, lease or production
deployment is claimed.
