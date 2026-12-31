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
