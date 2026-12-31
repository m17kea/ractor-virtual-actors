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
