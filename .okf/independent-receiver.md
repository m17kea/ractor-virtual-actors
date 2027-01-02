---
type: Reference
title: Independent receiver durability milestone
description: Prove outbox retry recovery against a separate, durable consumer process and database.
---

# Independent receiver durability milestone

The independent receiver milestone is approved for implementation in the
existing application-layer virtual actor experiment. Continue proving durable
delivery before adding automatic actor discovery/routing.

A stable event key and immutable payload must travel across the process boundary.
Commit the receiver's inbox and synthetic effect atomically; retry the same event
after a lost response and recover its durable receipt. Never acknowledge a
mismatch. Bind the actor fixture to the persisted receiver identity so an
independent sink cannot be silently substituted for an existing synthetic sink.
Classify temporary transport/database errors separately from permanent identity
or payload discrepancies; retain the evidence. A dedicated loopback fixture
provides a narrow reproducible test of the consistency protocol without
pretending to implement authenticated service networking or arbitrary exactly-once
external effects.

The prior SQLite and PostgreSQL fencing/synthetic-outbox harnesses remain
regression gates. Independent tests use newly created disposable sender and
receiver databases and real OS processes. No new public publication is part of
an unreviewed candidate.

## Candidate outcome, 2 January 2027

The implementation constructs separate sender and receiver processes over a
loopback-only protocol. A UUID persisted by the independent receiver records
its logical identity. The sender retains a matching wire receipt and
acknowledgement in its own transaction; the receiver's inbox and effect
transaction commits first. Legacy synthetic delivery stays supported and is
not implicitly migrated to the independent destination.

Pinned Rust compilation, formatter and strict offline lint checks passed.
Five real receiver acceptance runs used separately credentialed loopback
PostgreSQL clusters (the last two used the expanded mismatch-receipt tests,
including C and en_US.utf8). Both prior PostgreSQL harnesses passed twice
and SQLite recovery passed five runs. Fixture servers were stopped. The
test evidence and limitations are in TEST-RESULTS.md; remote CI and
publication remain pending review.
