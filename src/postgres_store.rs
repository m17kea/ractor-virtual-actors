//! An explicitly assigned, fenced PostgreSQL owner; not automatic leasing.
use crate::independent_consumer::{self, DeliveryError, Destination};
use crate::{Command, DispatchFault, Reply, wait_for_release};
use postgres::{Client, NoTls, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::json;

fn connect(dsn: &str) -> Result<Client, String> {
    let mut client = Client::connect(dsn, NoTls).map_err(err)?;
    // This prototype is deliberately restricted to dedicated test databases.
    let database: String = client
        .query_one("SELECT current_database()", &[])
        .map_err(err)?
        .get(0);
    if !database.starts_with("ractor_fencing_test_") {
        return Err("expected dedicated ractor_fencing_test_* database".into());
    }
    Ok(client)
}

fn err(e: postgres::Error) -> String {
    e.to_string()
}

pub fn init(dsn: &str, receiver: Option<&str>) -> Result<(), String> {
    let mut client = connect(dsn)?;
    let mut tx = client.transaction().map_err(err)?;
    // Only schema initialization uses this shared lock; normal operations
    // lock one placement row, allowing different keys to proceed independently.
    tx.query_one("SELECT pg_advisory_xact_lock(721867321385)", &[])
        .map_err(err)?;
    // A fixture is bound to exactly one delivery destination. Never route a
    // previously acknowledged synthetic event to a new receiver, or silently
    // attach a previously unbound legacy database to an independent sink.
    let destination = receiver
        .map(|id| format!("receiver:{id}"))
        .unwrap_or_else(|| "synthetic".to_owned());
    let bound: bool = tx
        .query_one(
            "SELECT to_regclass('public.outbox_destination') IS NOT NULL",
            &[],
        )
        .map_err(err)?
        .get(0);
    if !bound && receiver.is_some() {
        let existing: i64 = tx
            .query_one(
                "SELECT count(*) FROM pg_tables WHERE schemaname='public'",
                &[],
            )
            .map_err(err)?
            .get(0);
        if existing != 0 {
            return Err("independent consumer requires a fresh actor fixture; legacy migration is not implicit".into());
        }
    }
    tx.batch_execute(
        "CREATE TABLE IF NOT EXISTS outbox_destination (
            singleton BOOLEAN PRIMARY KEY CHECK (singleton),
            destination TEXT NOT NULL
        );",
    )
    .map_err(err)?;
    tx.execute(
        "INSERT INTO outbox_destination VALUES (TRUE,$1)
                ON CONFLICT (singleton) DO NOTHING",
        &[&destination],
    )
    .map_err(err)?;
    let stored: String = tx
        .query_one(
            "SELECT destination FROM outbox_destination WHERE singleton",
            &[],
        )
        .map_err(err)?
        .get(0);
    if stored != destination {
        return Err("outbox fixture already bound to a different delivery destination".into());
    }
    tx.batch_execute(
        "CREATE TABLE IF NOT EXISTS placement (
            agent TEXT PRIMARY KEY,
            owner TEXT,
            epoch BIGINT NOT NULL CHECK (epoch >= 0),
            CHECK ((epoch = 0 AND owner IS NULL) OR (epoch > 0 AND owner IS NOT NULL))
        );
        CREATE TABLE IF NOT EXISTS agent_state (
            agent TEXT PRIMARY KEY REFERENCES placement(agent),
            count BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS operation_ledger (
            agent TEXT NOT NULL REFERENCES placement(agent),
            operation TEXT NOT NULL,
            delta BIGINT NOT NULL,
            result BIGINT NOT NULL,
            epoch BIGINT NOT NULL,
            PRIMARY KEY (agent,operation)
        );
        CREATE TABLE IF NOT EXISTS outbox_intent (
            agent TEXT NOT NULL,
            operation TEXT NOT NULL,
            result BIGINT NOT NULL,
            epoch BIGINT NOT NULL,
            PRIMARY KEY (agent,operation),
            FOREIGN KEY (agent,operation) REFERENCES operation_ledger(agent,operation)
        );
        ALTER TABLE outbox_intent ADD COLUMN IF NOT EXISTS acknowledged BOOLEAN NOT NULL DEFAULT FALSE;",
    )
    .map_err(err)?;
    if receiver.is_some() {
        tx.batch_execute(
            "CREATE TABLE IF NOT EXISTS independent_receipt (
                agent TEXT NOT NULL,
                operation TEXT NOT NULL,
                result BIGINT NOT NULL,
                epoch BIGINT NOT NULL,
                receiver TEXT NOT NULL,
                PRIMARY KEY(agent,operation),
                FOREIGN KEY(agent,operation) REFERENCES outbox_intent(agent,operation)
            );",
        )
        .map_err(err)?;
    } else {
        tx.batch_execute(
            "CREATE TABLE IF NOT EXISTS synthetic_consumer (
                agent TEXT NOT NULL,
                operation TEXT NOT NULL,
                result BIGINT NOT NULL,
                epoch BIGINT NOT NULL,
                PRIMARY KEY (agent,operation),
                FOREIGN KEY (agent,operation) REFERENCES outbox_intent(agent,operation)
            );",
        )
        .map_err(err)?;
    }
    tx.commit().map_err(err)
}

// Both reassignment and apply take the same row lock FIRST, held until
// commit. Once another owner commits epoch n+1, n can no longer write.
fn placement(
    tx: &mut Transaction<'_>,
    agent: &str,
) -> Result<Option<(Option<String>, i64)>, String> {
    Ok(tx
        .query_opt(
            "SELECT owner,epoch FROM placement WHERE agent=$1 FOR UPDATE",
            &[&agent],
        )
        .map_err(err)?
        .map(|r| (r.get(0), r.get(1))))
}

pub fn execute(dsn: &str, worker: &str, cmd: Command) -> Reply {
    let mut client = connect(dsn)?;
    let mut tx = client.transaction().map_err(err)?;
    let response = match cmd {
        Command::Dispatch { .. } => {
            return Err("dispatch requires the separate delivery path".into());
        }
        Command::Acquire {
            agent,
            expected_epoch,
        } => {
            if expected_epoch < 0 {
                return Err("invalid expected epoch".into());
            }
            tx.execute(
                "INSERT INTO placement(agent,owner,epoch) VALUES ($1,NULL,0)
                 ON CONFLICT (agent) DO NOTHING",
                &[&agent],
            )
            .map_err(err)?;
            let (_, epoch) = placement(&mut tx, &agent)?.ok_or("missing placement")?;
            if epoch != expected_epoch {
                return Err("placement changed; refresh expected epoch".into());
            }
            let next = epoch.checked_add(1).ok_or("epoch overflow")?;
            tx.execute(
                "UPDATE placement SET owner=$2,epoch=$3 WHERE agent=$1",
                &[&agent, &worker, &next],
            )
            .map_err(err)?;
            json!({"owner":worker,"epoch":next})
        }
        Command::Read { agent } => {
            // One SQL statement: count, owner and ledger/outbox sizes come
            // from the same read-committed statement snapshot.
            let r = tx
                .query_one(
                    "SELECT COALESCE((SELECT epoch FROM placement WHERE agent=$1),0),
                    (SELECT owner FROM placement WHERE agent=$1),
                    COALESCE((SELECT count FROM agent_state WHERE agent=$1),0),
                    (SELECT COUNT(*) FROM operation_ledger WHERE agent=$1),
                    (SELECT COUNT(*) FROM outbox_intent WHERE agent=$1)",
                    &[&agent],
                )
                .map_err(err)?;
            json!({"epoch":r.get::<_,i64>(0),"owner":r.get::<_,Option<String>>(1),
                "count":r.get::<_,i64>(2),"effects":r.get::<_,i64>(3),
                "outbox":r.get::<_,i64>(4)})
        }
        Command::Apply {
            agent,
            operation,
            delta,
            epoch,
        } => {
            if operation.is_empty() || operation.len() > 128 {
                return Err("invalid operation ID".into());
            }
            let epoch = epoch
                .filter(|v| *v > 0)
                .ok_or("positive placement epoch required")?;
            // The check must precede even reading the operation ledger.
            let (actual_owner, actual_epoch) =
                placement(&mut tx, &agent)?.ok_or("stale owner or epoch")?;
            if actual_owner.as_deref() != Some(worker) || actual_epoch != epoch {
                return Err("stale owner or epoch".into());
            }
            if let Some(prior) = tx
                .query_opt(
                    "SELECT delta,result FROM operation_ledger WHERE agent=$1 AND operation=$2",
                    &[&agent, &operation],
                )
                .map_err(err)?
            {
                if delta != prior.get::<_, i64>(0) {
                    return Err("operation ID reused with different input".into());
                }
                json!({"result":prior.get::<_,i64>(1),"duplicate":true})
            } else {
                let old = tx
                    .query_opt("SELECT count FROM agent_state WHERE agent=$1", &[&agent])
                    .map_err(err)?
                    .map(|r| r.get::<_, i64>(0))
                    .unwrap_or(0);
                let new = old.checked_add(delta).ok_or("counter overflow")?;
                tx.execute(
                    "INSERT INTO agent_state(agent,count) VALUES ($1,$2)
                     ON CONFLICT (agent) DO UPDATE SET count=excluded.count",
                    &[&agent, &new],
                )
                .map_err(err)?;
                tx.execute(
                    "INSERT INTO operation_ledger(agent,operation,delta,result,epoch)
                     VALUES ($1,$2,$3,$4,$5)",
                    &[&agent, &operation, &delta, &new, &epoch],
                )
                .map_err(err)?;
                tx.execute(
                    "INSERT INTO outbox_intent(agent,operation,result,epoch) VALUES ($1,$2,$3,$4)",
                    &[&agent, &operation, &new, &epoch],
                )
                .map_err(err)?;
                json!({"result":new,"duplicate":false})
            }
        }
    };
    tx.commit().map_err(err)?;
    Ok(response)
}

// Event identity is a tuple, not a delimiter-joined string. Its payload and
// originating epoch never change after the fenced actor commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub agent: String,
    pub operation: String,
    pub result: i64,
    pub epoch: i64,
}

// A snapshot read deliberately does not reserve or lock an event across
// delivery. Concurrent dispatchers may deliver the same event. Only a durable,
// idempotent consumer can make that safe; delivery is at-least-once when retried.
fn next_pending(dsn: &str, agent: &str, operation: Option<&str>) -> Result<Option<Event>, String> {
    let mut client = connect(dsn)?;
    Ok(client
        .query_opt(
            "SELECT operation,result,epoch FROM outbox_intent
         WHERE agent=$1 AND NOT acknowledged AND ($2::text IS NULL OR operation=$2)
         ORDER BY operation COLLATE \"C\" LIMIT 1",
            &[&agent, &operation],
        )
        .map_err(err)?
        .map(|row| Event {
            agent: agent.to_owned(),
            operation: row.get(0),
            result: row.get(1),
            epoch: row.get(2),
        }))
}

// Synthetic consumer uses an independent transaction. This represents a
// durable consumer-side idempotency boundary, NOT a real remote effect.
// The separate commit makes the delivery-before-ACK failure window real.
fn deliver(dsn: &str, event: &Event) -> Result<bool, String> {
    let mut client = connect(dsn)?;
    let mut tx = client.transaction().map_err(err)?;
    let inserted = tx
        .execute(
            "INSERT INTO synthetic_consumer(agent,operation,result,epoch) VALUES ($1,$2,$3,$4)
         ON CONFLICT (agent,operation) DO NOTHING",
            &[&event.agent, &event.operation, &event.result, &event.epoch],
        )
        .map_err(err)?;
    let stored = tx
        .query_one(
            "SELECT result,epoch FROM synthetic_consumer WHERE agent=$1 AND operation=$2",
            &[&event.agent, &event.operation],
        )
        .map_err(err)?;
    if stored.get::<_, i64>(0) != event.result || stored.get::<_, i64>(1) != event.epoch {
        return Err("consumer idempotency key reused with different payload".into());
    }
    tx.commit().map_err(err)?;
    Ok(inserted == 0)
}

// Acknowledge only an exact committed consumer receipt, in its own
// transaction. A repeat ACK is harmless; do not delete the evidence.
fn acknowledge(dsn: &str, event: &Event) -> Result<(), String> {
    let mut client = connect(dsn)?;
    let mut tx = client.transaction().map_err(err)?;
    let matched = tx
        .execute(
            "UPDATE outbox_intent SET acknowledged=TRUE
         WHERE agent=$1 AND operation=$2 AND result=$3 AND epoch=$4
         AND EXISTS(SELECT 1 FROM synthetic_consumer
                    WHERE agent=$1 AND operation=$2 AND result=$3 AND epoch=$4)",
            &[&event.agent, &event.operation, &event.result, &event.epoch],
        )
        .map_err(err)?;
    if matched != 1 {
        return Err("cannot acknowledge event without matching durable receipt".into());
    }
    tx.commit().map_err(err)
}

// The independent receiver has committed in a separate database before
// returning its matching receipt. Keep local evidence and ACK in one atomic
// transaction; unlike the synthetic path, no cross-database SQL is possible.
fn acknowledge_independent(
    dsn: &str,
    destination: &Destination,
    event: &Event,
) -> Result<(), DeliveryError> {
    let mut client = connect(dsn).map_err(DeliveryError::retryable)?;
    let mut tx = client.transaction().map_err(DeliveryError::db)?;
    let bound: String = tx
        .query_one(
            "SELECT destination FROM outbox_destination WHERE singleton",
            &[],
        )
        .map_err(DeliveryError::db)?
        .get(0);
    if bound != format!("receiver:{}", destination.identity) {
        return Err(DeliveryError::permanent("outbox destination changed"));
    }
    tx.execute(
        "INSERT INTO independent_receipt(agent,operation,result,epoch,receiver)
         VALUES ($1,$2,$3,$4,$5) ON CONFLICT(agent,operation) DO NOTHING",
        &[
            &event.agent,
            &event.operation,
            &event.result,
            &event.epoch,
            &destination.identity,
        ],
    )
    .map_err(DeliveryError::db)?;
    let changed = tx
        .execute(
            "UPDATE outbox_intent SET acknowledged=TRUE
         WHERE agent=$1 AND operation=$2 AND result=$3 AND epoch=$4
         AND EXISTS(SELECT 1 FROM independent_receipt
             WHERE agent=$1 AND operation=$2 AND result=$3 AND epoch=$4 AND receiver=$5)",
            &[
                &event.agent,
                &event.operation,
                &event.result,
                &event.epoch,
                &destination.identity,
            ],
        )
        .map_err(DeliveryError::db)?;
    if changed != 1 {
        return Err(DeliveryError::permanent(
            "cannot acknowledge without exact receipt and event",
        ));
    }
    tx.commit().map_err(DeliveryError::db)
}

pub fn dispatch(
    dsn: &str,
    agent: &str,
    operation: Option<&str>,
    fault: &DispatchFault,
    consumer: Option<&Destination>,
) -> Reply {
    let pending = next_pending(dsn, agent, operation).map_err(|error| {
        if consumer.is_some() {
            DeliveryError::retryable(error).to_string()
        } else {
            error
        }
    })?;
    let Some(event) = pending else {
        return Ok(json!({"pending":false}));
    };
    match fault {
        DispatchFault::CrashBeforeDelivery => std::process::exit(89),
        DispatchFault::PauseBeforeDelivery(dir) => wait_for_release(dir)?,
        _ => {}
    }
    let duplicate = if let Some(destination) = consumer {
        independent_consumer::deliver(destination, &event).map_err(|e| e.to_string())?
    } else {
        deliver(dsn, &event)?
    };
    if matches!(fault, DispatchFault::CrashAfterDelivery) {
        std::process::exit(90);
    }
    if let Some(destination) = consumer {
        acknowledge_independent(dsn, destination, &event).map_err(|e| e.to_string())?;
    } else {
        acknowledge(dsn, &event)?;
    }
    Ok(json!({
        "event":{"agent":event.agent,"operation":event.operation},
        "result":event.result,"epoch":event.epoch,
        "duplicate_delivery":duplicate,"acknowledged":true
    }))
}
