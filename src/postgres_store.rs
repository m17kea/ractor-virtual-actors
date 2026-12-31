//! An explicitly assigned, fenced PostgreSQL owner; not automatic leasing.
use crate::{Command, Reply};
use postgres::{Client, NoTls, Transaction};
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

pub fn init(dsn: &str) -> Result<(), String> {
    let mut client = connect(dsn)?;
    let mut tx = client.transaction().map_err(err)?;
    // Only schema initialization uses this shared lock; normal operations
    // lock one placement row, allowing different keys to proceed independently.
    tx.query_one("SELECT pg_advisory_xact_lock(721867321385)", &[])
        .map_err(err)?;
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
        );",
    )
    .map_err(err)?;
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
