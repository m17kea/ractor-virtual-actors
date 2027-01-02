// Private, experimental application layer; no changes to Ractor itself.
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort, call_t};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
    time::Duration,
};

mod independent_consumer;
mod postgres_store;

type Reply = Result<Value, String>;

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Command {
    Apply {
        agent: String,
        operation: String,
        delta: i64,
        #[serde(default)]
        epoch: Option<i64>,
    },
    Acquire {
        agent: String,
        expected_epoch: i64,
    },
    Read {
        agent: String,
    },
    Dispatch {
        agent: String,
        #[serde(default)]
        operation: Option<String>,
    },
}

impl Command {
    fn agent(&self) -> &str {
        match self {
            Self::Apply { agent, .. }
            | Self::Read { agent }
            | Self::Acquire { agent, .. }
            | Self::Dispatch { agent, .. } => agent,
        }
    }
}

fn connect(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    Ok(conn)
}

fn init(path: &Path) -> rusqlite::Result<()> {
    let conn = connect(path)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.execute_batch(
        "BEGIN IMMEDIATE;
         CREATE TABLE IF NOT EXISTS agent_state (
            agent TEXT PRIMARY KEY, count INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS effect_log (
            agent TEXT NOT NULL, operation TEXT NOT NULL,
            delta INTEGER NOT NULL, result INTEGER NOT NULL,
            PRIMARY KEY(agent, operation)
         );
         COMMIT;",
    )?;
    Ok(())
}

fn execute(path: &Path, cmd: Command) -> Reply {
    let mut conn = connect(path).map_err(|e| e.to_string())?;
    // Single local fixture DB serializes all writes, including duplicate attempts
    // from distinct worker processes. No distributed singleton claim.
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    let response = match cmd {
        Command::Read { agent } => {
            let count: i64 = tx
                .query_row(
                    "SELECT count FROM agent_state WHERE agent=?1",
                    [&agent],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?
                .unwrap_or(0);
            let effects: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM effect_log WHERE agent=?1",
                    [&agent],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())?;
            json!({"count": count, "effects": effects})
        }
        Command::Apply {
            agent,
            operation,
            delta,
            epoch: None,
        } => {
            if agent.is_empty()
                || operation.is_empty()
                || agent.len() > 128
                || operation.len() > 128
            {
                return Err("invalid agent or operation ID".into());
            }
            let prior: Option<(i64, i64)> = tx
                .query_row(
                    "SELECT delta,result FROM effect_log WHERE agent=?1 AND operation=?2",
                    params![agent, operation],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(|e| e.to_string())?;
            if let Some((prior_delta, result)) = prior {
                if delta != prior_delta {
                    return Err("operation ID reused with different input".into());
                }
                json!({"result": result, "duplicate": true})
            } else {
                let old: i64 = tx
                    .query_row(
                        "SELECT count FROM agent_state WHERE agent=?1",
                        [&agent],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|e| e.to_string())?
                    .unwrap_or(0);
                let new = old.checked_add(delta).ok_or("counter overflow")?;
                tx.execute(
                    "INSERT INTO agent_state(agent,count) VALUES (?1,?2)
                     ON CONFLICT(agent) DO UPDATE SET count=excluded.count",
                    params![agent, new],
                )
                .map_err(|e| e.to_string())?;
                tx.execute(
                    "INSERT INTO effect_log(agent,operation,delta,result) VALUES (?1,?2,?3,?4)",
                    params![agent, operation, delta, new],
                )
                .map_err(|e| e.to_string())?;
                json!({"result": new, "duplicate": false})
            }
        }
        _ => return Err("ownership and dispatch require PostgreSQL mode".into()),
    };
    tx.commit().map_err(|e| e.to_string())?;
    Ok(response)
}

#[derive(Clone)]
enum DispatchFault {
    None,
    CrashBeforeDelivery,
    CrashAfterDelivery,
    PauseBeforeDelivery(PathBuf),
}

fn wait_for_release(dir: &Path) -> Result<(), String> {
    std::fs::write(dir.join("waiting"), b"ready").map_err(|e| e.to_string())?;
    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    while !dir.join("release").exists() {
        if std::time::Instant::now() >= deadline {
            return Err("test barrier timed out".into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

struct DurableAgent;
enum Message {
    Execute(Command, RpcReplyPort<Reply>),
}
#[derive(Clone)]
enum Backend {
    Sqlite(PathBuf),
    Postgres {
        dsn: String,
        worker: String,
        pause: Option<PathBuf>,
        dispatch_fault: DispatchFault,
        consumer: Option<independent_consumer::Destination>,
    },
}
impl Backend {
    fn run(&self, cmd: Command) -> Reply {
        match self {
            Self::Sqlite(path) => execute(path, cmd),
            Self::Postgres {
                dsn,
                worker,
                pause,
                dispatch_fault,
                consumer,
            } => {
                // Test barrier is reached inside the actor, before connecting
                // to PostgreSQL or holding any database transaction/lock.
                if matches!(cmd, Command::Apply { .. })
                    && let Some(dir) = pause
                {
                    wait_for_release(dir)?;
                }
                if let Command::Dispatch { agent, operation } = cmd {
                    if operation
                        .as_ref()
                        .is_some_and(|op| op.is_empty() || op.len() > 128)
                    {
                        return Err("invalid operation ID".into());
                    }
                    return postgres_store::dispatch(
                        dsn,
                        &agent,
                        operation.as_deref(),
                        dispatch_fault,
                        consumer.as_ref(),
                    );
                }
                postgres_store::execute(dsn, worker, cmd)
            }
        }
    }
}
struct State {
    backend: Backend,
    key: String,
}
impl Actor for DurableAgent {
    type Msg = Message;
    type State = State;
    type Arguments = State;
    async fn pre_start(
        &self,
        _: ActorRef<Self::Msg>,
        state: State,
    ) -> Result<State, ActorProcessingErr> {
        Ok(state)
    }
    async fn handle(
        &self,
        _: ActorRef<Self::Msg>,
        msg: Message,
        state: &mut State,
    ) -> Result<(), ActorProcessingErr> {
        let Message::Execute(cmd, reply) = msg;
        if cmd.agent() != state.key {
            let _ = reply.send(Err("wrong actor identity".into()));
            return Ok(());
        }
        let backend = state.backend.clone();
        let result = tokio::task::spawn_blocking(move || backend.run(cmd))
            .await
            .unwrap_or_else(|e| Err(e.to_string()));
        // Reply only after transaction commits; dropped reply is retriable.
        let _ = reply.send(result);
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let mode = args.next().ok_or("usage: durable-agent-poc DB|--postgres|--postgres-independent WORKER [TEST OPTION], or --consumer 127.0.0.1:PORT [--crash-after-consumer-commit]")?;
    if mode == "--consumer" {
        let address = args.next().ok_or("missing loopback consumer address")?;
        let crash = match args.next().as_deref() {
            None => false,
            Some("--crash-after-consumer-commit") => true,
            _ => return Err("unknown consumer test option".into()),
        };
        if args.next().is_some() {
            return Err("too many arguments".into());
        }
        // postgres::Client is synchronous; do not run it on Tokio's runtime.
        let dsn = std::env::var("ACTOR_TEST_CONSUMER_POSTGRES_URL")?;
        tokio::task::spawn_blocking(move || independent_consumer::serve(&dsn, &address, crash))
            .await??;
        return Ok(());
    }
    let independent = mode == "--postgres-independent";
    let is_postgres = mode == "--postgres" || independent;
    let worker = args.next().ok_or("missing worker identity")?;
    if worker.is_empty() || worker.len() > 128 {
        return Err("invalid worker identity".into());
    }
    let (crash, pause, dispatch_fault) = match args.next().as_deref() {
        None => (false, None, DispatchFault::None),
        Some("--crash-after-commit") => (true, None, DispatchFault::None),
        Some("--pause-before-apply") if is_postgres => (
            false,
            Some(PathBuf::from(
                args.next().ok_or("missing barrier directory")?,
            )),
            DispatchFault::None,
        ),
        Some("--crash-before-delivery") if is_postgres => {
            (false, None, DispatchFault::CrashBeforeDelivery)
        }
        Some("--crash-after-delivery") if is_postgres => {
            (false, None, DispatchFault::CrashAfterDelivery)
        }
        Some("--pause-before-delivery") if is_postgres => (
            false,
            None,
            DispatchFault::PauseBeforeDelivery(PathBuf::from(
                args.next().ok_or("missing delivery barrier directory")?,
            )),
        ),
        _ => return Err("unknown test option".into()),
    };
    if args.next().is_some() {
        return Err("too many arguments".into());
    }
    let backend = if is_postgres {
        let dsn = std::env::var("ACTOR_TEST_POSTGRES_URL")?;
        let consumer = if independent {
            independent_consumer::fixture_config(&dsn, "ractor_fencing_test_")?;
            Some(independent_consumer::Destination::from_env()?)
        } else {
            None
        };
        let url = dsn.clone();
        let destination = consumer.as_ref().map(|c| c.identity.clone());
        tokio::task::spawn_blocking(move || postgres_store::init(&url, destination.as_deref()))
            .await??;
        Backend::Postgres {
            dsn,
            worker: worker.clone(),
            pause,
            dispatch_fault,
            consumer,
        }
    } else {
        let path = PathBuf::from(mode);
        init(&path)?;
        Backend::Sqlite(path)
    };
    let mut actors: HashMap<String, ActorRef<Message>> = HashMap::new();
    println!("{}", json!({"ready": worker, "pid": std::process::id()}));
    io::stdout().flush()?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let cmd: Command = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                println!("{}", json!({"worker":worker,"error":e.to_string()}));
                io::stdout().flush()?;
                continue;
            }
        };
        let key = cmd.agent().to_owned();
        if key.is_empty() || key.len() > 128 {
            println!("{}", json!({"worker":worker,"error":"invalid agent ID"}));
            io::stdout().flush()?;
            continue;
        }
        if !actors.contains_key(&key) {
            let (actor, _) = Actor::spawn(
                Some(format!("agent:{key}")),
                DurableAgent,
                State {
                    backend: backend.clone(),
                    key: key.clone(),
                },
            )
            .await?;
            actors.insert(key.clone(), actor);
        }
        let actor = &actors[&key];
        let is_apply = matches!(cmd, Command::Apply { .. });
        let result = call_t!(actor, Message::Execute, 30000, cmd)
            .map_err(|e| e.to_string())
            .and_then(|v| v);
        match result {
            Ok(value) => {
                // Deliberate fixture fault: commit succeeded, no client response.
                if crash && is_apply {
                    std::process::exit(88);
                }
                println!("{}", json!({"worker":worker,"agent":key,"ok":value}));
            }
            Err(error) => println!("{}", json!({"worker":worker,"agent":key,"error":error})),
        }
        io::stdout().flush()?;
    }
    for actor in actors.values() {
        actor.stop(None);
    }
    Ok(())
}
