//! Loopback-only, independently persisted receiver fixture. No external effects.
use crate::postgres_store::Event;
use postgres::{Client, Config, NoTls, config::Host};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fmt,
    io::{BufRead, BufReader, Read, Write},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream},
    time::Duration,
};

const MAX_FRAME: u64 = 8192;
const IO_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub struct DeliveryError {
    permanent: bool,
    message: String,
}

impl DeliveryError {
    pub fn retryable(message: impl Into<String>) -> Self {
        Self {
            permanent: false,
            message: message.into(),
        }
    }

    pub fn permanent(message: impl Into<String>) -> Self {
        Self {
            permanent: true,
            message: message.into(),
        }
    }

    pub fn db(error: postgres::Error) -> Self {
        // A failed database operation or ambiguous commit never proves
        // absence of an effect. Retry the same immutable identity.
        Self::retryable(error.to_string())
    }
}

impl fmt::Display for DeliveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {}",
            if self.permanent {
                "permanent_delivery"
            } else {
                "retryable_delivery"
            },
            self.message
        )
    }
}

fn loopback(address: &str) -> Result<SocketAddrV4, String> {
    let address = address
        .parse::<SocketAddrV4>()
        .map_err(|_| "expected IPv4 loopback socket")?;
    if address.ip() != &Ipv4Addr::LOCALHOST {
        return Err("consumer transport is restricted to 127.0.0.1".into());
    }
    Ok(address)
}

pub fn fixture_config(dsn: &str, prefix: &str) -> Result<Config, String> {
    let mut config: Config = dsn.parse().map_err(|_| "invalid fixture DSN")?;
    // Check before a connection is made. No default host/database or remote
    // address is permitted in this new fixture path. Disallow hostaddr
    // overriding the checked host, and accept a single explicit port.
    if !config
        .get_dbname()
        .is_some_and(|name| name.starts_with(prefix))
        || !matches!(config.get_hosts(), [Host::Tcp(host)] if host == "127.0.0.1")
        || !config.get_hostaddrs().is_empty()
        || config.get_ports().len() != 1
    {
        return Err(format!(
            "expected explicit loopback {prefix}* disposable database DSN"
        ));
    }
    config.connect_timeout(Duration::from_secs(2));
    Ok(config)
}

#[derive(Clone)]
pub struct Destination {
    pub identity: String,
    address: SocketAddrV4,
}

impl Destination {
    pub fn from_env() -> Result<Self, String> {
        let identity = std::env::var("ACTOR_TEST_CONSUMER_ID")
            .map_err(|_| "missing ACTOR_TEST_CONSUMER_ID")?;
        if !valid_identity(&identity) {
            return Err("invalid receiver identity".into());
        }
        let address = loopback(
            &std::env::var("ACTOR_TEST_CONSUMER_ADDR")
                .map_err(|_| "missing ACTOR_TEST_CONSUMER_ADDR")?,
        )?;
        if address.port() == 0 {
            return Err("dispatcher requires an assigned receiver port".into());
        }
        Ok(Self { identity, address })
    }
}

fn valid_identity(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| {
            if [8, 13, 18, 23].contains(&i) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        })
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Delivery {
    receiver: String,
    event: Event,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum Response {
    Receipt {
        receiver: String,
        event: Event,
        duplicate: bool,
    },
    Permanent {
        reason: String,
    },
    Retryable {
        reason: String,
    },
}

fn write_frame(stream: &mut TcpStream, value: &impl Serialize) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec(value)?;
    if bytes.len() as u64 >= MAX_FRAME {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    bytes.push(b'\n');
    stream.write_all(&bytes)?;
    stream.flush()
}

fn read_frame<T: serde::de::DeserializeOwned>(stream: &mut TcpStream) -> std::io::Result<T> {
    let mut bytes = Vec::new();
    BufReader::new(stream.take(MAX_FRAME)).read_until(b'\n', &mut bytes)?;
    if bytes.last() != Some(&b'\n') {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "incomplete or oversized frame",
        ));
    }
    Ok(serde_json::from_slice(&bytes)?)
}

fn socket_timeouts(stream: &TcpStream) -> std::io::Result<()> {
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))
}

pub fn deliver(destination: &Destination, event: &Event) -> Result<bool, DeliveryError> {
    let mut stream =
        TcpStream::connect_timeout(&SocketAddr::V4(destination.address), Duration::from_secs(2))
            .map_err(|e| DeliveryError::retryable(e.to_string()))?;
    socket_timeouts(&stream).map_err(|e| DeliveryError::retryable(e.to_string()))?;
    write_frame(
        &mut stream,
        &Delivery {
            receiver: destination.identity.clone(),
            event: event.clone(),
        },
    )
    .map_err(|e| DeliveryError::retryable(e.to_string()))?;
    let response: Response =
        read_frame(&mut stream).map_err(|e| DeliveryError::retryable(e.to_string()))?;
    match response {
        Response::Receipt {
            receiver,
            event: received,
            duplicate,
        } if receiver == destination.identity && received == *event => Ok(duplicate),
        Response::Receipt { .. } => Err(DeliveryError::permanent(
            "receipt destination, ID or payload mismatch",
        )),
        Response::Permanent { reason } => Err(DeliveryError::permanent(reason)),
        Response::Retryable { reason } => Err(DeliveryError::retryable(reason)),
    }
}

fn connect(config: &Config) -> Result<Client, DeliveryError> {
    let mut client = config.connect(NoTls).map_err(DeliveryError::db)?;
    let db: String = client
        .query_one("SELECT current_database()", &[])
        .map_err(DeliveryError::db)?
        .get(0);
    if !db.starts_with("ractor_consumer_test_") {
        return Err(DeliveryError::permanent(
            "expected dedicated consumer database",
        ));
    }
    client
        .batch_execute("SET statement_timeout = '3s'")
        .map_err(DeliveryError::db)?;
    Ok(client)
}

fn init(config: &Config) -> Result<String, DeliveryError> {
    let mut client = connect(config)?;
    let mut tx = client.transaction().map_err(DeliveryError::db)?;
    tx.query_one("SELECT pg_advisory_xact_lock(721867321386)", &[])
        .map_err(DeliveryError::db)?;
    let initialized: bool = tx
        .query_one(
            "SELECT to_regclass('public.consumer_identity') IS NOT NULL",
            &[],
        )
        .map_err(DeliveryError::db)?
        .get(0);
    if !initialized {
        let existing: i64 = tx
            .query_one(
                "SELECT count(*) FROM pg_tables WHERE schemaname='public'",
                &[],
            )
            .map_err(DeliveryError::db)?
            .get(0);
        if existing != 0 {
            return Err(DeliveryError::permanent(
                "consumer requires an empty dedicated fixture on first run",
            ));
        }
    }
    tx.batch_execute(
        "CREATE TABLE IF NOT EXISTS consumer_identity (
            singleton BOOLEAN PRIMARY KEY CHECK(singleton),
            identity TEXT NOT NULL
        );
        INSERT INTO consumer_identity VALUES (TRUE, gen_random_uuid()::text)
            ON CONFLICT (singleton) DO NOTHING;
        CREATE TABLE IF NOT EXISTS consumer_inbox (
            agent TEXT NOT NULL, operation TEXT NOT NULL,
            result BIGINT NOT NULL, epoch BIGINT NOT NULL CHECK(epoch > 0),
            PRIMARY KEY(agent,operation)
        );
        CREATE TABLE IF NOT EXISTS consumer_effect (
            agent TEXT NOT NULL, operation TEXT NOT NULL,
            result BIGINT NOT NULL, epoch BIGINT NOT NULL,
            PRIMARY KEY(agent,operation),
            FOREIGN KEY(agent,operation) REFERENCES consumer_inbox(agent,operation)
        );",
    )
    .map_err(DeliveryError::db)?;
    let identity: String = tx
        .query_one(
            "SELECT identity FROM consumer_identity WHERE singleton",
            &[],
        )
        .map_err(DeliveryError::db)?
        .get(0);
    if !valid_identity(&identity) {
        return Err(DeliveryError::permanent(
            "invalid persisted receiver identity",
        ));
    }
    tx.commit().map_err(DeliveryError::db)?;
    Ok(identity)
}

fn apply(config: &Config, identity: &str, delivery: &Delivery) -> Result<bool, DeliveryError> {
    let event = &delivery.event;
    if delivery.receiver != identity {
        return Err(DeliveryError::permanent("recipient identity mismatch"));
    }
    if event.agent.is_empty()
        || event.agent.len() > 128
        || event.operation.is_empty()
        || event.operation.len() > 128
        || event.epoch <= 0
    {
        return Err(DeliveryError::permanent("invalid event ID or epoch"));
    }
    let mut client = connect(config)?;
    let mut tx = client.transaction().map_err(DeliveryError::db)?;
    let persisted: String = tx
        .query_one(
            "SELECT identity FROM consumer_identity WHERE singleton",
            &[],
        )
        .map_err(DeliveryError::db)?
        .get(0);
    if persisted != identity {
        return Err(DeliveryError::permanent(
            "receiver database identity changed",
        ));
    }
    // On concurrent duplicates, the unique key orders transactions. The
    // separate effect insertion happens only on first receipt, in that SAME
    // transaction. It is a DB row, not an arbitrary external action.
    let inserted = tx
        .execute(
            "INSERT INTO consumer_inbox VALUES ($1,$2,$3,$4)
         ON CONFLICT(agent,operation) DO NOTHING",
            &[&event.agent, &event.operation, &event.result, &event.epoch],
        )
        .map_err(DeliveryError::db)?;
    if inserted == 1 {
        tx.execute(
            "INSERT INTO consumer_effect VALUES ($1,$2,$3,$4)",
            &[&event.agent, &event.operation, &event.result, &event.epoch],
        )
        .map_err(DeliveryError::db)?;
    }
    let exact = tx
        .query_one(
            "SELECT EXISTS(
          SELECT 1 FROM consumer_inbox i JOIN consumer_effect e USING(agent,operation)
          WHERE i.agent=$1 AND i.operation=$2 AND i.result=$3 AND i.epoch=$4
            AND e.result=$3 AND e.epoch=$4)",
            &[&event.agent, &event.operation, &event.result, &event.epoch],
        )
        .map_err(DeliveryError::db)?
        .get::<_, bool>(0);
    if !exact {
        return Err(DeliveryError::permanent(
            "consumer idempotency key reused with different payload or missing effect",
        ));
    }
    tx.commit().map_err(DeliveryError::db)?;
    Ok(inserted == 0)
}

pub fn serve(dsn: &str, address: &str, crash_after_commit: bool) -> Result<(), String> {
    let config = fixture_config(dsn, "ractor_consumer_test_")?;
    let address = loopback(address)?;
    let identity = init(&config).map_err(|e| e.to_string())?;
    let listener = TcpListener::bind(address).map_err(|e| e.to_string())?;
    println!(
        "{}",
        json!({"ready":"consumer","address":listener.local_addr().map_err(|e|e.to_string())?,
        "receiver":identity,"pid":std::process::id()})
    );
    std::io::stdout().flush().map_err(|e| e.to_string())?;
    // One bounded request per connection. Multiple independent receiver
    // processes may use the same consumer database; unique keys serialize
    // duplicate delivery, not a single-process in-memory cache.
    for connection in listener.incoming() {
        let mut stream = connection.map_err(|e| e.to_string())?;
        if socket_timeouts(&stream).is_err() {
            continue;
        }
        let response = match read_frame::<Delivery>(&mut stream) {
            Ok(delivery) => match apply(&config, &identity, &delivery) {
                Ok(duplicate) => {
                    // Receiver, not dispatcher, dies after its own DB commit
                    // but before sending the durable receipt.
                    if crash_after_commit {
                        std::process::exit(91);
                    }
                    Response::Receipt {
                        receiver: identity.clone(),
                        event: delivery.event,
                        duplicate,
                    }
                }
                Err(error) if error.permanent => Response::Permanent {
                    reason: error.message,
                },
                Err(error) => Response::Retryable {
                    reason: error.message,
                },
            },
            Err(_) => Response::Permanent {
                reason: "invalid request frame".into(),
            },
        };
        // A lost response is safe: committed receipt/effect stays in DB.
        let _ = write_frame(&mut stream, &response);
    }
    Ok(())
}
