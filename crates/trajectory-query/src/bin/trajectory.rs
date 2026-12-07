//! Command-line client for the two public Stage B services.
use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, RecordBatch, StringArray, TimestampNanosecondArray};
use arrow_flight::{Action, FlightInfo, sql::client::FlightSqlServiceClient};
use chrono::{DateTime, Duration, Utc};
use clap::{Parser, Subcommand, ValueEnum};
use futures::TryStreamExt;
use serde_json::{Value, json};
use std::{io::Read, path::PathBuf, sync::Arc};
use tonic::transport::Channel;
use trajectory_model::{Scope, api_token};
use trajectory_query::{FAILED_IDENTITIES, FAILED_RUNS, nanos, release_id, rows};
use trajectory_trace::TraceRequest;

#[derive(Parser)]
struct Cli {
    #[arg(
        long,
        env = "TRAJECTORY_FLIGHT_URL",
        default_value = "http://127.0.0.1:50051"
    )]
    flight_url: String,
    #[arg(
        long,
        env = "TRAJECTORY_INGEST_URL",
        default_value = "http://127.0.0.1:4318"
    )]
    ingest_url: String,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Send a file to native or OpenTelemetry ingest.
    Send {
        #[arg(value_enum)]
        format: Format,
        file: PathBuf,
    },
    /// Execute a read-only Flight SQL statement.
    Sql {
        statement: String,
        /// Measure from the execute request through the final Flight batch on a connected channel.
        #[arg(long)]
        timing: bool,
    },
    /// Run the latest 20 failed runs query in a half-open UTC window (default 24 hours).
    Failed {
        /// Include the full scoped identity for checking ordering ties.
        #[arg(long)]
        identities: bool,
        /// Measure from the prepare request through the final Flight batch on a connected channel.
        #[arg(long)]
        timing: bool,
        #[arg(long)]
        release: Option<String>,
        #[arg(long)]
        start: Option<DateTime<Utc>>,
        #[arg(long)]
        end: Option<DateTime<Utc>>,
    },
    /// Read a single run by its complete scoped identity.
    Run {
        trace_id: String,
        run_id: String,
        #[arg(long, default_value = "native")]
        source: String,
        #[arg(long)]
        release: Option<String>,
    },
    /// Retrieve a bounded page of trace nodes, including parent and retry links.
    Trace {
        trace_id: String,
        #[arg(long)]
        release: Option<String>,
        #[arg(long, default_value_t = 32)]
        page_size: usize,
        #[arg(long)]
        cursor: Option<String>,
    },
}
#[derive(Clone, ValueEnum)]
enum Format {
    Native,
    OtlpJson,
    OtlpProto,
}

async fn results(
    client: &mut FlightSqlServiceClient<Channel>,
    info: FlightInfo,
    started: Option<std::time::Instant>,
) -> Result<Value> {
    let release = std::str::from_utf8(&info.app_metadata)?;
    let mut values = Vec::new();
    for endpoint in info.endpoint {
        let ticket = endpoint.ticket.context("Flight endpoint has no ticket")?;
        let mut stream = client.do_get(ticket).await?;
        while let Some(batch) = stream.try_next().await? {
            values.extend(rows(&[batch])?);
        }
    }
    let elapsed = started.map(|s| s.elapsed().as_secs_f64() * 1000.0);
    let mut result = json!({"release":release,"rows":values});
    if let Some(ms) = elapsed {
        result["request_ms"] = json!(ms);
    }
    Ok(result)
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let token = api_token()?;
    if let Command::Send { format, file } = cli.command {
        let (route, ct) = match format {
            Format::Native => ("v1/batches", "application/json"),
            Format::OtlpJson => ("v1/traces", "application/json"),
            Format::OtlpProto => ("v1/traces", "application/x-protobuf"),
        };
        let body = if file.as_os_str() == "-" {
            let mut bytes = Vec::new();
            std::io::stdin()
                .take(2 * 1024 * 1024 + 1)
                .read_to_end(&mut bytes)?;
            bytes
        } else {
            std::fs::read(file)?
        };
        let response = reqwest::Client::new()
            .post(format!("{}/{route}", cli.ingest_url.trim_end_matches('/')))
            .bearer_auth(token)
            .header("content-type", ct)
            .body(body)
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;
        ensure!(
            status.is_success(),
            "HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        );
        println!(
            "{}",
            if body.is_empty() {
                "{}"
            } else {
                std::str::from_utf8(&body)?
            }
        );
        return Ok(());
    }
    let channel = Channel::from_shared(cli.flight_url)?.connect().await?;
    let mut client = FlightSqlServiceClient::new(channel);
    client.set_token(token);
    let output = match cli.command {
        Command::Send { .. } => unreachable!(),
        Command::Sql { statement, timing } => {
            let started = timing.then(std::time::Instant::now);
            let info = client.execute(statement, None).await?;
            results(&mut client, info, started).await?
        }
        Command::Failed {
            identities,
            timing,
            release,
            start,
            end,
        } => {
            let end = end.unwrap_or_else(Utc::now);
            let start = start.unwrap_or(end - Duration::days(1));
            ensure!(start < end, "start must precede end");
            let query = if identities {
                FAILED_IDENTITIES
            } else {
                FAILED_RUNS
            };
            let sql = match release {
                Some(r) => format!(
                    "AT RELEASE '{}' {query}",
                    trajectory_query::release_label(release_id(&r)?)
                ),
                None => query.into(),
            };
            let params = RecordBatch::try_from_iter([
                (
                    "project",
                    Arc::new(StringArray::from(vec![Scope::local()?.project])) as ArrayRef,
                ),
                (
                    "start",
                    Arc::new(
                        TimestampNanosecondArray::from(vec![nanos(start)?]).with_timezone("UTC"),
                    ),
                ),
                (
                    "end",
                    Arc::new(
                        TimestampNanosecondArray::from(vec![nanos(end)?]).with_timezone("UTC"),
                    ),
                ),
            ])?;
            let started = timing.then(std::time::Instant::now);
            let mut prepared = client.prepare(sql, None).await?;
            prepared.set_parameters(params)?;
            let info = prepared.execute().await?;
            let page = results(&mut client, info, started).await?;
            prepared.close().await?;
            page
        }
        Command::Run {
            trace_id,
            run_id,
            source,
            release,
        } => {
            let req = trajectory_trace::RunRequest {
                trace_id,
                run_id,
                source_ns: source,
                release,
                project: Scope::local()?.project,
            };
            let mut stream = client
                .do_action(Action::new("GetRun", serde_json::to_vec(&req)?))
                .await?;
            serde_json::from_slice(
                &stream
                    .message()
                    .await?
                    .context("empty GetRun response")?
                    .body,
            )?
        }
        Command::Trace {
            trace_id,
            release,
            page_size,
            cursor,
        } => {
            let req = TraceRequest {
                project: Scope::local()?.project,
                trace_id,
                release,
                page_size,
                cursor,
            };
            let mut stream = client
                .do_action(Action::new("GetTrace", serde_json::to_vec(&req)?))
                .await?;
            let result = stream.message().await?.context("empty GetTrace response")?;
            serde_json::from_slice(&result.body)?
        }
    };
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}
