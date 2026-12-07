use crate::{FAILED_IDENTITIES, FAILED_RUNS, handles, release_id, rows};
use anyhow::{Context, Result, ensure};
use arrow_array::RecordBatch;
use arrow_flight::{
    Action, ActionType, FlightDescriptor, FlightEndpoint, FlightInfo, IpcMessage, SchemaAsIpc,
    Ticket,
    decode::FlightRecordBatchStream,
    encode::FlightDataEncoderBuilder,
    error::FlightError,
    flight_service_server::{FlightService, FlightServiceServer},
    sql::{
        self, ProstMessageExt,
        server::{FlightSqlService, PeekableFlightDataStream},
    },
};
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use datafusion::{
    arrow::{
        datatypes::{DataType, Field, Schema},
        ipc::{
            reader::StreamReader,
            writer::{IpcWriteOptions, StreamWriter},
        },
    },
    common::ScalarValue,
    dataframe::DataFrame,
    execution::context::SQLOptions,
    prelude::{SessionConfig, SessionContext},
};
use futures::{TryStreamExt, stream};
use lance::dataset::builder::DatasetBuilder;
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Mutex;
use std::{io::Cursor, net::SocketAddr, sync::Arc};
use tonic::{Request, Response, Status};
use trajectory_catalog::{Catalog, Release};
use trajectory_model::{Storage, TOOL_ERRORS, api_token};
use trajectory_trace::{RunRequest, ordering};
use trajectory_trace::{TracePage, TraceRequest};

mod arena;
mod investigation;
mod run_search;
#[derive(Clone)]
struct Gateway {
    session: Arc<lance::session::Session>,
    arena: Arc<tokio::sync::Mutex<arena::Arena>>,
    pinned: Arc<Mutex<Option<(i64, SessionContext)>>>,
    point_contexts: Arc<Mutex<std::collections::BTreeMap<&'static str, (i64, SessionContext)>>>,
    objects: Arc<dyn object_store::ObjectStore>,
    catalog: Catalog,
    storage: Storage,
    secret: String,
}
#[derive(Serialize, Deserialize)]
struct Statement {
    sql: String,
    release: Option<i64>,
    parameters: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reader: Option<String>,
}

#[derive(Clone, Default)]
struct FlightAccess {
    reader: Option<String>,
    hidden: std::collections::BTreeSet<String>,
}

impl FlightAccess {
    fn from_request<T>(request: &Request<T>) -> Result<Self, Status> {
        request
            .extensions()
            .get::<Self>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("missing flight identity"))
    }
    fn authorize(&self, statement: &Statement) -> Result<()> {
        ensure!(
            self.reader == statement.reader,
            "statement belongs to a different reader or grant"
        );
        ensure!(
            self.reader.is_none()
                || matches!(statement.sql.as_str(), FAILED_RUNS | FAILED_IDENTITIES),
            "restricted Flight SQL requires a scoped failed-run query"
        );
        Ok(())
    }
}
#[derive(Serialize, Deserialize)]
struct CursorPosition {
    #[serde(default)]
    ranked: bool,
    trace_id: String,
    release: i64,
    #[serde(default)]
    offset: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<String>,
}

fn failed_schema(scoped: bool) -> Arc<Schema> {
    let mut fields = vec![
        Field::new("run_id", DataType::Utf8, false),
        Field::new(
            "start_time",
            DataType::Timestamp(
                datafusion::arrow::datatypes::TimeUnit::Nanosecond,
                Some("UTC".into()),
            ),
            true,
        ),
    ];
    if scoped {
        fields.extend(
            ["tenant_id", "project_id", "source_ns", "trace_id"]
                .map(|name| Field::new(name, DataType::Utf8, false)),
        );
    }
    Arc::new(Schema::new(fields))
}
fn invalid(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(e.to_string())
}
fn parse_statement(text: &str) -> Result<Statement> {
    ensure!(text.len() <= 65536, "SQL exceeds 64 KiB");
    let mut sql = text.trim();
    let mut release = None;
    if sql.get(..2).is_some_and(|s| s.eq_ignore_ascii_case("AT"))
        && sql[2..].starts_with(char::is_whitespace)
    {
        let rest = &sql[2..];
        let rest = rest.trim_start();
        let keyword = rest.get(..7).context("expected AT RELEASE 'R1'")?;
        ensure!(
            keyword.eq_ignore_ascii_case("RELEASE"),
            "expected AT RELEASE"
        );
        let rest = rest[7..]
            .trim_start()
            .strip_prefix('\'')
            .context("expected quoted release")?;
        let (id, stmt) = rest.split_once('\'').context("unterminated release ID")?;
        release = Some(release_id(id)?);
        sql = stmt.trim_start();
    }
    Ok(Statement {
        sql: sql.into(),
        release,
        parameters: None,
        reader: None,
    })
}
fn ipc_schema(schema: &Schema) -> Result<Bytes> {
    let IpcMessage(data) = SchemaAsIpc::new(schema, &IpcWriteOptions::default()).try_into()?;
    Ok(data)
}
fn encode_parameters(batch: &RecordBatch) -> Result<String> {
    ensure!(
        batch.num_rows() == 1 && batch.get_array_memory_size() <= 65536,
        "expected one parameter row up to 64 KiB"
    );
    let mut bytes = Vec::new();
    let mut writer = StreamWriter::try_new(&mut bytes, &batch.schema())?;
    writer.write(batch)?;
    writer.finish()?;
    drop(writer);
    Ok(B64.encode(bytes))
}
impl Gateway {
    /// A historical dataset belongs to the immutable owner of its catalog.
    /// Expose that scope in SQL for every release and live snapshot.
    fn register_projection(
        &self,
        ctx: &SessionContext,
        name: &str,
        provider: Arc<dyn datafusion::datasource::TableProvider>,
    ) -> Result<()> {
        let provider = if name == "runs" && provider.schema().index_of("tenant_id").is_err() {
            ctx.read_table(provider)?
                .with_column(
                    "tenant_id",
                    datafusion::prelude::lit(self.catalog.1.tenant.clone()),
                )?
                .into_view()
        } else {
            provider
        };
        ctx.register_table(name, provider)?;
        Ok(())
    }
    async fn context(&self, release: &Release) -> Result<SessionContext> {
        if release.id < 0 {
            return self.live_context(release.id, None).await;
        }
        if let Some((id, ctx)) = self.pinned.lock().unwrap().as_ref()
            && *id == release.id
        {
            return Ok(ctx.clone());
        }
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_default_catalog_and_schema("datafusion", "trajectory"),
        );
        // Expose only catalog-pinned providers through the SQL gateway.
        for function in ctx.state().table_functions().keys() {
            ctx.deregister_udtf(function);
        }
        for (name, table) in &release.tables {
            let ds = DatasetBuilder::from_uri(&table.uri)
                .with_version(table.version)
                .with_session(self.session.clone())
                .with_storage_options(self.storage.options())
                .load()
                .await?;
            let provider = lance::datafusion::LanceTableProvider::new(Arc::new(ds), false, false);
            let alias = if name == "raw_receipts"
                && release
                    .tables
                    .contains_key(trajectory_model::experiment::TABLE)
            {
                "trace_receipts"
            } else {
                name
            };
            self.register_projection(&ctx, alias, Arc::new(provider))?;
        }
        if release
            .tables
            .contains_key(trajectory_model::experiment::TABLE)
        {
            let membership = ctx.sql("SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY identity_key
                ORDER BY revision DESC, partition, batch_seq, ordinal) AS position FROM experiment_observations
                WHERE kind IN ('example','repetition')) WHERE position=1").await?.into_view();
            ctx.register_table("experiment_membership_history", membership.clone())?;
            if !release
                .tables
                .contains_key(trajectory_model::experiment::MEMBERSHIP)
            {
                ctx.register_table(trajectory_model::experiment::MEMBERSHIP, membership)?;
            }
            let raw = ctx.table(trajectory_model::experiment::TABLE).await?;
            let mut exact = ctx
                .sql(
                    "SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY identity_key
                ORDER BY revision DESC, partition, batch_seq, ordinal) AS feedback_position
                FROM experiment_observations WHERE kind='feedback') WHERE feedback_position=1",
                )
                .await?;
            for (name, null) in [
                ("value_text", ScalarValue::Utf8(None)),
                ("value_bool", ScalarValue::Boolean(None)),
                ("value_number", ScalarValue::Float64(None)),
            ] {
                if raw.schema().as_arrow().field_with_name(name).is_err() {
                    exact = exact.with_column(name, datafusion::prelude::lit(null))?;
                }
            }
            let exact = exact.into_view();
            ctx.register_table("feedback_history_winners", exact.clone())?;
            if !release
                .tables
                .contains_key(trajectory_model::experiment::CURRENT_FEEDBACK)
            {
                ctx.register_table(trajectory_model::experiment::CURRENT_FEEDBACK, exact)?;
            }
            let receipts = ctx
                .sql(
                    "SELECT * FROM trace_receipts UNION ALL BY NAME
                SELECT project_id, 'experiment' AS source_ns, trace_id, identity_key AS event_id,
                       'experiment-v1' AS protocol, batch_token, evidence_ref, incarnation,
                       partition, batch_seq, ordinal FROM experiment_observations",
                )
                .await?;
            ctx.register_table("raw_receipts", receipts.into_view())?;
        }
        *self.pinned.lock().unwrap() = Some((release.id, ctx.clone()));
        Ok(ctx)
    }
    async fn read_context(
        &self,
        release: &Release,
        trace: Option<&str>,
        table: Option<&'static str>,
    ) -> Result<SessionContext> {
        if release.id < 0 {
            return self.live_context(release.id, trace).await;
        }
        let Some(name) = table else {
            return self.context(release).await;
        };
        if let Some((id, ctx)) = self.pinned.lock().unwrap().as_ref()
            && *id == release.id
        {
            return Ok(ctx.clone());
        }
        if let Some((id, ctx)) = self.point_contexts.lock().unwrap().get(name)
            && *id == release.id
        {
            return Ok(ctx.clone());
        }
        // A sealed point or replay read uses just one pinned table. Keep its
        // Lance session across reads without opening other release manifests.
        let version = release.tables.get(name).context("missing pinned table")?;
        let ds = DatasetBuilder::from_uri(&version.uri)
            .with_version(version.version)
            .with_session(self.session.clone())
            .with_storage_options(self.storage.options())
            .load()
            .await?;
        let ctx = SessionContext::new();
        let provider = lance::datafusion::LanceTableProvider::new(Arc::new(ds), false, false);
        self.register_projection(&ctx, name, Arc::new(provider))?;
        self.point_contexts
            .lock()
            .unwrap()
            .insert(name, (release.id, ctx.clone()));
        Ok(ctx)
    }
    async fn plan(&self, stmt: &Statement, access: &FlightAccess) -> Result<(i64, DataFrame)> {
        access.authorize(stmt)?;
        let release = self.pin(stmt.release).await?;
        let mut values = Vec::new();
        if let Some(params) = &stmt.parameters {
            let batch = StreamReader::try_new(Cursor::new(B64.decode(params)?), None)?
                .next()
                .context("empty bindings")??;
            for a in batch.columns() {
                values.push(ScalarValue::try_from_array(a, 0)?);
            }
        }
        if matches!(stmt.sql.as_str(), FAILED_RUNS | FAILED_IDENTITIES) {
            let [
                ScalarValue::Utf8(Some(project)),
                ScalarValue::TimestampNanosecond(Some(start), _),
                ScalarValue::TimestampNanosecond(Some(end), _),
            ] = values.as_slice()
            else {
                anyhow::bail!("failed-run query requires a project and two timestamps")
            };
            use datafusion::prelude::{col, lit};
            let ctx = self.read_context(&release, None, Some("runs")).await?;
            let runs = ctx
                .table("runs")
                .await?
                .filter(col("project_id").eq(lit(project.clone())))?;
            let filter = run_search::RunFilter {
                status: Some("error".into()),
                start: Some(chrono::DateTime::from_timestamp_nanos(*start)),
                end: Some(chrono::DateTime::from_timestamp_nanos(*end)),
            };
            let df = run_search::ordered_frame(runs, &filter, &access.hidden, "", 20, false)?;
            let schema = failed_schema(stmt.sql == FAILED_IDENTITIES);
            let cols: Vec<_> = schema.fields.iter().map(|f| f.name().as_str()).collect();
            return Ok((release.id, df.select_columns(&cols)?));
        }
        let opts = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        let mut df = self
            .context(&release)
            .await?
            .sql_with_options(&stmt.sql, opts)
            .await?;
        if stmt.parameters.is_some() {
            df = df.with_param_values(values)?;
        }
        Ok((release.id, df))
    }
    async fn info(
        &self,
        mut stmt: Statement,
        descriptor: FlightDescriptor,
        access: &FlightAccess,
    ) -> Result<FlightInfo> {
        let (id, df) = self.plan(&stmt, access).await?;
        stmt.release = Some(id);
        let handle = handles::sign(&self.secret, "ticket", &stmt)?;
        let ticket = sql::TicketStatementQuery {
            statement_handle: handle.into(),
        };
        Ok(FlightInfo::new()
            .try_with_schema(df.schema().as_arrow())?
            .with_descriptor(descriptor)
            .with_endpoint(
                FlightEndpoint::new().with_ticket(Ticket::new(ticket.as_any().encode_to_vec())),
            )
            .with_app_metadata(crate::release_label(id)))
    }
    async fn trace(&self, req: TraceRequest) -> Result<TracePage> {
        ensure!(
            req.project == self.catalog.1.project && (1..=256).contains(&req.page_size),
            "invalid project or page size (1..256)"
        );
        let mut id = req.release.as_deref().map(release_id).transpose()?;
        let mut offset = 0;
        let mut after = None;
        let mut use_ranked = true;
        if let Some(token) = req.cursor {
            let cursor: CursorPosition = handles::open(&self.secret, "trace-v1", &token)?;
            ensure!(
                cursor.trace_id == req.trace_id && id.is_none_or(|r| r == cursor.release),
                "cursor trace or release mismatch"
            );
            id = Some(cursor.release);
            use_ranked = cursor.ranked;
            offset = cursor.offset;
            after = cursor.after;
        }
        let release = self.pin(id).await?;
        let ranked =
            use_ranked && (release.id < 0 || release.tables.contains_key(trajectory_model::REPLAY));
        let ctx = self
            .read_context(
                &release,
                Some(&req.trace_id),
                ranked.then_some(trajectory_model::REPLAY),
            )
            .await?;
        let mut nodes = if ranked {
            // Ranked cursors count every emitted node, including when the byte limit
            // ends a page early. The next rank is exact at the cursor's pinned cut.
            let rank = u64::try_from(offset)?;
            let lower = ordering::replay_key(&req.trace_id, rank);
            let upper =
                ordering::replay_key(&req.trace_id, rank.saturating_add(req.page_size as u64));
            let sql = "SELECT source_ns,trace_id,run_id,kind,id,parent_id,retry_of,status,start_time,end_time,
                failed_attempts,revision,replay_issue,replay_key FROM trace_replay
                WHERE replay_key BETWEEN $1 AND $2 ORDER BY replay_key";
            let batches = ctx
                .sql(sql)
                .await?
                .with_param_values(vec![
                    ScalarValue::Utf8(Some(lower)),
                    ScalarValue::Utf8(Some(upper)),
                ])?
                .collect()
                .await?;
            rows(&batches)?
        } else {
            Self::legacy_trace_nodes(&ctx, &release, &req.trace_id, req.page_size, offset, after)
                .await?
        };
        let mut ranked_after = None;
        let available = nodes.len();
        let mut bytes = 0;
        let mut count = 0;
        for node in nodes.iter_mut().take(req.page_size) {
            node.as_object_mut().unwrap().remove("node_order");
            let key = node.as_object_mut().unwrap().remove("replay_key");
            bytes += serde_json::to_vec(node)?.len() + 1;
            if bytes > 1024 * 1024 {
                ensure!(
                    count > 0,
                    "one trace node exceeds the 1 MiB page payload limit"
                );
                break;
            }
            if let Some(key) = key {
                ranked_after = key.as_str().map(str::to_owned);
            }
            count += 1;
        }
        nodes.truncate(count);
        let more = count < available;
        let next = if more {
            let key = if let Some(rank) = ranked_after {
                rank
            } else {
                let node = nodes.last().context("empty trace page")?;
                let component = |field: &str| -> Result<String> {
                    Ok(ordering::component(
                        node[field].as_str().context("missing node identity")?,
                    ))
                };
                let kind = if node["kind"] == "run" { "0!" } else { "1!" };
                [
                    component("trace_id")?,
                    component("source_ns")?,
                    component("run_id")?,
                    kind.into(),
                    component("id")?,
                ]
                .concat()
            };
            let mut position = CursorPosition {
                ranked,
                trace_id: req.trace_id,
                release: release.id,
                offset: offset + nodes.len(),
                after: Some(key),
            };
            let mut token = handles::sign(&self.secret, "trace-v1", &position)?;
            if token.len() > handles::MAX_HANDLE_BYTES {
                position.after = None;
                token = handles::sign(&self.secret, "trace-v1", &position)?;
            }
            Some(token)
        } else {
            None
        };
        Ok(TracePage {
            release: crate::release_label(release.id),
            nodes,
            next_cursor: next,
        })
    }
    async fn legacy_trace_nodes(
        ctx: &SessionContext,
        release: &Release,
        trace: &str,
        size: usize,
        offset: usize,
        after: Option<String>,
    ) -> Result<Vec<Value>> {
        // Four-table releases predate the run revision column.
        let revision = if release.id < 0 || release.tables.contains_key(TOOL_ERRORS) {
            "revision"
        } else {
            "CAST(NULL AS BIGINT) AS revision"
        };
        let mut args = vec![ScalarValue::Utf8(Some(trace.to_string()))];
        let (resume, skip) = if let Some(key) = after {
            let parts: Vec<_> = key.split('!').collect();
            let [encoded_trace, source, run, kind, id, ""] = parts.as_slice() else {
                anyhow::bail!("invalid trace cursor key");
            };
            let decode =
                |text: &str| -> Result<String> { Ok(String::from_utf8(hex::decode(text)?)?) };
            ensure!(decode(encoded_trace)? == trace, "cursor trace mismatch");
            ensure!(matches!(*kind, "0" | "1"), "invalid cursor node kind");
            args.extend([
                ScalarValue::Utf8(Some(decode(source)?)),
                ScalarValue::Utf8(Some(decode(run)?)),
                ScalarValue::Int32(Some(kind.parse()?)),
                ScalarValue::Utf8(Some(decode(id)?)),
            ]);
            (
                "WHERE source_ns > $2 OR (source_ns = $2 AND
                (run_id > $3 OR (run_id = $3 AND
                (node_order > $4 OR (node_order = $4 AND id > $5)))))",
                0,
            )
        } else {
            ("", offset)
        };
        let sql=format!("SELECT * FROM (
          SELECT source_ns, trace_id, run_id, 0 AS node_order, 'run' AS kind, run_id AS id,
                 parent_run_id AS parent_id, CAST(NULL AS VARCHAR) AS retry_of, status, start_time, end_time, failed_attempts, {revision}
          FROM runs WHERE trace_id=$1
          UNION ALL
          SELECT source_ns, trace_id, run_id, 1, 'attempt', from_id, to_id, retry_of, status, start_time, end_time, NULL, NULL
          FROM trace_edges WHERE trace_id=$1 AND kind='attempt_of')
          {resume} ORDER BY source_ns,run_id,node_order,id LIMIT {} OFFSET {skip}",size+1);
        let batches = ctx
            .sql(&sql)
            .await?
            .with_param_values(args)?
            .collect()
            .await?;
        rows(&batches)
    }
    async fn run(&self, req: RunRequest, include_thread: bool) -> Result<Value> {
        ensure!(req.project == self.catalog.1.project, "invalid project");
        let measure = (std::env::var("TRAJECTORY_MEASURE_POINT_SCAN").as_deref() == Ok("1"))
            .then(|| (std::time::SystemTime::now(), std::time::Instant::now()));
        let release = self
            .pin(req.release.as_deref().map(release_id).transpose()?)
            .await?;
        let revision = if release.id < 0 || release.tables.contains_key(TOOL_ERRORS) {
            "revision"
        } else {
            "CAST(NULL AS BIGINT) AS revision"
        };
        let ctx = self
            .read_context(&release, Some(&req.trace_id), Some("runs"))
            .await?;
        let mut thread_fields = "";
        if include_thread {
            let runs = ctx.table("runs").await?;
            let schema = runs.schema().as_arrow();
            if schema.field_with_name("thread_id").is_ok() {
                thread_fields = if schema.field_with_name("turn_id").is_ok() {
                    ",thread_id,CASE WHEN thread_id IS NOT NULL THEN coalesce(turn_id,trace_id) END AS turn_id"
                } else {
                    ",thread_id,CASE WHEN thread_id IS NOT NULL THEN trace_id END AS turn_id"
                };
            }
        }
        let sql = format!(
            "SELECT source_ns,trace_id,run_id,'run' AS kind, run_id AS id,parent_run_id AS parent_id,status,start_time,end_time,failed_attempts,{revision}{thread_fields} FROM runs WHERE trace_id=$1 AND source_ns=$2 AND run_id=$3"
        );
        let args = [req.trace_id, req.source_ns, req.run_id]
            .map(|v| ScalarValue::Utf8(Some(v)))
            .to_vec();
        let frame = ctx.sql(&sql).await?.with_param_values(args)?;
        let batches = if let Some((started, elapsed)) = measure {
            let plan = frame.create_physical_plan().await?;
            let planning_ms = elapsed.elapsed().as_secs_f64() * 1000.0;
            let ready = std::time::SystemTime::now();
            let batches =
                datafusion::physical_plan::collect(plan.clone(), Arc::new(frame.task_ctx()))
                    .await?;
            let report = json!({
                "release":release.id, "start_ns":started.duration_since(std::time::UNIX_EPOCH)?.as_nanos() as u64,
                "ready_ns":ready.duration_since(std::time::UNIX_EPOCH)?.as_nanos() as u64, "planning_ms":planning_ms,
                "plan":datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(plan.as_ref()).indent(false).to_string()
            });
            eprintln!("point_scan_metrics {report}");
            batches
        } else {
            frame.collect().await?
        };
        let node = rows(&batches)?.pop();
        Ok(json!({"release":crate::release_label(release.id),"node":node}))
    }
    fn prepared(&self, bytes: &[u8], access: &FlightAccess) -> Result<Statement> {
        let statement = handles::open(&self.secret, "prepared", std::str::from_utf8(bytes)?)?;
        access.authorize(&statement)?;
        Ok(statement)
    }
}

#[tonic::async_trait]
impl FlightSqlService for Gateway {
    type FlightService = Self;
    async fn get_flight_info_statement(
        &self,
        cmd: sql::CommandStatementQuery,
        req: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let access = FlightAccess::from_request(&req)?;
        let mut statement = parse_statement(&cmd.query).map_err(invalid)?;
        statement.reader = access.reader.clone();
        self.info(statement, req.into_inner(), &access)
            .await
            .map(Response::new)
            .map_err(invalid)
    }
    async fn do_get_statement(
        &self,
        ticket: sql::TicketStatementQuery,
        req: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let handle = std::str::from_utf8(&ticket.statement_handle).map_err(invalid)?;
        let stmt = handles::open(&self.secret, "ticket", handle).map_err(invalid)?;
        let access = FlightAccess::from_request(&req)?;
        let (release, df) = self.plan(&stmt, &access).await.map_err(invalid)?;
        let schema = Arc::new(df.schema().as_arrow().clone());
        let batches = if stmt.sql == FAILED_RUNS {
            run_search::execute(df, release, "flight_failed").await
        } else {
            df.execute_stream().await.map_err(Into::into)
        }
        .map_err(invalid)?
        .map_err(|e| FlightError::ExternalError(Box::new(e)));
        let stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batches)
            .map_err(Status::from);
        Ok(Response::new(Box::pin(stream)))
    }
    async fn do_action_create_prepared_statement(
        &self,
        cmd: sql::ActionCreatePreparedStatementRequest,
        req: Request<Action>,
    ) -> Result<sql::ActionCreatePreparedStatementResult, Status> {
        let access = FlightAccess::from_request(&req)?;
        let mut stmt = parse_statement(&cmd.query).map_err(invalid)?;
        stmt.reader = access.reader.clone();
        access.authorize(&stmt).map_err(invalid)?;
        if matches!(stmt.sql.as_str(), FAILED_RUNS | FAILED_IDENTITIES) {
            let ts = DataType::Timestamp(
                datafusion::arrow::datatypes::TimeUnit::Nanosecond,
                Some("UTC".into()),
            );
            let params = Schema::new(vec![
                Field::new("$1", DataType::Utf8, true),
                Field::new("$2", ts.clone(), true),
                Field::new("$3", ts, true),
            ]);
            return Ok(sql::ActionCreatePreparedStatementResult {
                prepared_statement_handle: handles::sign(&self.secret, "prepared", &stmt)
                    .map_err(invalid)?
                    .into(),
                dataset_schema: ipc_schema(&failed_schema(stmt.sql == FAILED_IDENTITIES))
                    .map_err(invalid)?,
                parameter_schema: ipc_schema(&params).map_err(invalid)?,
            });
        }
        let (_, df) = self.plan(&stmt, &access).await.map_err(invalid)?;
        let types = df.logical_plan().get_parameter_fields().map_err(invalid)?;
        let fields = (1..=types.len())
            .map(|i| {
                let key = format!("${i}");
                let ty = types
                    .get(&key)
                    .and_then(|v| v.as_ref())
                    .map(|f| f.data_type().clone())
                    .unwrap_or(DataType::Null);
                Field::new(key, ty, true)
            })
            .collect::<Vec<_>>();
        Ok(sql::ActionCreatePreparedStatementResult {
            prepared_statement_handle: handles::sign(&self.secret, "prepared", &stmt)
                .map_err(invalid)?
                .into(),
            dataset_schema: ipc_schema(df.schema().as_arrow()).map_err(invalid)?,
            parameter_schema: ipc_schema(&Schema::new(fields)).map_err(invalid)?,
        })
    }
    async fn do_put_prepared_statement_query(
        &self,
        cmd: sql::CommandPreparedStatementQuery,
        req: Request<PeekableFlightDataStream>,
    ) -> Result<sql::DoPutPreparedStatementResult, Status> {
        let mut stmt = self
            .prepared(
                &cmd.prepared_statement_handle,
                &FlightAccess::from_request(&req)?,
            )
            .map_err(invalid)?;
        let mut stream =
            FlightRecordBatchStream::new_from_flight_data(req.into_inner().map_err(Into::into));
        let batch = stream
            .try_next()
            .await
            .map_err(invalid)?
            .ok_or_else(|| invalid("expected parameter row"))?;
        stmt.parameters = Some(encode_parameters(&batch).map_err(invalid)?);
        if stream.try_next().await.map_err(invalid)?.is_some() {
            return Err(invalid("expected a single batch"));
        }
        Ok(sql::DoPutPreparedStatementResult {
            prepared_statement_handle: Some(
                handles::sign(&self.secret, "prepared", &stmt)
                    .map_err(invalid)?
                    .into(),
            ),
        })
    }
    async fn get_flight_info_prepared_statement(
        &self,
        cmd: sql::CommandPreparedStatementQuery,
        req: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let access = FlightAccess::from_request(&req)?;
        self.info(
            self.prepared(&cmd.prepared_statement_handle, &access)
                .map_err(invalid)?,
            req.into_inner(),
            &access,
        )
        .await
        .map(Response::new)
        .map_err(invalid)
    }
    async fn do_action_close_prepared_statement(
        &self,
        cmd: sql::ActionClosePreparedStatementRequest,
        req: Request<Action>,
    ) -> Result<(), Status> {
        self.prepared(
            &cmd.prepared_statement_handle,
            &FlightAccess::from_request(&req)?,
        )
        .map_err(invalid)?;
        Ok(())
    }
    async fn do_action_fallback(
        &self,
        req: Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        if FlightAccess::from_request(&req)?.reader.is_some() {
            return Err(Status::permission_denied(
                "this action requires full-project access",
            ));
        }
        let action = req.into_inner();
        let body = match action.r#type.as_str() {
            "GetTrace" => serde_json::to_vec(
                &self
                    .trace(serde_json::from_slice(&action.body).map_err(invalid)?)
                    .await
                    .map_err(invalid)?,
            ),
            "GetRun" => serde_json::to_vec(
                &self
                    .run(
                        serde_json::from_slice(&action.body).map_err(invalid)?,
                        false,
                    )
                    .await
                    .map_err(invalid)?,
            ),
            _ => return Err(Status::unimplemented("unknown action")),
        }
        .map_err(invalid)?;
        let msg = arrow_flight::Result { body: body.into() };
        Ok(Response::new(Box::pin(stream::once(async { Ok(msg) }))))
    }
    async fn list_custom_actions(&self) -> Option<Vec<Result<ActionType, Status>>> {
        Some(vec![
            Ok(ActionType {
                r#type: "GetTrace".into(),
                description: "Read a page of trace nodes at a sealed release".into(),
            }),
            Ok(ActionType {
                r#type: "GetRun".into(),
                description: "Read a scoped run at a sealed release".into(),
            }),
        ])
    }
    async fn register_sql_info(&self, _: i32, _: &sql::SqlInfo) {}
}

pub async fn serve(catalog: Catalog, addr: SocketAddr) -> Result<()> {
    let secret = catalog.signing_key().await?;
    // A configured policy reserves arbitrary SQL for an explicit full-project operator.
    let authorization = if std::env::var_os("TRAJECTORY_POLICY_FILE").is_some() {
        std::env::var("TRAJECTORY_SQL_OPERATOR_TOKEN")
            .ok()
            .filter(|s| !s.is_empty())
            .map(|s| format!("Bearer {s}"))
    } else {
        Some(format!("Bearer {}", api_token()?))
    };
    let storage = Storage::from_env();
    let gateway = Gateway {
        session: Default::default(),
        point_contexts: Default::default(),
        arena: Default::default(),
        objects: storage.object_store()?,
        pinned: Default::default(),
        catalog,
        storage,
        secret,
    };
    let web = investigation::Server::from_env(gateway.clone()).await?;
    let scope = gateway.catalog.1.name();
    let flight = FlightServiceServer::with_interceptor(gateway, move |mut r: Request<()>| {
        let auth = r
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| Status::unauthenticated("missing bearer token"))?;
        let access = if authorization.as_deref() == Some(auth) {
            FlightAccess::default()
        } else {
            use sha2::{Digest, Sha256};
            let token = auth
                .strip_prefix("Bearer ")
                .ok_or_else(|| Status::unauthenticated("invalid bearer token"))?;
            let mut grants = trajectory_model::policy::grants(token)
                .map_err(|_| Status::unauthenticated("invalid bearer token"))?;
            let grant = grants
                .remove(&scope)
                .ok_or_else(|| Status::permission_denied("scope denied"))?;
            let policy = serde_json::to_vec(&(Sha256::digest(token).as_slice(), &scope, &grant))
                .map_err(invalid)?;
            FlightAccess {
                reader: Some(hex::encode(Sha256::digest(policy))),
                hidden: grant.hidden_runs,
            }
        };
        r.extensions_mut().insert(access);
        Ok(r)
    });
    let grpc = tonic::transport::Server::builder()
        .add_service(flight)
        .serve(addr);
    if let Some((listener, router)) = web {
        tokio::try_join!(async { Ok::<_, anyhow::Error>(grpc.await?) }, async {
            Ok(axum::serve(listener, router).await?)
        })?;
    } else {
        grpc.await?;
    }
    Ok(())
}
