use crate::{FAILED_RUNS, handles, release_id, rows};
use anyhow::{Context, Result, ensure};
use arrow_array::{RecordBatch, StringArray, TimestampNanosecondArray};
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
use trajectory_trace::{RunRequest, directory};
use trajectory_trace::{TracePage, TraceRequest};

mod arena;
mod investigation;
#[derive(Clone)]
struct Gateway {
    arena: Arc<tokio::sync::Mutex<arena::Arena>>,
    pinned: Arc<Mutex<Option<(i64, SessionContext)>>>,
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
}
#[derive(Serialize, Deserialize)]
struct CursorPosition {
    trace_id: String,
    release: i64,
    #[serde(default)]
    offset: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<String>,
}

fn failed_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("run_id", DataType::Utf8, false),
        Field::new(
            "start_time",
            DataType::Timestamp(
                datafusion::arrow::datatypes::TimeUnit::Nanosecond,
                Some("UTC".into()),
            ),
            true,
        ),
    ]))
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
                .with_storage_options(self.storage.options())
                .load()
                .await?;
            ctx.register_table(name.as_str(), Arc::new(ds))?;
        }
        *self.pinned.lock().unwrap() = Some((release.id, ctx.clone()));
        Ok(ctx)
    }
    async fn trace_context(&self, release: &Release, trace: &str) -> Result<SessionContext> {
        if release.id < 0 {
            self.live_context(release.id, Some(trace)).await
        } else {
            self.context(release).await
        }
    }
    async fn plan(&self, stmt: &Statement, execute: bool) -> Result<(i64, DataFrame)> {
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
        if stmt.sql == FAILED_RUNS
            && release.index_base.is_some()
            && let [
                ScalarValue::Utf8(Some(project)),
                ScalarValue::TimestampNanosecond(Some(start), _),
                ScalarValue::TimestampNanosecond(Some(end), _),
            ] = values.as_slice()
        {
            let hits = if execute && project == &self.catalog.1.project && start < end {
                directory::scan(
                    &self.catalog,
                    self.objects.as_ref(),
                    &release,
                    directory::FAILURES,
                    &format!("{}~", directory::newest_first(*end)),
                    &format!("{}~", directory::newest_first(*start)),
                    20,
                )
                .await?
            } else {
                vec![]
            };
            let mut ids = Vec::new();
            let mut starts = Vec::new();
            for (_, row) in &hits {
                ids.push(row["run_id"].as_str().context("missing run")?);
                starts.push(crate::nanos(
                    row["start_time"]
                        .as_str()
                        .context("missing start")?
                        .parse()?,
                )?);
            }
            let batch = RecordBatch::try_new(
                failed_schema(),
                vec![
                    Arc::new(StringArray::from(ids)),
                    Arc::new(TimestampNanosecondArray::from(starts).with_timezone("UTC")),
                ],
            )?;
            return Ok((release.id, SessionContext::new().read_batch(batch)?));
        }
        let ctx = self.context(&release).await?;
        let opts = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        let mut df = ctx.sql_with_options(&stmt.sql, opts).await?;
        if stmt.parameters.is_some() {
            df = df.with_param_values(values)?;
        }
        Ok((release.id, df))
    }
    async fn info(&self, mut stmt: Statement, descriptor: FlightDescriptor) -> Result<FlightInfo> {
        let (id, df) = self.plan(&stmt, false).await?;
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
        if let Some(token) = req.cursor {
            let cursor: CursorPosition = handles::open(&self.secret, "trace-v1", &token)?;
            ensure!(
                cursor.trace_id == req.trace_id && id.is_none_or(|r| r == cursor.release),
                "cursor trace or release mismatch"
            );
            id = Some(cursor.release);
            offset = cursor.offset;
            after = cursor.after;
        }
        let release = self.pin(id).await?;
        if release.index_base.is_some() && (after.is_some() || offset == 0) {
            let prefix = directory::component(&req.trace_id);
            let low = after.map(|k| k + "\0").unwrap_or_else(|| prefix.clone());
            let hits = directory::scan(
                &self.catalog,
                self.objects.as_ref(),
                &release,
                directory::NODES,
                &low,
                &(prefix + "~"),
                req.page_size + 1,
            )
            .await?;
            let mut nodes = Vec::new();
            let mut last = None;
            let mut bytes = 0;
            let available = hits.len();
            for (key, node) in hits.into_iter().take(req.page_size) {
                bytes += serde_json::to_vec(&node)?.len() + 1;
                if bytes > 1024 * 1024 {
                    ensure!(
                        !nodes.is_empty(),
                        "one trace node exceeds the 1 MiB page payload limit"
                    );
                    break;
                }
                nodes.push(node);
                last = Some(key);
            }
            let next_cursor = if nodes.len() < available {
                // Older gateways can resume the offset at this same pinned release.
                let mut position = CursorPosition {
                    trace_id: req.trace_id,
                    release: release.id,
                    offset: offset + nodes.len(),
                    after: last,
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
            return Ok(TracePage {
                release: crate::release_label(release.id),
                nodes,
                next_cursor,
            });
        }
        let ctx = self.trace_context(&release, &req.trace_id).await?;
        // Four-table releases predate the run revision column.
        let revision = if release.id < 0 || release.tables.contains_key(TOOL_ERRORS) {
            "revision"
        } else {
            "CAST(NULL AS BIGINT) AS revision"
        };
        // Stable node order and a pinned release make the offset reproducible across processes.
        let sql=format!("SELECT * FROM (
          SELECT source_ns, trace_id, run_id, 0 AS node_order, 'run' AS kind, run_id AS id,
                 parent_run_id AS parent_id, CAST(NULL AS VARCHAR) AS retry_of, status, start_time, end_time, failed_attempts, {revision}
          FROM runs WHERE trace_id=$1
          UNION ALL
          SELECT source_ns, trace_id, run_id, 1, 'attempt', from_id, to_id, retry_of, status, start_time, end_time, NULL, NULL
          FROM trace_edges WHERE trace_id=$1 AND kind='attempt_of')
          ORDER BY source_ns,run_id,node_order,id LIMIT {} OFFSET {}",req.page_size+1,offset);
        let batches = ctx
            .sql(&sql)
            .await?
            .with_param_values(vec![ScalarValue::Utf8(Some(req.trace_id.clone()))])?
            .collect()
            .await?;
        let mut nodes = rows(&batches)?;
        let available = nodes.len();
        let mut bytes = 0;
        let mut count = 0;
        for node in nodes.iter_mut().take(req.page_size) {
            node.as_object_mut().unwrap().remove("node_order");
            bytes += serde_json::to_vec(node)?.len() + 1;
            if bytes > 1024 * 1024 {
                ensure!(
                    count > 0,
                    "one trace node exceeds the 1 MiB page payload limit"
                );
                break;
            }
            count += 1;
        }
        nodes.truncate(count);
        let more = count < available;
        let next = if more {
            Some(handles::sign(
                &self.secret,
                "trace-v1",
                &CursorPosition {
                    trace_id: req.trace_id,
                    release: release.id,
                    offset: offset + nodes.len(),
                    after: None,
                },
            )?)
        } else {
            None
        };
        Ok(TracePage {
            release: crate::release_label(release.id),
            nodes,
            next_cursor: next,
        })
    }
    async fn run(&self, req: RunRequest) -> Result<Value> {
        ensure!(req.project == self.catalog.1.project, "invalid project");
        let release = self
            .pin(req.release.as_deref().map(release_id).transpose()?)
            .await?;
        let node = if release.index_base.is_some() {
            let key = directory::run_key(&req.trace_id, &req.source_ns, &req.run_id);
            directory::scan(
                &self.catalog,
                self.objects.as_ref(),
                &release,
                directory::NODES,
                &key,
                &(key.clone() + "\0"),
                1,
            )
            .await?
            .pop()
            .map(|(_, v)| v)
        } else {
            let revision = if release.id < 0 || release.tables.contains_key(TOOL_ERRORS) {
                "revision"
            } else {
                "CAST(NULL AS BIGINT) AS revision"
            };
            let sql = format!(
                "SELECT source_ns,trace_id,run_id,'run' AS kind, run_id AS id,parent_run_id AS parent_id,status,start_time,end_time,failed_attempts,{revision} FROM runs WHERE trace_id=$1 AND source_ns=$2 AND run_id=$3"
            );
            let ctx = self.trace_context(&release, &req.trace_id).await?;
            let args = [req.trace_id, req.source_ns, req.run_id]
                .map(|v| ScalarValue::Utf8(Some(v)))
                .to_vec();
            let batches = ctx
                .sql(&sql)
                .await?
                .with_param_values(args)?
                .collect()
                .await?;
            rows(&batches)?.pop()
        };
        Ok(json!({"release":crate::release_label(release.id),"node":node}))
    }
    fn prepared(&self, bytes: &[u8]) -> Result<Statement> {
        handles::open(&self.secret, "prepared", std::str::from_utf8(bytes)?)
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
        self.info(
            parse_statement(&cmd.query).map_err(invalid)?,
            req.into_inner(),
        )
        .await
        .map(Response::new)
        .map_err(invalid)
    }
    async fn do_get_statement(
        &self,
        ticket: sql::TicketStatementQuery,
        _: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let handle = std::str::from_utf8(&ticket.statement_handle).map_err(invalid)?;
        let stmt = handles::open(&self.secret, "ticket", handle).map_err(invalid)?;
        let (_, df) = self.plan(&stmt, true).await.map_err(invalid)?;
        let schema = Arc::new(df.schema().as_arrow().clone());
        let batches = df
            .execute_stream()
            .await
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
        _: Request<Action>,
    ) -> Result<sql::ActionCreatePreparedStatementResult, Status> {
        let stmt = parse_statement(&cmd.query).map_err(invalid)?;
        if stmt.sql == FAILED_RUNS {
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
                dataset_schema: ipc_schema(&failed_schema()).map_err(invalid)?,
                parameter_schema: ipc_schema(&params).map_err(invalid)?,
            });
        }
        let (_, df) = self.plan(&stmt, false).await.map_err(invalid)?;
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
            .prepared(&cmd.prepared_statement_handle)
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
        self.info(
            self.prepared(&cmd.prepared_statement_handle)
                .map_err(invalid)?,
            req.into_inner(),
        )
        .await
        .map(Response::new)
        .map_err(invalid)
    }
    async fn do_action_close_prepared_statement(
        &self,
        cmd: sql::ActionClosePreparedStatementRequest,
        _: Request<Action>,
    ) -> Result<(), Status> {
        self.prepared(&cmd.prepared_statement_handle)
            .map_err(invalid)?;
        Ok(())
    }
    async fn do_action_fallback(
        &self,
        req: Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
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
                    .run(serde_json::from_slice(&action.body).map_err(invalid)?)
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
        arena: Default::default(),
        objects: storage.object_store()?,
        pinned: Default::default(),
        catalog,
        storage,
        secret,
    };
    let web = investigation::Server::from_env(gateway.clone()).await?;
    let flight = FlightServiceServer::with_interceptor(gateway, move |r: Request<()>| {
        if r.metadata().get("authorization").is_some_and(|v| {
            authorization
                .as_ref()
                .is_some_and(|a| v.as_encoded_bytes() == a.as_bytes())
        }) {
            Ok(r)
        } else {
            Err(Status::unauthenticated("invalid bearer token"))
        }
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
