//! Scoped run metadata, reopenable project links and named payload delivery.
use super::*;
use base64::Engine;
use trajectory_journal::payload::{Attachment, Payloads};
use trajectory_trace::RunRequest;

#[derive(Clone, Deserialize, Serialize, Eq, Ord, PartialEq, PartialOrd)]
struct Key {
    run_id: String,
    source_ns: String,
    trace_id: String,
}

#[derive(Deserialize, Serialize)]
struct Link {
    scope: String,
    release: i64,
    key: Key,
}

pub(super) fn link(
    server: &Server,
    scope: &str,
    release: i64,
    source: &str,
    trace: &str,
    run: &str,
) -> Result<String> {
    let link = Link {
        scope: scope.into(),
        release,
        key: Key {
            source_ns: source.into(),
            trace_id: trace.into(),
            run_id: run.into(),
        },
    };
    let handle = handles::sign(&server.key, "project-run-v1", &link)?;
    Ok(format!("/v1/run-links/{handle}"))
}

async fn attachments(
    g: &Gateway,
    release: &Release,
    key: &Key,
    reader: &Reader,
    scope: &str,
) -> Result<Vec<(String, Attachment)>> {
    if release.id > 0 && !release.tables.contains_key(trajectory_model::LATENCY) {
        return Ok(Vec::new());
    }
    let refs = if release
        .tables
        .contains_key(trajectory_model::PAYLOAD_BINDINGS)
    {
        let run = trajectory_trace::ordering::endpoint_key(
            scope,
            &key.source_ns,
            &key.trace_id,
            &key.run_id,
            None,
        );
        pinned_rows(g,release,"SELECT DISTINCT payload_ref FROM payload_bindings WHERE run_key=$1 ORDER BY payload_ref",
                    vec![ScalarValue::Utf8(Some(run))]).await?
    } else {
        let args = [&key.source_ns, &key.trace_id, &key.run_id]
            .map(|s| ScalarValue::Utf8(Some(s.clone())))
            .to_vec();
        pinned_rows(g,release,"SELECT DISTINCT payload_ref FROM events WHERE source_ns=$1 AND trace_id=$2 AND run_id=$3 AND payload_ref IS NOT NULL ORDER BY payload_ref",args).await?
    };
    let mut out = Vec::new();
    if refs.is_empty() {
        return Ok(out);
    }
    let store = Payloads::new(g.catalog.clone(), &g.storage).await?;
    for row in refs {
        let id = string(&row, "payload_ref")?;
        if let Some(metadata) = store.attachment_metadata(id).await?
            && reader.grants[scope]
                .paths
                .contains(&vec!["attachments".into(), metadata.name.clone()])
        {
            out.push((id.to_string(), metadata));
        }
    }
    out.sort_by(|a, b| (&a.1.name, &a.0).cmp(&(&b.1.name, &b.0)));
    Ok(out)
}

pub(super) async fn payload_dependencies(
    server: &Server,
    reader: &Reader,
    scope: &str,
    store: &Payloads,
    v: &Value,
) -> Result<Value> {
    use super::analytics_page::{Page, Paging};
    use datafusion::prelude::{col, lit};
    let domain = store.domain(string(v, "subject")?, string(v, "policy")?)?;
    let paging: Paging = serde_json::from_value(v.clone())?;
    let page = Page::open(
        server,
        reader,
        scope,
        "payload-dependencies",
        &(scope, &domain),
        paging,
    )
    .await?;
    let empty = || json!({"release":page.release.id,"rows":[],"next_cursor":null});
    if !store.active_domain(&domain).await? {
        return Ok(empty());
    }
    let g = server.project(reader, scope)?;
    let ctx = g.context(&page.release).await?;
    let mut df = if page
        .release
        .tables
        .contains_key(trajectory_model::PAYLOAD_BINDINGS)
    {
        ctx.table(trajectory_model::PAYLOAD_BINDINGS)
            .await?
            .filter(col("domain_id").eq(lit(domain.clone())))?
    } else {
        let events = ctx.table("events").await?;
        if events
            .schema()
            .as_arrow()
            .field_with_name("payload_ref")
            .is_err()
        {
            return Ok(empty());
        }
        let refs: Vec<String> =
            sqlx::query_scalar("SELECT id FROM payload_manifest WHERE domain=$1")
                .bind(&domain)
                .fetch_all(&g.catalog.0)
                .await?;
        if refs.is_empty() {
            return Ok(empty());
        }
        events.filter(col("payload_ref").in_list(refs.into_iter().map(lit).collect(), false))?
    };
    let hidden = &reader.grants[scope].hidden_runs;
    if !hidden.is_empty() {
        df = df.filter(col("run_id").in_list(hidden.iter().cloned().map(lit).collect(), true))?;
    }
    let df = df
        .select_columns(&[
            "source_ns",
            "trace_id",
            "run_id",
            "attempt_id",
            "event_id",
            "revision",
        ])?
        .sort(vec![
            col("source_ns").sort(true, false),
            col("trace_id").sort(true, false),
            col("event_id").sort(true, false),
        ])?;
    let rows = rows(&df.collect().await?)?
        .into_iter()
        .map(|row| {
            (
                json!([row["source_ns"], row["trace_id"], row["event_id"]]),
                row,
            )
        })
        .collect();
    if !store.active_domain(&domain).await? {
        return Ok(empty());
    }
    page.finish(&server.key, rows)
}

async fn metadata(
    server: &Server,
    reader: &Reader,
    scope: &str,
    release: &Release,
    key: Key,
) -> Result<Option<Value>> {
    if reader.grants[scope].hidden_runs.contains(&key.run_id) {
        return Ok(None);
    }
    let g = server.project(reader, scope)?;
    let response = g
        .run(
            RunRequest {
                project: g.catalog.1.project.clone(),
                source_ns: key.source_ns.clone(),
                trace_id: key.trace_id.clone(),
                run_id: key.run_id.clone(),
                release: Some(crate::release_label(release.id)),
            },
            true,
        )
        .await?;
    if response["node"].is_null() {
        return Ok(None);
    }
    let mut run = response["node"].clone();
    if run["parent_id"]
        .as_str()
        .is_some_and(|id| reader.grants[scope].hidden_runs.contains(id))
    {
        run["parent_id"] = Value::Null;
    }
    let files = attachments(g, release, &key, reader, scope).await?;
    run["scope"] = json!(scope);
    run["project_link"] = json!(link(
        server,
        scope,
        release.id,
        &key.source_ns,
        &key.trace_id,
        &key.run_id
    )?);
    run["attachments"] = json!(files.into_iter().map(|(reference, m)| json!({"name":m.name,"sha256":m.sha256,"length":m.length,"reference":reference})).collect::<Vec<_>>());
    Ok(Some(run))
}

pub(super) async fn reopen(
    State(server): State<Server>,
    headers: HeaderMap,
    axum::extract::Path(handle): axum::extract::Path<String>,
) -> Response {
    let Ok(reader) = Reader::new(&headers) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let result: Result<_> = async {
        let link: Link = handles::open(&server.key, "project-run-v1", &handle)?;
        let release = server
            .project(&reader, &link.scope)?
            .pin(Some(link.release))
            .await?;
        let row = metadata(&server, &reader, &link.scope, &release, link.key)
            .await?
            .context("run unavailable")?;
        Ok(json!({"release":release.id,"run":row}))
    }
    .await;
    match result {
        Ok(value) => Json(value).into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

pub(super) async fn query(
    server: &Server,
    reader: &Reader,
    v: &Value,
    operation: &str,
) -> Result<Value> {
    let scope = string(v, "scope")?;
    let gateway = server.project(reader, scope)?;
    let release = cut(gateway, v).await?;
    if operation == "get-runs" {
        let mut keys: Vec<Key> = serde_json::from_value(v["keys"].clone())?;
        ensure!(keys.len() <= 256, "at most 256 run keys");
        keys.sort_unstable();
        keys.dedup();
        let mut rows = Vec::new();
        for key in keys {
            if let Some(row) = metadata(server, reader, scope, &release, key).await? {
                rows.push(row);
            }
        }
        return Ok(json!({"release":release.id,"runs":rows}));
    }
    let key: Key = serde_json::from_value(v.clone())?;
    if operation == "get-run" {
        let row = metadata(server, reader, scope, &release, key)
            .await?
            .context("run unavailable")?;
        return Ok(json!({"release":release.id,"run":row}));
    }
    ensure!(reader.visible(scope, &v["run_id"]), "run unavailable");
    let name = string(v, "name")?;
    let mut files = attachments(gateway, &release, &key, reader, scope)
        .await?
        .into_iter()
        .filter(|(id, attachment)| {
            attachment.name == name && v["reference"].as_str().is_none_or(|r| r == id)
        });
    let (id, metadata) = files.next().context("attachment unavailable")?;
    ensure!(
        files.next().is_none(),
        "multiple attachments have that name, select the reference"
    );
    let store = Payloads::new(gateway.catalog.clone(), &gateway.storage).await?;
    let (body, io) = store.read_attachment(&id).await?;
    Ok(
        json!({"release":release.id, "name":name, "reference":id, "sha256":metadata.sha256,
              "body":base64::engine::general_purpose::STANDARD.encode(body),"io":io}),
    )
}

pub(super) async fn trace_members(
    server: &Server,
    reader: &Reader,
    v: &Value,
    roots: bool,
) -> Result<Value> {
    let scope = string(v, "scope")?;
    let gateway = server.project(reader, scope)?;
    let release = cut(gateway, v).await?;
    let mut sql = String::from(
        "SELECT source_ns,trace_id,run_id,parent_run_id FROM runs WHERE source_ns=$1 AND trace_id=$2",
    );
    if roots {
        sql.push_str(" AND parent_run_id IS NULL");
    }
    sql.push_str(" ORDER BY run_id");
    let args = ["source_ns", "trace_id"]
        .map(|key| Ok(ScalarValue::Utf8(Some(string(v, key)?.into()))))
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    let rows: Vec<_> = pinned_rows(gateway, &release, &sql, args)
        .await?
        .into_iter()
        .filter(|row| reader.visible(scope, &row["run_id"]))
        .map(|mut row| {
            if row["parent_run_id"]
                .as_str()
                .is_some_and(|id| reader.grants[scope].hidden_runs.contains(id))
            {
                row["parent_run_id"] = Value::Null;
            }
            row
        })
        .collect();
    Ok(json!({"release":release.id,"rows":rows}))
}
