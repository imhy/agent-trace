use super::*;
use datafusion::prelude::{col, lit};
use sqlx::{Postgres, Transaction};
use trajectory_writer::monitor::append_members;

pub(super) async fn append(
    g: &Gateway,
    tx: &mut Transaction<'_, Postgres>,
    execution: &str,
    release: i64,
    evaluations: &[Value],
) -> Result<()> {
    // Rules can finish concurrently. The directory serializes only its pinned
    // append. Result membership, output pin and outbox share the transaction.
    let lock = serde_json::to_string(&("monitor-export-directory", g.catalog.1.name()))?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock)
        .execute(&mut **tx)
        .await?;
    let saved: Option<Value> = sqlx::query_scalar("SELECT table_pin FROM monitor_export_directory")
        .fetch_optional(&mut **tx)
        .await?;
    let mut previous: Option<TableVersion> = saved.map(serde_json::from_value).transpose()?;
    if previous.is_none() {
        // Older installations retain the immutable output for each execution.
        let pins: Vec<(String,i64, Value)> = sqlx::query_as(
            "SELECT execution_key,release_id,output_table FROM monitor_run ORDER BY release_id,execution_key",
        )
        .fetch_all(&mut **tx)
        .await?;
        for (key, cut, pin) in pins {
            let rows = output(g, serde_json::from_value(pin)?).await?;
            previous = Some(
                append_members(
                    &g.storage,
                    &g.catalog.1,
                    previous.as_ref(),
                    &key,
                    cut,
                    &rows,
                )
                .await?,
            );
        }
    }
    let pin = append_members(
        &g.storage,
        &g.catalog.1,
        previous.as_ref(),
        execution,
        release,
        evaluations,
    )
    .await?;
    sqlx::query(
        "INSERT INTO monitor_export_directory(singleton,table_pin) VALUES(true,$1)
                 ON CONFLICT(singleton) DO UPDATE SET table_pin=excluded.table_pin",
    )
    .bind(serde_json::to_value(pin)?)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(super) async fn for_run(
    g: &Gateway,
    r: &Reader,
    scope: &str,
    release: i64,
    request: &Value,
) -> Result<Value> {
    let subject: RunId = serde_json::from_value(request["subject"].clone())?;
    ensure!(
        [&subject.source_ns, &subject.trace_id, &subject.run_id]
            .iter()
            .all(|v| !v.is_empty()),
        "incomplete run identity"
    );
    let grant = &r.grants[scope];
    let explain = request.get("explain") == Some(&Value::Bool(true));
    ensure!(!explain || grant.manage, "export plan access denied");
    let mut result = json!({"scope":scope,"release":release,"exports":[]});
    if grant.hidden_runs.contains(&subject.run_id) {
        return Ok(result);
    }
    let pin: Option<Value> = sqlx::query_scalar("SELECT table_pin FROM monitor_export_directory")
        .fetch_optional(&g.catalog.0)
        .await?;
    let mut keys = BTreeSet::new();
    if let Some(pin) = pin {
        let pin: TableVersion = serde_json::from_value(pin)?;
        let ds = DatasetBuilder::from_uri(&pin.uri)
            .with_version(pin.version)
            .with_storage_options(g.storage.options())
            .load()
            .await?;
        let mut scan = ds.scan();
        let key = trajectory_model::experiment::subject_key(
            &subject.source_ns,
            &subject.trace_id,
            &subject.run_id,
        )?;
        scan.filter_expr(
            col("subject_key")
                .eq(lit(key))
                .and(col("release_id").lt_eq(lit(release))),
        )
        .project(&["execution_key"])?;
        if explain {
            result["plan"] = json!(scan.analyze_plan().await?);
        }
        for row in rows(&[scan.try_into_batch().await?])? {
            keys.insert(string(&row, "execution_key")?.to_owned());
        }
    } else {
        // A restored catalog can predate the reverse index. Check the exact
        // subject in each pinned output until the next publication rebuilds it.
        let pins: Vec<(String, Value)> = sqlx::query_as(
            "SELECT execution_key,output_table FROM monitor_run WHERE release_id <= $1",
        )
        .bind(release)
        .fetch_all(&g.catalog.0)
        .await?;
        for (key, pin) in pins {
            let pin: TableVersion = serde_json::from_value(pin)?;
            let ds = DatasetBuilder::from_uri(&pin.uri)
                .with_version(pin.version)
                .with_storage_options(g.storage.options())
                .load()
                .await?;
            let filter = col("source_ns")
                .eq(lit(subject.source_ns.clone()))
                .and(col("trace_id").eq(lit(subject.trace_id.clone())))
                .and(col("run_id").eq(lit(subject.run_id.clone())));
            if ds
                .scan()
                .filter_expr(filter)
                .project(&["run_id"])?
                .try_into_batch()
                .await?
                .num_rows()
                > 0
            {
                keys.insert(key);
            }
        }
    }
    let matches: Vec<(String,i64,i64,String,Value)> = sqlx::query_as(
        "SELECT m.rule_name,m.rule_version,m.release_id,m.execution_key,d.specification
         FROM monitor_run m JOIN investigation_definition d ON d.kind='rule' AND d.name=m.rule_name AND d.version=m.rule_version
         WHERE m.execution_key=ANY($1) AND m.release_id<=$2 ORDER BY m.release_id,m.rule_name,m.rule_version,m.execution_key")
        .bind(keys.into_iter().collect::<Vec<_>>()).bind(release).fetch_all(&g.catalog.0).await?;
    let mut exports = Vec::new();
    for (name, version, cut, execution, spec) in matches {
        let rule: Definition = serde_json::from_value(spec)?;
        if rule.rule.filter.prepare(&grant.paths).is_ok() {
            exports.push(
                json!({"name":name,"version":version,"release":cut,"execution_key":execution}),
            );
        }
    }
    result["exports"] = json!(exports);
    Ok(result)
}
