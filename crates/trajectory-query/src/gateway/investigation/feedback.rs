//! Filter the winning typed value and score on the same feedback instance.
use super::{stats::RunId, *};
use datafusion::physical_plan::{display::DisplayableExecutionPlan, execute_stream};
use futures::TryStreamExt;

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Selection {
    scope: String,
    dataset_id: String,
    feedback_key: Option<String>,
    feedback_id: Option<String>,
    revision: Option<u32>,
    subject: Option<RunId>,
    score_gte: Option<f64>,
    score_lte: Option<f64>,
    value: Option<Value>,
}

#[derive(Deserialize)]
struct Request {
    #[serde(flatten)]
    selection: Selection,
    release: Option<i64>,
    cursor: Option<String>,
    size: Option<usize>,
    #[serde(default)]
    exhaustive: bool,
    #[serde(default)]
    explain: bool,
}

#[derive(Serialize, Deserialize)]
struct Page {
    selection: Selection,
    release: i64,
    policy: String,
    after: String,
}

const MEMBERS: &str = "WITH ranked AS (
    SELECT *,ROW_NUMBER() OVER (PARTITION BY identity_key ORDER BY revision DESC,partition,batch_seq,ordinal) AS position
    FROM experiment_observations WHERE dataset_id=$1 AND kind IN ('example','repetition')
), members AS (SELECT * FROM ranked WHERE position=1 AND NOT removed)
SELECT f.identity_key,f.example_id,f.experiment_id,f.source_ns,f.trace_id,f.run_id,f.feedback_key,f.feedback_id,
       f.revision,f.score,f.value_text,f.value_number,f.value_bool FROM ";

pub(super) async fn query(server: &Server, reader: &Reader, request: Value) -> Result<Value> {
    let req: Request = serde_json::from_value(request)?;
    let selection = req.selection;
    let scope = &selection.scope;
    let gateway = server.project(reader, scope)?;
    ensure!(!selection.dataset_id.is_empty(), "missing dataset");
    ensure!(
        !req.explain || reader.grants[scope].manage,
        "plan access denied"
    );
    ensure!(
        selection
            .score_gte
            .zip(selection.score_lte)
            .is_none_or(|(lo, hi)| lo <= hi),
        "inverted score range"
    );
    let size = req.size.unwrap_or(100);
    ensure!((1..=256).contains(&size), "invalid page size");
    let mut release_id = req.release;
    let mut after = String::new();
    if let Some(token) = req.cursor {
        let prev: Page = handles::open(&server.key, "feedback-page-v1", &token)?;
        ensure!(
            prev.policy == reader.policy
                && prev.selection == selection
                && release_id.is_none_or(|id| id == prev.release),
            "feedback cursor scope changed"
        );
        release_id = Some(prev.release);
        after = prev.after;
    }
    ensure!(
        release_id.is_none_or(|id| id > 0),
        "feedback requires a sealed release"
    );
    let release = gateway.catalog.release(release_id).await?;
    if !release
        .tables
        .contains_key(trajectory_model::experiment::TABLE)
    {
        return Ok(json!({"release":release.id,"rows":[],"next":null}));
    }
    let indexed = !req.exhaustive
        && release
            .tables
            .contains_key(trajectory_model::experiment::CURRENT_FEEDBACK);
    let source = if indexed {
        trajectory_model::experiment::CURRENT_FEEDBACK
    } else {
        "feedback_history_winners"
    };
    let mut sql=format!("{MEMBERS}{source} f JOIN members e ON e.kind='example' AND e.dataset_id=f.dataset_id AND e.example_id=f.example_id
        JOIN members m ON m.kind='repetition' AND m.dataset_id=f.dataset_id AND m.example_id=f.example_id AND m.experiment_id=f.experiment_id
        AND m.source_ns=f.source_ns AND m.trace_id=f.trace_id AND m.run_id=f.run_id
        JOIN runs r ON r.source_ns=f.source_ns AND r.trace_id=f.trace_id AND r.run_id=f.run_id
        WHERE f.dataset_id=$1 AND NOT f.removed");
    let text = |s: &str| ScalarValue::Utf8(Some(s.to_owned()));
    let mut params = vec![text(&selection.dataset_id)];
    let mut predicate = |clause: &str, val: ScalarValue| {
        params.push(val);
        sql.push_str(&format!(" AND f.{clause}${}", params.len()));
    };
    for (clause, value) in [
        ("feedback_key=", &selection.feedback_key),
        ("feedback_id=", &selection.feedback_id),
    ] {
        if let Some(s) = value {
            predicate(clause, text(s));
        }
    }
    if !after.is_empty() {
        predicate("identity_key>", text(&after));
    }
    if let Some(subject) = &selection.subject {
        if indexed {
            let id = trajectory_model::experiment::subject_key(
                &subject.source_ns,
                &subject.trace_id,
                &subject.run_id,
            )?;
            predicate("subject_key=", text(&id));
        } else {
            predicate("source_ns=", text(&subject.source_ns));
            predicate("trace_id=", text(&subject.trace_id));
            predicate("run_id=", text(&subject.run_id));
        }
    }
    if let Some(revision) = selection.revision {
        predicate("revision=", ScalarValue::Int64(Some(revision.into())));
    }
    for (clause, bound) in [
        ("score>=", selection.score_gte),
        ("score<=", selection.score_lte),
    ] {
        if let Some(score) = bound {
            predicate(clause, ScalarValue::Float64(Some(score)));
        }
    }
    if let Some(value) = &selection.value {
        match value {
            Value::String(s) => predicate("value_text=", text(s)),
            Value::Number(n) => predicate(
                "value_number=",
                ScalarValue::Float64(Some(n.as_f64().context("invalid numeric feedback value")?)),
            ),
            Value::Bool(b) => predicate("value_bool=", ScalarValue::Boolean(Some(*b))),
            _ => anyhow::bail!("expected a scalar feedback value"),
        }
    }
    sql.push_str(" ORDER BY f.identity_key");
    let frame = gateway
        .context(&release)
        .await?
        .sql(&sql)
        .await?
        .with_param_values(params)?;
    let plan = frame.create_physical_plan().await?;
    let mut batches = execute_stream(plan.clone(), Arc::new(frame.task_ctx()))?;
    let mut hits = Vec::new();
    let mut continuation = None;
    while let Some(batch) = batches.try_next().await? {
        for mut row in rows(&[batch])? {
            if !reader.visible(scope, &row["run_id"])
                || reader.grants[scope].hidden_examples.contains(&(
                    selection.dataset_id.clone(),
                    string(&row, "example_id")?.to_owned(),
                ))
            {
                continue;
            }
            let fields = row.as_object_mut().context("invalid feedback row")?;
            let key = fields
                .remove("identity_key")
                .context("missing feedback identity")?;
            for name in ["value_text", "value_number", "value_bool"] {
                if let Some(value) = fields.remove(name) {
                    fields.insert("value".into(), value);
                }
            }
            hits.push(row);
            if hits.len() == size {
                continuation = key.as_str().map(str::to_owned);
            }
            if hits.len() > size {
                break;
            }
        }
        if hits.len() > size {
            break;
        }
    }
    let next = if hits.len() > size {
        hits.pop();
        Some(handles::sign(
            &server.key,
            "feedback-page-v1",
            &Page {
                selection,
                policy: reader.policy.clone(),
                release: release.id,
                after: continuation.context("missing continuation")?,
            },
        )?)
    } else {
        None
    };
    let mut result = json!({"release":release.id,"rows":hits,"next":next});
    if req.explain {
        result["execution"] = json!(source);
        result["plan"] = json!(
            DisplayableExecutionPlan::with_metrics(plan.as_ref())
                .indent(false)
                .to_string()
        );
    }
    Ok(result)
}
