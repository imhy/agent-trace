//! One-hop traversal of typed edges in a pinned project's trace graph.
use super::*;
use datafusion::{
    physical_plan::{display::DisplayableExecutionPlan, execute_stream},
    prelude::{col, lit},
};
use futures::TryStreamExt;

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Parent,
    AttemptOf,
    RetryOf,
    #[serde(untagged)]
    Causal(trajectory_model::LinkKind),
}

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Direction {
    Outgoing,
    Incoming,
}

#[derive(PartialEq, Serialize, Deserialize)]
pub(super) struct Selection {
    pub(super) scope: String,
    pub(super) source_ns: String,
    pub(super) trace_id: String,
    pub(super) run_id: String,
    pub(super) attempt_id: Option<String>,
    pub(super) kind: Kind,
    pub(super) direction: Direction,
}

#[derive(Deserialize)]
pub(super) struct Request {
    #[serde(flatten)]
    pub(super) selection: Selection,
    pub(super) size: Option<usize>,
    pub(super) release: Option<i64>,
    #[serde(default)]
    pub(super) cuts: BTreeMap<String, i64>,
    pub(super) cursor: Option<String>,
    #[serde(default)]
    pub(super) explain: bool,
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    selection: Selection,
    policy: String,
    release: i64,
    neighbor: String,
}

pub(super) async fn query(server: &Server, reader: &Reader, value: Value) -> Result<Value> {
    let request: Request = serde_json::from_value(value)?;
    let s = &request.selection;
    let gateway = server.project(reader, &s.scope)?;
    let grant = &reader.grants[&s.scope];
    ensure!(!request.explain || grant.manage, "plan access denied");
    let size = request.size.unwrap_or(100);
    ensure!((1..=256).contains(&size), "page size outside 1..256");
    if matches!(s.kind, Kind::Causal(_)) {
        return links::query(server, reader, request, size).await;
    }
    ensure!(
        request.cuts.is_empty(),
        "structural adjacency takes a single release"
    );
    let s = request.selection;
    let attempt = matches!(
        (s.kind, s.direction),
        (Kind::RetryOf, _) | (Kind::AttemptOf, Direction::Outgoing)
    );
    ensure!(
        attempt == s.attempt_id.is_some(),
        "wrong endpoint type for edge direction"
    );
    let mut cut = request.release;
    let mut after = None;
    if let Some(token) = request.cursor {
        let saved: Cursor = handles::open(&server.key, "trace-neighbors-v1", &token)?;
        ensure!(
            saved.selection == s
                && saved.policy == reader.policy
                && cut.is_none_or(|id| id == saved.release),
            "adjacency cursor no longer valid"
        );
        cut = Some(saved.release);
        after = Some(saved.neighbor);
    }
    let release = gateway.pin(cut).await?;
    let ctx = gateway.context(&release).await?;
    let (endpoint, neighbor) = match s.direction {
        Direction::Outgoing => ("from_id", "to_id"),
        Direction::Incoming => ("to_id", "from_id"),
    };
    let kind = match s.kind {
        Kind::Parent => "parent",
        Kind::AttemptOf => "attempt_of",
        Kind::RetryOf => "retry_of",
        Kind::Causal(_) => unreachable!(),
    };
    let mut df = ctx
        .table("trace_edges")
        .await?
        .filter(col("source_ns").eq(lit(s.source_ns.clone())))?
        .filter(col("trace_id").eq(lit(s.trace_id.clone())))?
        .filter(col("kind").eq(lit(kind)))?
        .filter(col(endpoint).eq(lit(s.attempt_id.as_ref().unwrap_or(&s.run_id).clone())))?;
    if s.kind != Kind::Parent {
        // Attempts are local to their owning run, even when two runs reuse an attempt ID.
        df = df.filter(col("run_id").eq(lit(s.run_id.clone())))?;
    }
    if !grant.hidden_runs.is_empty() {
        let hidden: Vec<_> = grant.hidden_runs.iter().cloned().map(lit).collect();
        df = df.filter(col("run_id").in_list(hidden.clone(), true))?;
        if s.kind == Kind::Parent {
            df = df.filter(col("to_id").in_list(hidden, true))?;
        }
    }
    if let Some(after) = after {
        df = df.filter(col(neighbor).gt(lit(after)))?;
    }
    let frame = df
        .sort(vec![col(neighbor).sort(true, false)])?
        .limit(0, Some(size + 1))?
        .select_columns(&[
            "source_ns",
            "trace_id",
            "run_id",
            "kind",
            "from_id",
            "to_id",
        ])?;
    let plan = frame.create_physical_plan().await?;
    let batches = execute_stream(plan.clone(), Arc::new(frame.task_ctx()))?
        .try_collect::<Vec<_>>()
        .await?;
    let mut hits = rows(&batches)?;
    let more = hits.len() > size;
    hits.truncate(size);
    let next = if more {
        Some(handles::sign(
            &server.key,
            "trace-neighbors-v1",
            &Cursor {
                selection: s,
                policy: reader.policy.clone(),
                release: release.id,
                neighbor: string(hits.last().context("empty adjacency page")?, neighbor)?.into(),
            },
        )?)
    } else {
        None
    };
    let mut result = json!({"release":release.id,"rows":hits,"next_cursor":next});
    if request.explain {
        result["plan"] = json!(
            DisplayableExecutionPlan::with_metrics(plan.as_ref())
                .indent(false)
                .to_string()
        );
    }
    Ok(result)
}
