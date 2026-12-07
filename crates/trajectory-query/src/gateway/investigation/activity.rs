//! User activity is attributed to completed visible roots in the requested UTC window.
use super::{
    analytics_page::{Page, Paging},
    stats::{self, Summary},
    *,
};
use chrono::{DateTime, Utc};
use std::cmp::Reverse;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    scope: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    user_id: Option<String>,
    #[serde(default)]
    exhaustive: bool,
}
#[derive(Deserialize)]
struct Request {
    #[serde(flatten)]
    selection: Selection,
    #[serde(flatten)]
    paging: Paging,
}

#[derive(Deserialize)]
pub(super) struct Amount {
    pub currency: String,
    pub units: String,
    pub scale: i64,
}

#[derive(Deserialize)]
pub(super) struct RootBucket {
    user_id: String,
    latest_completion: DateTime<Utc>,
    pub run_count: usize,
    pub errors: usize,
    pub latencies_ns: Vec<i64>,
    pub tokens: String,
    pub token_samples: usize,
    pub amounts: Vec<Amount>,
    pub cost_samples: usize,
}

type Users = BTreeMap<String, (DateTime<Utc>, Summary)>;

async fn from_buckets(g: &Gateway, r: &Reader, at: &Release, req: &Selection) -> Result<Users> {
    use datafusion::prelude::{col, lit};
    let ctx = g.context(at).await?;
    let mut df = ctx.table(trajectory_model::ACTIVITY).await?.filter(
        col("window_epoch_s")
            .gt_eq(lit(req.start.timestamp()))
            .and(col("window_epoch_s").lt(lit(req.end.timestamp()))),
    )?;
    let hidden = &r.grants[&req.scope].hidden_users;
    if !hidden.is_empty() {
        df = df.filter(col("user_id").in_list(hidden.iter().cloned().map(lit).collect(), true))?;
    }
    if let Some(user) = &req.user_id {
        df = df.filter(col("user_id").eq(lit(user.clone())))?;
    }
    let mut users = Users::new();
    for row in rows(&df.collect().await?)? {
        let bucket: RootBucket = serde_json::from_value(row)?;
        let (latest, summary) = users
            .entry(bucket.user_id.clone())
            .or_insert_with(|| (bucket.latest_completion, Summary::default()));
        *latest = (*latest).max(bucket.latest_completion);
        summary.add_root_bucket(bucket)?;
    }
    Ok(users)
}

pub(super) async fn query(s: &Server, r: &Reader, value: Value) -> Result<Value> {
    let Request {
        selection: req,
        paging,
    } = serde_json::from_value(value)?;
    ensure!(req.start < req.end, "invalid activity window");
    let gateway = s.project(r, &req.scope)?;
    let page = Page::open(s, r, &req.scope, "user-activity", &req, paging).await?;
    let boundary =
        |t: DateTime<Utc>| t.timestamp().rem_euclid(300) == 0 && t.timestamp_subsec_nanos() == 0;
    let materialized = !req.exhaustive
        && page.release.tables.contains_key(trajectory_model::ACTIVITY)
        && r.grants[&req.scope].hidden_runs.is_empty()
        && boundary(req.start)
        && boundary(req.end);
    let users = if materialized {
        from_buckets(gateway, r, &page.release, &req).await?
    } else {
        let members = stats::members(
            gateway,
            r,
            &req.scope,
            &page.release,
            stats::Population::CompletedRoots {
                user: req.user_id.as_deref(),
                start: req.start,
                end: req.end,
            },
            req.exhaustive,
        )
        .await?;
        let mut users = BTreeMap::new();
        for member in &members {
            let Some((id, time)) = member.user_id.as_deref().zip(member.end_time) else {
                continue;
            };
            let (latest, summary) = users
                .entry(id.to_owned())
                .or_insert_with(|| (time, Summary::default()));
            *latest = (*latest).max(time);
            summary.add(&[member], member.duration_ns);
        }
        users
    };
    let mut ordered: Vec<_> = users
        .into_iter()
        .map(|(id, (time, summary))| (Reverse(time), id, summary))
        .collect();
    ordered.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    let rows = ordered
        .into_iter()
        .map(|(Reverse(time), id, summary)| {
            (
                json!([time, id]),
                json!({"user_id":id,"latest_completed_root":time,"stats":summary.finish()}),
            )
        })
        .collect();
    let input = if materialized {
        trajectory_model::ACTIVITY
    } else if !req.exhaustive
        && (page.release.id < 0
            || page
                .release
                .tables
                .contains_key(trajectory_model::CONTRIBUTIONS))
    {
        trajectory_model::CONTRIBUTIONS
    } else {
        "runs"
    };
    let mut result = page.finish(&s.key, rows)?;
    result["population"] = json!({"input":input,"scope":req.scope,"policy":r.policy,"grain":"completed_root",
        "time_field":"end_time","start":req.start,"end":req.end,"currency":"reported per currency"});
    Ok(result)
}
