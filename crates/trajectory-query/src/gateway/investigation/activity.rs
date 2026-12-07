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

pub(super) async fn query(s: &Server, r: &Reader, value: Value) -> Result<Value> {
    let Request {
        selection: req,
        paging,
    } = serde_json::from_value(value)?;
    ensure!(req.start < req.end, "invalid activity window");
    let gateway = s.project(r, &req.scope)?;
    let page = Page::open(s, r, &req.scope, "user-activity", &req, paging).await?;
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
            .entry(id)
            .or_insert_with(|| (time, Summary::default()));
        *latest = (*latest).max(time);
        summary.add(&[member], member.duration_ns);
    }
    let mut ordered: Vec<_> = users
        .into_iter()
        .map(|(id, (time, summary))| (Reverse(time), id, summary))
        .collect();
    ordered.sort_by_key(|(time, id, _)| (*time, *id));
    let rows = ordered
        .into_iter()
        .map(|(Reverse(time), id, summary)| {
            (
                json!([time, id]),
                json!({"user_id":id,"latest_completed_root":time,"stats":summary.finish()}),
            )
        })
        .collect();
    page.finish(&s.key, rows)
}
