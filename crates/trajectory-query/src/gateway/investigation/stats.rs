//! Q09 groups the current authorized members at the grain requested by the caller.
use super::*;
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use datafusion::prelude::{col, lit};
use futures::TryStreamExt;
use std::collections::BTreeSet;
use trajectory_model::CONTRIBUTIONS;

#[derive(Clone, Deserialize, Serialize, Ord, PartialOrd, Eq, PartialEq)]
pub(super) struct RunId {
    pub source_ns: String,
    pub trace_id: String,
    pub run_id: String,
}

#[derive(Deserialize)]
pub(super) struct Member {
    #[serde(flatten)]
    pub id: RunId,
    pub parent_run_id: Option<String>,
    pub start_time: Option<DateTime<Utc>>,
    pub end_time: Option<DateTime<Utc>>,
    pub status: String,
    pub thread_id: Option<String>,
    pub turn_id: Option<String>,
    pub user_id: Option<String>,
    pub total_tokens: Option<u64>,
    pub cost_units: Option<i64>,
    pub cost_scale: Option<u8>,
    pub cost_currency: Option<String>,
    pub duration_ns: Option<i64>,
    #[serde(default)]
    pub feedback: Vec<f64>,
}
impl Member {
    pub fn failed(&self) -> bool {
        matches!(self.status.as_str(), "error" | "timeout")
    }
    pub fn turn(&self) -> Option<(&str, &str, &str)> {
        Some((
            self.thread_id.as_deref()?,
            &self.id.source_ns,
            self.turn_id.as_deref().unwrap_or(&self.id.trace_id),
        ))
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Grain {
    #[default]
    Run,
    Trace,
    Turn,
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Dimension {
    Status,
    SourceNs,
    ThreadId,
    UserId,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    scope: String,
    release: Option<i64>,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    bucket_seconds: u32,
    #[serde(default)]
    grain: Grain,
    dimension: Option<Dimension>,
    #[serde(default)]
    filter: RunFilter,
    thread_id: Option<String>,
    feedback_key: Option<String>,
    drill: Option<Drill>,
    #[serde(default)]
    exhaustive: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Drill {
    bucket_start: DateTime<Utc>,
    group: Option<String>,
    metric: Metric,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Metric {
    Count,
    Errors,
    Latency,
    Cost,
    Tokens,
    Feedback,
}

pub(super) enum Population<'a> {
    Runs {
        thread: Option<&'a str>,
        window: Option<(DateTime<Utc>, DateTime<Utc>)>,
    },
    CompletedRoots {
        user: Option<&'a str>,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    },
}

pub(super) async fn members(
    gateway: &Gateway,
    reader: &Reader,
    scope: &str,
    cut: &Release,
    population: Population<'_>,
    exhaustive: bool,
) -> Result<Vec<Member>> {
    let ctx = gateway.context(cut).await?;
    let table = if !exhaustive && (cut.id < 0 || cut.tables.contains_key(CONTRIBUTIONS)) {
        CONTRIBUTIONS
    } else {
        "runs"
    };
    let mut frame = ctx.table(table).await?;
    let hidden = &reader.grants[scope].hidden_runs;
    if !hidden.is_empty() {
        frame =
            frame.filter(col("run_id").in_list(hidden.iter().cloned().map(lit).collect(), true))?;
    }
    let (field, exact, window_field, window) = match population {
        Population::Runs { thread, window } => ("thread_id", thread, "start_time", window),
        Population::CompletedRoots { user, start, end } => {
            if frame
                .schema()
                .as_arrow()
                .field_with_name("user_id")
                .is_err()
            {
                return Ok(vec![]);
            }
            frame = frame.filter(
                col("parent_run_id")
                    .is_null()
                    .and(col("user_id").is_not_null()),
            )?;
            ("user_id", user, "end_time", Some((start, end)))
        }
    };
    if let Some(value) = exact {
        if frame.schema().as_arrow().field_with_name(field).is_err() {
            return Ok(vec![]);
        }
        frame = frame.filter(col(field).eq(lit(value)))?;
    }
    if let Some((start, end)) = window {
        let ts = |time| -> Result<_> {
            Ok(lit(ScalarValue::TimestampNanosecond(
                Some(crate::nanos(time)?),
                Some("UTC".into()),
            )))
        };
        frame = frame.filter(
            col(window_field)
                .gt_eq(ts(start)?)
                .and(col(window_field).lt(ts(end)?)),
        )?;
        if table == CONTRIBUTIONS && window_field == "start_time" {
            let lo = start.timestamp().div_euclid(300) * 300;
            let hi = end.timestamp().div_euclid(300) * 300;
            frame = frame.filter(col("window_epoch_s").between(lit(lo), lit(hi)))?;
        }
    }
    let fields: Vec<_> = trajectory_writer::contributions::FIELDS
        .iter()
        .copied()
        .chain(["duration_ns"])
        .filter(|f| frame.schema().as_arrow().field_with_name(f).is_ok())
        .collect();
    let mut stream = frame.select_columns(&fields)?.execute_stream().await?;
    let mut members = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        for row in rows(&[batch])? {
            let mut member: Member = serde_json::from_value(row)?;
            if member
                .user_id
                .as_ref()
                .is_some_and(|id| reader.grants[scope].hidden_users.contains(id))
            {
                member.user_id = None;
            }
            if table == "runs" {
                member.duration_ns = member
                    .start_time
                    .zip(member.end_time)
                    .and_then(|(s, e)| (e >= s).then(|| (e - s).num_nanoseconds()).flatten());
            }
            members.push(member);
        }
    }
    members.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(members)
}

pub(super) async fn feedback(
    g: &Gateway,
    reader: &Reader,
    scope: &str,
    release: &Release,
    key: &str,
    members: &mut [Member],
    exhaustive: bool,
) -> Result<()> {
    ensure!(release.id > 0, "feedback requires a sealed release");
    if !release
        .tables
        .contains_key(trajectory_model::experiment::TABLE)
    {
        return Ok(());
    }
    let (membership, scores) = if exhaustive {
        ("experiment_membership_history", "feedback_history_winners")
    } else {
        (
            trajectory_model::experiment::MEMBERSHIP,
            trajectory_model::experiment::CURRENT_FEEDBACK,
        )
    };
    let sql = format!("WITH active AS (SELECT * FROM {membership} WHERE NOT removed)
        SELECT f.dataset_id, f.example_id, f.source_ns, f.trace_id, f.run_id, f.score FROM {scores} f
        JOIN active e ON e.kind='example' AND e.dataset_id=f.dataset_id AND e.example_id=f.example_id
        JOIN active r ON r.kind='repetition' AND r.dataset_id=f.dataset_id AND r.example_id=f.example_id
        AND r.experiment_id=f.experiment_id AND r.source_ns=f.source_ns AND r.trace_id=f.trace_id AND r.run_id=f.run_id
        WHERE NOT f.removed AND f.feedback_key=$1 ORDER BY f.identity_key");
    let scores = pinned_rows(g, release, &sql, vec![ScalarValue::Utf8(Some(key.into()))]).await?;
    let mut by_id: BTreeMap<_, _> = members.iter_mut().map(|m| (m.id.clone(), m)).collect();
    for row in scores {
        let example = (
            string(&row, "dataset_id")?.to_owned(),
            string(&row, "example_id")?.to_owned(),
        );
        if !reader.grants[scope].hidden_examples.contains(&example)
            && let Some(member) = by_id.get_mut(&serde_json::from_value::<RunId>(row.clone())?)
            && let Some(n) = row["score"].as_f64()
        {
            member.feedback.push(n);
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct Amount {
    currency: String,
    units: String,
    scale: i64,
}

#[derive(Deserialize)]
pub(super) struct Usage {
    tokens: String,
    token_samples: usize,
    amounts: Vec<Amount>,
    cost_samples: usize,
}

#[derive(Default)]
pub(super) struct Summary {
    count: usize,
    errors: usize,
    latencies: Vec<i64>,
    tokens: u128,
    token_samples: usize,
    amounts: BTreeMap<String, BigDecimal>,
    cost_samples: usize,
    feedback_samples: usize,
    feedback_sum: f64,
}
impl Summary {
    pub fn add(&mut self, members: &[&Member], latency: Option<i64>) {
        self.count += 1;
        self.errors += usize::from(members.iter().any(|m| m.failed()));
        self.latencies.extend(latency);
        for m in members {
            if let Some(tokens) = m.total_tokens {
                self.tokens += u128::from(tokens);
                self.token_samples += 1;
            }
            if let (Some(n), Some(scale), Some(currency)) =
                (m.cost_units, m.cost_scale, &m.cost_currency)
            {
                *self.amounts.entry(currency.clone()).or_default() +=
                    BigDecimal::new(n.into(), i64::from(scale));
                self.cost_samples += 1;
            }
            self.feedback_samples += m.feedback.len();
            self.feedback_sum += m.feedback.iter().sum::<f64>();
        }
    }
    pub(super) fn add_root_bucket(&mut self, bucket: super::activity::RootBucket) -> Result<()> {
        self.count += bucket.run_count;
        self.errors += bucket.errors;
        self.latencies.extend(bucket.latencies_ns);
        self.add_usage(&bucket.usage)
    }

    fn add_usage(&mut self, usage: &Usage) -> Result<()> {
        self.tokens += usage.tokens.parse::<u128>()?;
        self.token_samples += usage.token_samples;
        self.cost_samples += usage.cost_samples;
        for amount in &usage.amounts {
            *self.amounts.entry(amount.currency.clone()).or_default() +=
                BigDecimal::new(amount.units.parse()?, amount.scale);
        }
        Ok(())
    }
    pub(super) fn add_group(
        &mut self,
        failed: bool,
        duration: Option<i64>,
        usage: &Usage,
    ) -> Result<()> {
        self.count += 1;
        self.errors += usize::from(failed);
        self.latencies.extend(duration);
        self.add_usage(usage)
    }

    pub fn finish(mut self) -> Value {
        self.latencies.sort_unstable();
        let quantile = |p: usize| {
            self.latencies
                .len()
                .checked_mul(p)
                .and_then(|v| v.div_ceil(100).checked_sub(1))
                .and_then(|i| self.latencies.get(i))
                .copied()
        };
        let amounts: BTreeMap<_, _> = self
            .amounts
            .into_iter()
            .map(|(currency, n)| (currency, n.normalized().to_plain_string()))
            .collect();
        json!({"count":self.count,"errors":self.errors,"error_rate":{"numerator":self.errors,"denominator":self.count},
            "p50_ns":quantile(50),"p95_ns":quantile(95),"p99_ns":quantile(99),"latency_samples":self.latencies.len(),
            "cost":amounts,"cost_samples":self.cost_samples,"total_tokens":(self.token_samples>0).then(|| self.tokens.to_string()),
            "token_samples":self.token_samples,"feedback_samples":self.feedback_samples,
            "mean_feedback":(self.feedback_samples>0).then(|| self.feedback_sum/self.feedback_samples as f64)})
    }
}

pub(super) fn span(group: &[&Member]) -> (Option<DateTime<Utc>>, Option<i64>) {
    let start = group.iter().filter_map(|m| m.start_time).min();
    if let [m] = group {
        return (start, m.duration_ns);
    }
    let end = group.iter().filter_map(|m| m.end_time).max();
    let duration = start
        .zip(end)
        .filter(|(s, e)| e >= s && group.iter().all(|m| m.end_time.is_some()))
        .and_then(|(s, e)| (e - s).num_nanoseconds());
    (start, duration)
}

type Bins = BTreeMap<(i64, Option<String>), Summary>;

#[derive(Deserialize)]
struct GroupSummary {
    source_ns: String,
    start_time: DateTime<Utc>,
    duration_ns: Option<i64>,
    status: String,
    thread_id: Option<String>,
    user_id: Option<String>,
    #[serde(flatten)]
    usage: Usage,
}

async fn add_groups(
    table: &str,
    g: &Gateway,
    reader: &Reader,
    at: &Release,
    req: &Request,
    bins: &mut Bins,
) -> Result<()> {
    let ctx = g.context(at).await?;
    let lo = req.filter.start.map_or(req.start, |t| t.max(req.start));
    let hi = req.filter.end.map_or(req.end, |t| t.min(req.end));
    let ts = |time| -> Result<_> {
        Ok(lit(ScalarValue::TimestampNanosecond(
            Some(crate::nanos(time)?),
            Some("UTC".into()),
        )))
    };
    let mut frame = ctx.table(table).await?.filter(
        col("start_time")
            .gt_eq(ts(lo)?)
            .and(col("start_time").lt(ts(hi)?)),
    )?;
    if let Some(thread) = &req.thread_id {
        frame = frame.filter(col("thread_id").eq(lit(thread.clone())))?;
    }
    if let Some(status) = &req.filter.status {
        frame = frame.filter(col("status").eq(lit(status.clone())))?;
    }
    let width = i64::from(req.bucket_seconds);
    let hidden = &reader.grants[&req.scope].hidden_users;
    let mut stream = frame.execute_stream().await?;
    while let Some(batch) = stream.try_next().await? {
        for row in rows(&[batch])? {
            let group: GroupSummary = serde_json::from_value(row)?;
            let failed = matches!(group.status.as_str(), "timeout" | "error");
            let dimension = req.dimension.and_then(|dim| match dim {
                Dimension::Status => Some(group.status),
                Dimension::SourceNs => Some(group.source_ns),
                Dimension::ThreadId => group.thread_id,
                Dimension::UserId => group.user_id.filter(|id| !hidden.contains(id)),
            });
            let bucket = group.start_time.timestamp().div_euclid(width) * width;
            let summary = bins.entry((bucket, dimension)).or_default();
            summary.add_group(failed, group.duration_ns, &group.usage)?;
        }
    }
    Ok(())
}

fn bucket_rows(bins: Bins) -> Vec<Value> {
    bins.into_iter().map(|((ts, group), summary)| {
        json!({"bucket_start": DateTime::from_timestamp(ts, 0), "group": group, "stats": summary.finish()})
    }).collect()
}

pub(super) async fn query(
    server: &Server,
    reader: &Reader,
    input: Value,
    drill: bool,
) -> Result<Value> {
    let req: Request = serde_json::from_value(input)?;
    ensure!(
        req.start < req.end && req.bucket_seconds > 0 && drill == req.drill.is_some(),
        "invalid statistics range or drilldown"
    );
    let width = i64::from(req.bucket_seconds);
    let first = req.start.timestamp().div_euclid(width) * width;
    let last = (req.end - chrono::TimeDelta::nanoseconds(1))
        .timestamp()
        .div_euclid(width)
        * width;
    ensure!(
        (last - first) / width < 10_000,
        "more than 10000 time buckets"
    );
    if let Some(d) = &req.drill {
        let t = d.bucket_start.timestamp();
        ensure!(
            d.bucket_start.timestamp_subsec_nanos() == 0
                && (first..=last).contains(&t)
                && t.rem_euclid(width) == 0
                && (req.dimension.is_some() || d.group.is_none()),
            "invalid drill bucket"
        );
    }
    let g = server.project(reader, &req.scope)?;
    let release = g.pin(req.release).await?;
    let mut bins = BTreeMap::<(i64, Option<String>), Summary>::new();
    if req.dimension.is_none() {
        for i in 0..=(last - first) / width {
            bins.insert((first + i * width, None), Summary::default());
        }
    }
    let mut result = json!({"scope":req.scope, "release":release.id, "grain":req.grain,
        "quantile":"exact_nearest_rank", "policy":reader.policy, "currency":"reported per currency",
        "dimension":req.dimension, "bucket_seconds":req.bucket_seconds, "start":req.start, "end":req.end});
    let table = match req.grain {
        Grain::Trace if req.thread_id.is_none() => Some(trajectory_model::TRACE_SUMMARIES),
        Grain::Turn => Some(trajectory_model::TURN_SUMMARIES),
        _ => None,
    };
    if let Some(table) = table.filter(|table| release.tables.contains_key(*table))
        && !drill
        && !req.exhaustive
        && req.feedback_key.is_none()
        && reader.grants[&req.scope].hidden_runs.is_empty()
    {
        add_groups(table, g, reader, &release, &req, &mut bins).await?;
        result["input"] = json!(table);
        result["buckets"] = json!(bucket_rows(bins));
        return Ok(result);
    }
    let window = (req.grain == Grain::Run).then_some((req.start, req.end));
    let mut members = members(
        g,
        reader,
        &req.scope,
        &release,
        Population::Runs {
            thread: req.thread_id.as_deref(),
            window,
        },
        req.exhaustive,
    )
    .await?;
    if let Some(key) = &req.feedback_key {
        feedback(
            g,
            reader,
            &req.scope,
            &release,
            key,
            &mut members,
            req.exhaustive,
        )
        .await?;
    }
    let mut populations: BTreeMap<Vec<&str>, Vec<&Member>> = BTreeMap::new();
    for m in &members {
        let key = match req.grain {
            Grain::Run => vec![m.id.source_ns.as_str(), &m.id.trace_id, &m.id.run_id],
            Grain::Trace => vec![m.id.source_ns.as_str(), &m.id.trace_id],
            Grain::Turn => {
                let Some((thread, source, turn)) = m.turn() else {
                    continue;
                };
                vec![thread, source, turn]
            }
        };
        populations.entry(key).or_default().push(m);
    }
    let mut ids = Vec::new();
    for (identity, group) in populations {
        let (Some(start), latency) = span(&group) else {
            continue;
        };
        let status = if group.len() == 1 {
            group[0].status.as_str()
        } else if group.iter().any(|m| m.failed()) {
            "error"
        } else if group.iter().any(|m| m.end_time.is_none()) {
            "open"
        } else {
            "ok"
        };
        if start < req.start
            || start >= req.end
            || req.filter.start.is_some_and(|lo| start < lo)
            || req.filter.end.is_some_and(|hi| start >= hi)
            || req.filter.status.as_ref().is_some_and(|s| s != status)
        {
            continue;
        }
        let bucket = start.timestamp().div_euclid(width) * width;
        let distinct = |values: BTreeSet<Option<&str>>| {
            if values.len() == 1 {
                values.into_iter().next().flatten().map(str::to_owned)
            } else {
                None
            }
        };
        let dimension = req.dimension.and_then(|dim| match dim {
            Dimension::Status => Some(status.to_owned()),
            Dimension::SourceNs => Some(group[0].id.source_ns.clone()),
            Dimension::ThreadId => distinct(group.iter().map(|m| m.thread_id.as_deref()).collect()),
            Dimension::UserId => distinct(group.iter().map(|m| m.user_id.as_deref()).collect()),
        });
        if let Some(d) = &req.drill {
            let eligible = match d.metric {
                Metric::Count => true,
                Metric::Errors => group.iter().any(|m| m.failed()),
                Metric::Latency => latency.is_some(),
                Metric::Cost => group.iter().any(|m| m.cost_units.is_some()),
                Metric::Tokens => group.iter().any(|m| m.total_tokens.is_some()),
                Metric::Feedback => group.iter().any(|m| !m.feedback.is_empty()),
            };
            if bucket == d.bucket_start.timestamp() && dimension == d.group && eligible {
                ids.push(
                    json!({"id":identity,"runs":group.iter().map(|m| &m.id).collect::<Vec<_>>()}),
                );
            }
        } else {
            bins.entry((bucket, dimension))
                .or_default()
                .add(&group, latency);
        }
    }
    result["input"] = json!(if !req.exhaustive
        && (release.id < 0 || release.tables.contains_key(CONTRIBUTIONS))
    {
        CONTRIBUTIONS
    } else {
        "runs"
    });
    if drill {
        result["ids"] = json!(ids);
    } else {
        result["buckets"] = json!(bucket_rows(bins));
    }
    Ok(result)
}
