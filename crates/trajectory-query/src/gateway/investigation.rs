mod activity;
mod adjacency;
mod analytics_page;
mod causes;
mod core;
mod definitions;
mod documents;
mod experiments;
mod failure_index;
mod feedback;
mod grouping;
mod links;
mod lookup;
mod monitor;
mod operators;
mod replay;
mod stats;
mod threads;
mod viewer;
mod views;
mod witness;
use super::{Gateway, run_search::RunFilter};
use crate::{handles, rows, search};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use datafusion::common::ScalarValue;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};
use trajectory_catalog::{Catalog, Release};
use trajectory_model::{
    Scope,
    policy::{self, Grants},
};
use trajectory_trace::ordering::RunOrder;

#[derive(Clone)]
pub(super) struct Server {
    projects: Arc<BTreeMap<String, Gateway>>,
    key: String,
    cache: Arc<Mutex<CostCache>>,
    recordings: Arc<Mutex<replay::Recordings>>,
}

struct CostCache {
    entries: VecDeque<(String, Value)>,
    capacity: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
}

#[derive(Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
struct List {
    #[serde(default)]
    cuts: BTreeMap<String, i64>,
    #[serde(default = "page_size")]
    size: usize,
    physical: Option<bool>,
    order: Option<RunOrder>,
    cursor: Option<String>,
    filter: Option<RunFilter>,
}

fn page_size() -> usize {
    32
}

#[derive(Serialize, Deserialize)]
struct Continuation {
    cuts: BTreeMap<String, i64>,
    policy: String,
    after: String,
    #[serde(default)]
    filter: RunFilter,
    #[serde(default)]
    order: RunOrder,
    #[serde(default = "order_version")]
    order_version: u32,
}
fn order_version() -> u32 {
    1
}
#[derive(Clone)]
struct Reader {
    principal: String,
    grants: Grants,
    policy: String,
}
impl Reader {
    fn new(headers: &HeaderMap) -> Result<Self> {
        let token = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .context("missing bearer token")?;
        ensure!(!token.is_empty(), "empty bearer token");
        Self::for_principal(hex::encode(Sha256::digest(token)))
    }
    fn for_principal(principal: String) -> Result<Self> {
        let grants = policy::grants_for_principal(&principal)?;
        let policy = hex::encode(Sha256::digest(serde_json::to_vec(&(&principal, &grants))?));
        Ok(Self {
            principal,
            grants,
            policy,
        })
    }
    fn visible(&self, scope: &str, id: &Value) -> bool {
        id.as_str().is_some_and(|id| {
            self.grants
                .get(scope)
                .is_some_and(|grant| !grant.hidden_runs.contains(id))
        })
    }
}
async fn pinned_rows(
    g: &Gateway,
    release: &Release,
    sql: &str,
    params: Vec<ScalarValue>,
) -> Result<Vec<Value>> {
    let df = g.context(release).await?.sql(sql).await?;
    let df = if params.is_empty() {
        df
    } else {
        df.with_param_values(params)?
    };
    rows(&df.collect().await?)
}
impl Server {
    pub(super) async fn from_env(
        primary: Gateway,
    ) -> Result<Option<(tokio::net::TcpListener, Router)>> {
        let Some(address) = std::env::var_os("TRAJECTORY_HTTP_ADDR") else {
            return Ok(None);
        };
        let mut projects = BTreeMap::new();
        let key = primary.secret.clone();
        projects.insert(primary.catalog.1.name(), primary.clone());
        if let Some(path) = std::env::var_os("TRAJECTORY_PROJECTS_FILE") {
            let mappings: BTreeMap<String, String> = serde_json::from_slice(&std::fs::read(path)?)?;
            for (name, url) in mappings {
                ensure!(!projects.contains_key(&name), "duplicate project binding");
                let catalog = Catalog::connect_scoped(&url, Scope::parse(&name)?).await?;
                projects.insert(
                    name,
                    Gateway {
                        session: Default::default(),
                        arena: Default::default(),
                        secret: catalog.signing_key().await?,
                        catalog,
                        pinned: Default::default(),
                        point_contexts: Default::default(),
                        ..primary.clone()
                    },
                );
            }
        }
        let capacity = trajectory_model::setting("TRAJECTORY_COST_CACHE_SIZE", "256").parse()?;
        ensure!(capacity > 0, "empty cost cache");
        let s = Self {
            key,
            projects: Arc::new(projects),
            recordings: Default::default(),
            cache: Arc::new(Mutex::new(CostCache {
                entries: VecDeque::new(),
                capacity,
                hits: 0,
                misses: 0,
                evictions: 0,
            })),
        };
        monitor::start(&s);
        let router = Router::new()
            .merge(viewer::routes())
            .route("/mcp", post(replay::mcp))
            .route("/v1/run-links/{handle}", axum::routing::get(lookup::reopen))
            .route("/v1/investigate/{operation}", post(dispatch))
            .with_state(s);
        Ok(Some((
            tokio::net::TcpListener::bind(address.to_str().context("invalid HTTP address")?)
                .await?,
            router,
        )))
    }

    fn project(&self, r: &Reader, scope: &str) -> Result<&Gateway> {
        ensure!(r.grants.contains_key(scope), "access denied");
        self.projects.get(scope).context("unknown project")
    }

    async fn list(&self, r: &Reader, req: List) -> Result<Value> {
        ensure!((1..=256).contains(&req.size), "page size must be 1..256");
        let mut cuts = req.cuts;
        let mut filter = req.filter;
        let mut order = req.order;
        let mut low = String::new();
        if let Some(token) = req.cursor {
            let c: Continuation = handles::open(&self.key, "run-list-v1", &token)?;
            ensure!(c.policy == r.policy, "cursor policy changed");
            ensure!(
                c.order_version == order_version(),
                "unsupported cursor order"
            );
            ensure!(
                filter.as_ref().is_none_or(|f| *f == c.filter),
                "cursor filter changed"
            );
            ensure!(
                order.is_none_or(|order| order == c.order),
                "cursor order changed"
            );
            order = Some(c.order);
            filter = Some(c.filter);
            ensure!(cuts.is_empty() || cuts == c.cuts, "cursor cuts changed");
            cuts = c.cuts;
            low = c.after + "\0";
        }
        let filter = filter.unwrap_or_default();
        let order = order.unwrap_or_default();
        ensure!(
            !matches!((filter.start, filter.end), (Some(a), Some(b)) if a >= b),
            "empty time range"
        );
        if cuts.is_empty() {
            for name in r.grants.keys().filter(|n| self.projects.contains_key(*n)) {
                let g = self.project(r, name)?;
                cuts.insert(name.clone(), g.catalog.release(None).await?.id);
            }
        }
        for (scope, id) in &mut cuts {
            if *id == 0 {
                *id = self.project(r, scope)?.pin(Some(0)).await?.id;
            }
        }
        let physical = operators::enabled(req.physical);
        let (mut result, plan) = if physical {
            operators::topk(self, r, &cuts, &low, &filter, order, req.size + 1).await?
        } else {
            (BTreeMap::new(), String::new())
        };
        if !physical {
            for (scope, id) in &cuts {
                let g = self.project(r, scope)?;
                let page = operators::ordered(
                    g,
                    r,
                    *id,
                    &low,
                    &filter,
                    order,
                    req.size + 1,
                    req.physical == Some(false),
                )
                .await?;
                result.extend(page);
            }
        }
        let more = result.len() > req.size;
        let page: Vec<_> = result.into_iter().take(req.size).collect();
        let next = if more {
            Some(handles::sign(
                &self.key,
                "run-list-v1",
                &Continuation {
                    cuts: cuts.clone(),
                    policy: r.policy.clone(),
                    after: page.last().unwrap().0.clone(),
                    filter,
                    order,
                    order_version: order_version(),
                },
            )?)
        } else {
            None
        };
        Ok(
            json!({"cuts":cuts,"rows":page.into_iter().map(|(_,v)|v).collect::<Vec<_>>(),"next_cursor":next,"physical_plan":plan}),
        )
    }

    async fn search(&self, r: &Reader, v: &Value) -> Result<Value> {
        let scope = string(v, "scope")?;
        let g = self.project(r, scope)?;
        let path: Vec<String> = serde_json::from_value(v["path"].clone())?;
        ensure!(
            !path.is_empty() && r.grants[scope].paths.contains(&path),
            "field access denied"
        );
        let release = cut(g, v).await?;
        let mut ids = Vec::new();
        let mut counters = search::Counters::default();
        let mut io = lance_index::scalar::trigram_json::Io::default();
        let mut plan = None;
        let mut coverage = None;
        if release.id < 0 || release.tables.contains_key(trajectory_model::LATENCY) {
            let literal = string(v, "literal")?;
            let records = if trajectory_model::setting("TRAJECTORY_LEXICAL_SIDECAR", "off") == "on"
                && v["index"] != "residual"
                && v["exhaustive"] != true
                && v["validity"] != true
                && release.id >= 0
                && let Some(table) = release.tables.get("runs")
            {
                use lance::dataset::builder::DatasetBuilder;
                use lance::index::DatasetIndexExt;
                use lance_index::scalar::trigram_json::TrigramQuery;
                let ds = DatasetBuilder::from_uri(&table.uri)
                    .with_version(table.version)
                    .with_storage_options(g.storage.options())
                    .load()
                    .await?;
                let grant = trajectory_model::setting("TRAJECTORY_SIDECAR_GRANT", "16777216")
                    .parse::<u64>()?;
                let budget = v["byte_grant"].as_u64().unwrap_or(grant).min(grant);
                let gap = v["range_gap"].as_u64().unwrap_or(262144);
                let query = TrigramQuery::new(path.clone(), literal.to_string(), budget, gap);
                let mut scan = ds.scan();
                scan.project(&["source_ns", "trace_id", "run_id", "document"])?
                    .filter_expr(query.filter("document"));
                let batches = scan.try_into_batch().await?;
                io = query.metrics().await;
                if v["explain"] == true {
                    // Give the independently executed diagnostic plan its own byte grant.
                    let audit = TrigramQuery::new(path.clone(), literal.to_string(), budget, gap);
                    scan.filter_expr(audit.filter("document"));
                    plan = Some(scan.analyze_plan().await?);
                    if ds
                        .load_indices()
                        .await?
                        .iter()
                        .any(|i| i.name == "document_trigram_json")
                    {
                        coverage = Some(serde_json::from_str::<Value>(
                            &ds.index_statistics("document_trigram_json").await?,
                        )?);
                    }
                }
                let mut found = rows(&[batches])?;
                found.sort_by(|a, b| {
                    ["run_id", "source_ns", "trace_id"]
                        .into_iter()
                        .map(|k| a[k].as_str())
                        .cmp(
                            ["run_id", "source_ns", "trace_id"]
                                .into_iter()
                                .map(|k| b[k].as_str()),
                        )
                });
                found
            } else {
                pinned_rows(g, &release,
                    "SELECT source_ns,trace_id,run_id,document FROM runs WHERE document IS NOT NULL ORDER BY run_id,source_ns,trace_id", vec![]).await?
            };
            for row in records {
                if r.visible(scope, &row["run_id"])
                    && search::evaluate(
                        row["document"]
                            .as_str()
                            .context("missing document")?
                            .as_bytes(),
                        &path,
                        literal,
                        v["exhaustive"] == true,
                        v["validity"] == true,
                        &mut counters,
                    )
                    .hit
                {
                    ids.push(json!({"scope":scope,"source_ns":row["source_ns"],"trace_id":row["trace_id"],"run_id":row["run_id"]}));
                }
            }
        }
        Ok(
            json!({"release":release.id,"ids":ids,"counters":counters,"sidecar_used":io.segments_used>0,"sidecar_io":io,"index_plan":plan,"index_coverage":coverage}),
        )
    }

    async fn payload(&self, r: &Reader, v: &Value, manage: bool) -> Result<Value> {
        use base64::Engine;
        let scope = string(v, "scope")?;
        let g = self.project(r, scope)?;
        let store =
            trajectory_journal::payload::Payloads::new(g.catalog.clone(), &g.storage).await?;
        if manage {
            ensure!(r.grants[scope].manage, "payload administration denied");
            if v["action"] == "dependencies" {
                return lookup::payload_dependencies(self, r, scope, &store, v).await;
            }
            if v["action"] == "inventory" {
                return store
                    .inventory(string(v, "subject")?, string(v, "policy")?)
                    .await;
            }
            store
                .maintain(
                    string(v, "subject")?,
                    string(v, "policy")?,
                    string(v, "action")?,
                )
                .await?;
            return Ok(json!({"ok":true}));
        }
        ensure!(r.visible(scope, &v["run_id"]), "run access denied");
        let release = cut(g, v).await?;
        let params = ["source_ns", "trace_id", "run_id"]
            .into_iter()
            .map(|name| Ok(ScalarValue::Utf8(Some(string(v, name)?.into()))))
            .collect::<Result<Vec<_>>>()?;
        let records = pinned_rows(
            g,
            &release,
            "SELECT payload_ref FROM runs WHERE source_ns=$1 AND trace_id=$2 AND run_id=$3",
            params,
        )
        .await?;
        let reference = records
            .first()
            .and_then(|row| row["payload_ref"].as_str())
            .context("no bound payload")?;
        let (body, meter) = store.read(reference).await?;
        Ok(
            json!({"release":release.id,"reference":reference,"body":base64::engine::general_purpose::STANDARD.encode(body),"io":meter}),
        )
    }
    async fn cost(&self, r: &Reader, v: &Value) -> Result<Value> {
        let scope = string(v, "scope")?;
        let g = self.project(r, scope)?;
        ensure!(r.visible(scope, &v["run_id"]), "run access denied");
        let release = cut(g, v).await?;
        let id = [
            string(v, "trace_id")?,
            string(v, "source_ns")?,
            string(v, "run_id")?,
        ];
        let key = serde_json::to_string(&(scope, release.id, id, &r.policy))?;
        {
            let mut cache = self.cache.lock().unwrap();
            if let Some(i) = cache.entries.iter().position(|(k, _)| k == &key) {
                let item = cache.entries.remove(i).unwrap();
                let value = item.1.clone();
                cache.entries.push_back(item);
                cache.hits += 1;
                return Ok(
                    json!({"release":release.id,"cost":value,"hit":true,"hits":cache.hits,"misses":cache.misses,"evictions":cache.evictions}),
                );
            }
            cache.misses += 1;
        }
        let mut found = if release.id < 0 || release.tables.contains_key(trajectory_model::LATENCY)
        {
            pinned_rows(g,&release,"SELECT cost_units,cost_scale,cost_currency FROM runs WHERE trace_id=$1 AND source_ns=$2 AND run_id=$3",id.into_iter().map(|v|ScalarValue::Utf8(Some(v.into()))).collect()).await?
        } else {
            vec![]
        };
        let cost = found.pop().unwrap_or(Value::Null);
        let mut cache = self.cache.lock().unwrap();
        cache.entries.retain(|(k, _)| k != &key);
        if cache.entries.len() == cache.capacity {
            cache.entries.pop_front();
            cache.evictions += 1;
        }
        cache.entries.push_back((key, cost.clone()));
        Ok(
            json!({"release":release.id,"cost":cost,"hit":false,"hits":cache.hits,"misses":cache.misses,"evictions":cache.evictions}),
        )
    }
}

fn string<'a>(v: &'a Value, name: &str) -> Result<&'a str> {
    v[name]
        .as_str()
        .with_context(|| format!("expected string {name}"))
}
async fn cut(g: &Gateway, v: &Value) -> Result<Release> {
    let id: Option<i64> = serde_json::from_value(v["release"].clone())?;
    g.pin(id).await
}
async fn dispatch(
    State(s): State<Server>,
    axum::extract::Path(op): axum::extract::Path<String>,
    headers: HeaderMap,
    Json(v): Json<Value>,
) -> Response {
    let Ok(r) = Reader::new(&headers) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let result = async {
        match op.as_str() {
            "capabilities" => {
                let scope = string(&v, "scope")?;
                s.project(&r, scope)?;
                Ok(
                    json!({"scope":scope, "external_sharing":false, "ai_search":false,
                    "mcp_investigation":false, "mcp_tool_replay":true}),
                )
            }
            "trace-neighbors" => adjacency::query(&s, &r, v).await,
            "trace-members" | "trace-roots" => {
                lookup::trace_members(&s, &r, &v, op == "trace-roots").await
            }
            "get-run" | "get-runs" | "attachment" => lookup::query(&s, &r, &v, &op).await,
            "list" => s.list(&r, serde_json::from_value(v)?).await,
            "replay-session" => replay::open(&s, &r, &v).await,
            "replay-response" => replay::response(&s, &r, &v).await,
            "latest-traces" => core::hot(&s, &r, &v).await,
            "status" => core::status(&s, &r, &v).await,
            "groups" => grouping::query(&s, &r, &v).await,
            "witness" => witness::query(&s, &r, &v).await,
            "query-feedback" => feedback::query(&s, &r, v).await,
            "compare-experiments" | "export-experiments" => {
                experiments::query(&s, &r, v, op == "export-experiments").await
            }
            "group-stats" | "stats-drilldown" => {
                stats::query(&s, &r, v, op == "stats-drilldown").await
            }
            "query-threads" | "thread-stats" | "thread-turns" | "thread-messages" => {
                threads::query(&s, &r, v, &op).await
            }
            "user-activity" => activity::query(&s, &r, v).await,
            "validate-filter" | "save-view" | "open-view" | "facet-counts" | "facet-drilldown"
            | "facet-suggestions" | "discover-fields" => views::query(&s, &r, &v, &op).await,
            "save-rule"
            | "monitor-sync"
            | "monitor-panel"
            | "monitor-export"
            | "monitor-exports-for-run"
            | "monitor-review"
            | "monitor-outbox"
            | "monitor-delivery"
            | "monitor-feedback" => monitor::query(&s, &r, &v, &op).await,
            "filter-documents" => documents::query(&s, &r, v).await,
            "search" => s.search(&r, &v).await,
            "cost" => s.cost(&r, &v).await,
            "payload" => s.payload(&r, &v, false).await,
            "payload-admin" => s.payload(&r, &v, true).await,
            _ => anyhow::bail!("unknown operation"),
        }
    }
    .await;
    match result {
        Ok(value) => Json(value).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":e.to_string()})),
        )
            .into_response(),
    }
}
