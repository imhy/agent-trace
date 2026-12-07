//! Q13 validates a saved filter again at delivery under the reader's current grant.
use super::{stats::RunId, *};
use crate::search::document::{Predicate, Prepared};
use datafusion::prelude::{col, lit};
use futures::TryStreamExt;
use std::collections::BTreeSet;

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Filter {
    #[serde(default)]
    pub run: RunFilter,
    pub document: Option<Value>,
    #[serde(default)]
    pub negate_document: bool,
}
impl Filter {
    pub fn prepare(&self, paths: &BTreeSet<Vec<String>>) -> Result<Option<Prepared>> {
        ensure!(
            self.run.start.zip(self.run.end).is_none_or(|(s, e)| s < e)
                && self.run.status.as_ref().is_none_or(|s| !s.is_empty()),
            "invalid run filter"
        );
        ensure!(
            self.document.is_some() || !self.negate_document,
            "missing document predicate"
        );
        self.document
            .as_ref()
            .map(|v| serde_json::from_value::<Predicate>(v.clone())?.prepare(paths))
            .transpose()
    }
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    filter: Filter,
    facet_path: Option<Vec<String>>,
}

pub(super) struct Hit {
    pub id: RunId,
    pub status: String,
    values: BTreeSet<String>,
}

pub(super) async fn matches(
    s: &Server,
    r: &Reader,
    scope: &str,
    release: &Release,
    filter: &Filter,
    facet: Option<&[String]>,
    exhaustive: bool,
) -> Result<Vec<Hit>> {
    let path_grant = &r.grants[scope].paths;
    let compiled = filter.prepare(path_grant)?;
    if let Some(path) = facet {
        ensure!(path_grant.contains(path), "facet path access denied");
    }
    let g = s.project(r, scope)?;
    let ctx = g.context(release).await?;
    let mut df = ctx.table("runs").await?;
    let hidden = &r.grants[scope].hidden_runs;
    if !hidden.is_empty() {
        df = df.filter(col("run_id").in_list(hidden.iter().cloned().map(lit).collect(), true))?;
    }
    if let Some(status) = &filter.run.status {
        df = df.filter(col("status").eq(lit(status.clone())))?;
    }
    for (instant, start) in [(filter.run.start, true), (filter.run.end, false)] {
        if let Some(t) = instant {
            let ts = lit(ScalarValue::TimestampNanosecond(
                Some(crate::nanos(t)?),
                Some("UTC".into()),
            ));
            df = df.filter(if start {
                col("start_time").gt_eq(ts)
            } else {
                col("start_time").lt(ts)
            })?;
        }
    }
    let candidates = if !exhaustive && filter.document.is_some() {
        let result = super::documents::query(
            s,
            r,
            json!({"scope":scope,"release":release.id,"predicate":filter.document,
            "negate":filter.negate_document}),
        )
        .await?;
        Some(serde_json::from_value::<BTreeSet<RunId>>(
            result["ids"].clone(),
        )?)
    } else {
        None
    };
    let mut fields = vec!["source_ns", "trace_id", "run_id", "status"];
    if (facet.is_some() || compiled.is_some() && candidates.is_none())
        && df.schema().as_arrow().field_with_name("document").is_ok()
    {
        fields.push("document");
    }
    let mut stream = df.select_columns(&fields)?.execute_stream().await?;
    let mut hits = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        for row in rows(&[batch])? {
            let id: RunId = serde_json::from_value(row.clone())?;
            let doc = row["document"].as_str();
            if let Some(keys) = &candidates {
                if !keys.contains(&id) {
                    continue;
                }
            } else if let Some(test) = &compiled
                && test.evaluate(doc).0 != Some(!filter.negate_document)
            {
                continue;
            }
            let values = facet
                .map(|path| crate::search::document::strings_at(doc, path))
                .unwrap_or_default();
            hits.push(Hit {
                id,
                status: string(&row, "status")?.to_owned(),
                values,
            });
        }
    }
    hits.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(hits)
}

pub(super) async fn query(s: &Server, r: &Reader, v: &Value, op: &str) -> Result<Value> {
    let scope = string(v, "scope")?;
    let g = s.project(r, scope)?;
    let paths = &r.grants[scope].paths;
    if op == "discover-fields" {
        return Ok(json!({"scope":scope,"run":["status","start","end"],"document_paths":paths}));
    }
    let version = v
        .get("version")
        .map(|v| v.as_i64().context("invalid definition version"))
        .transpose()?;
    if matches!(op, "validate-filter" | "save-view") {
        let spec: Spec = serde_json::from_value(v["spec"].clone())?;
        spec.filter.prepare(paths)?;
        if let Some(path) = &spec.facet_path {
            ensure!(
                !path.is_empty() && paths.contains(path),
                "facet path access denied"
            );
        }
        let mut out = json!({"scope":scope,"valid":true,"spec":spec});
        if op == "save-view" {
            ensure!(r.grants[scope].manage, "view management denied");
            let name = string(v, "name")?;
            let cut = v["release"]
                .as_i64()
                .context("save requires a sealed release")?;
            g.pin(Some(cut)).await?;
            let version = version.context("missing definition version")?;
            super::definitions::save(g, "view", name, version, cut, serde_json::to_value(&spec)?)
                .await?;
            out["release"] = json!(cut);
            out["name"] = json!(name);
            out["version"] = json!(version);
        }
        return Ok(out);
    }
    let name = string(v, "name")?;
    let (version, cut, spec) = super::definitions::load(g, "view", name, version).await?;
    ensure!(
        v.get("release").is_none_or(|v| v.as_i64() == Some(cut)),
        "view pins its saved release"
    );
    let release = g.pin(Some(cut)).await?;
    let spec: Spec = serde_json::from_value(spec)?;
    let facet = spec.facet_path.as_deref();
    if matches!(op, "facet-counts" | "facet-drilldown" | "facet-suggestions") {
        ensure!(facet.is_some(), "view has no facet");
    }
    let hits = matches(
        s,
        r,
        scope,
        &release,
        &spec.filter,
        facet,
        v["exhaustive"] == true,
    )
    .await?;
    let mut result = json!({"scope":scope,"name":name,"version":version,"release":cut});
    if matches!(op, "facet-counts" | "facet-suggestions") {
        let mut counts = BTreeMap::<String, usize>::new();
        let prefix = v["prefix"].as_str().unwrap_or("");
        for hit in hits {
            for value in hit.values {
                if value.starts_with(prefix) {
                    *counts.entry(value).or_default() += 1;
                }
            }
        }
        result["values"] = json!(
            counts
                .into_iter()
                .map(|(value, count)| json!({"value":value,"count":count}))
                .collect::<Vec<_>>()
        );
    } else {
        let mut rows = Vec::new();
        let value = (op == "facet-drilldown")
            .then(|| string(v, "value"))
            .transpose()?;
        for hit in hits {
            if value.is_some_and(|v| !hit.values.contains(v)) {
                continue;
            }
            let link = lookup::link(
                s,
                scope,
                cut,
                &hit.id.source_ns,
                &hit.id.trace_id,
                &hit.id.run_id,
            )?;
            rows.push(json!({"source_ns":hit.id.source_ns,"trace_id":hit.id.trace_id,"run_id":hit.id.run_id,"status":hit.status,"project_link":link}));
        }
        result["rows"] = json!(rows);
    }
    Ok(result)
}
