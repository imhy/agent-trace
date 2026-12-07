//! Versioned rules consume published cuts. Each committed execution pins its immutable Lance results.
mod delivery;
mod exports;
use super::{stats::RunId, views, *};
use futures::TryStreamExt;
use lance::dataset::builder::DatasetBuilder;
use std::{collections::BTreeSet, time::Duration};
use trajectory_catalog::TableVersion;

const RULE: &str = "rule";
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Evaluator {
    Status { scores: BTreeMap<String, f64> },
    Deferred,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    filter: views::Filter,
    count_above: usize,
    feedback_key: String,
    evaluator: Evaluator,
    queue: bool,
    notify: bool,
}
#[derive(Serialize, Deserialize)]
struct Definition {
    runner: String,
    rule: Rule,
}

fn digest(value: &impl Serialize) -> Result<String> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(value)?)))
}
async fn output(g: &Gateway, table: TableVersion) -> Result<Vec<Value>> {
    let dataset = DatasetBuilder::from_uri(&table.uri)
        .with_version(table.version)
        .with_storage_options(g.storage.options())
        .load()
        .await?;
    let mut stream = dataset.scan().try_into_stream().await?;
    let mut out = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        out.extend(rows(&[batch])?);
    }
    Ok(out)
}

pub(super) fn start(server: &Server) {
    for (scope, g) in server.projects.iter() {
        let (s, scope, g) = (server.clone(), scope.clone(), g.clone());
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(3));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                timer.tick().await;
                let pending:Result<Vec<(String,i64,i64)>,_>=sqlx::query_as(
                    "WITH rules AS (
                        SELECT name,version,release_id,lead(release_id) OVER (PARTITION BY name ORDER BY version) AS next_cut
                        FROM investigation_definition WHERE kind='rule')
                     SELECT d.name,d.version,r.id FROM rules d
                     JOIN LATERAL (SELECT id FROM release WHERE id>=d.release_id AND (d.next_cut IS NULL OR id<d.next_cut)
                                   ORDER BY id DESC LIMIT 1) r ON true
                     WHERE NOT EXISTS (SELECT 1 FROM monitor_run m WHERE m.rule_name=d.name AND m.rule_version=d.version AND m.release_id=r.id)
                     ORDER BY d.name,d.version").fetch_all(&g.catalog.0).await;
                match pending {
                    Ok(rules) => {
                        for (name, version, target) in rules {
                            if let Err(e) = sync(&s, &g, &scope, &name, version, target, 16).await {
                                eprintln!("monitor reconciliation {scope} {name} v{version}: {e}");
                            }
                        }
                    }
                    Err(e) => eprintln!("monitor catalog {scope}: {e}"),
                }
            }
        });
    }
}

async fn sync(
    s: &Server,
    g: &Gateway,
    scope: &str,
    name: &str,
    version: i64,
    target: i64,
    limit: i64,
) -> Result<()> {
    let (_, base, spec) = definitions::load(g, RULE, name, Some(version)).await?;
    ensure!(target >= base, "release precedes rule");
    let spec_hash = digest(&spec)?;
    let Definition { runner, rule } = serde_json::from_value(spec)?;
    let cuts:Vec<i64>=sqlx::query_scalar("SELECT id FROM release WHERE id BETWEEN $3 AND $4
        AND id>COALESCE((SELECT MAX(release_id) FROM monitor_run WHERE rule_name=$1 AND rule_version=$2),0)
        ORDER BY id LIMIT $5").bind(name).bind(version).bind(base).bind(target).bind(limit).fetch_all(&g.catalog.0).await?;
    for cut in cuts {
        let owner = Reader::for_principal(runner.clone())?;
        ensure!(
            owner.grants.get(scope).is_some_and(|grant| grant.manage),
            "rule execution grant revoked"
        );
        let release = g.pin(Some(cut)).await?;
        let prior:Option<(String,bool,Value)>=sqlx::query_as("SELECT execution_key,firing,output_table FROM monitor_run
            WHERE rule_name=$1 AND rule_version=$2 AND release_id<$3 ORDER BY release_id DESC LIMIT 1")
            .bind(name).bind(version).bind(cut).fetch_optional(&g.catalog.0).await?;
        let eligible =
            views::matches(s, &owner, scope, &release, &rule.filter, None, false).await?;
        let firing = eligible.len() > rule.count_above;
        let was_firing = prior.as_ref().is_some_and(|(_, active, _)| *active);
        let transition = match (was_firing, firing) {
            (false, true) => "firing",
            (true, false) => "recovery",
            (true, true) => "active",
            (false, false) => "quiet",
        };
        let grant_digest = digest(&owner.grants[scope])?;
        let execution = digest(&(scope, name, version, cut, &spec_hash, &grant_digest))?;
        let previous_subjects: BTreeSet<RunId> = if rule.queue && firing && was_firing {
            output(
                g,
                serde_json::from_value(prior.as_ref().unwrap().2.clone())?,
            )
            .await?
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<_, _>>()?
        } else {
            BTreeSet::new()
        };
        let mut evaluations = Vec::new();
        let mut actions = Vec::new();
        for hit in eligible {
            let evaluation = digest(&(&execution, &hit.id, &rule.feedback_key))?;
            let mut row = serde_json::to_value(&hit.id)?;
            row["evaluation_key"] = json!(evaluation);
            row["feedback_key"] = json!(rule.feedback_key);
            match &rule.evaluator {
                Evaluator::Status { scores } => match scores.get(&hit.status) {
                    Some(score) => {
                        row["outcome"] = json!("scored");
                        row["score"] = json!(score);
                    }
                    None => {
                        row["outcome"] = json!("failed");
                        row["error"] = json!("status has no evaluator mapping");
                    }
                },
                Evaluator::Deferred => row["outcome"] = json!("pending"),
            }
            if rule.queue && firing && !previous_subjects.contains(&hit.id) {
                actions.push((
                    digest(&(&evaluation, "review"))?,
                    "review",
                    Some(serde_json::to_value(hit.id)?),
                ));
            }
            evaluations.push(row);
        }
        if rule.notify && matches!(transition, "firing" | "recovery") {
            actions.push((digest(&(&execution, "notify", transition))?, "notify", None));
        }
        // Publish the result pin, predecessor and all effects together. The unique cut
        // arbitrates retrying workers, including a retry after a lost commit response.
        let mut tx = g.catalog.0.begin().await?;
        let definition_lock = serde_json::to_string(&(g.catalog.1.name(), RULE, name))?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(definition_lock)
            .execute(&mut *tx)
            .await?;
        let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM monitor_run WHERE rule_name=$1 AND rule_version=$2 AND release_id=$3)")
            .bind(name).bind(version).bind(cut).fetch_one(&mut *tx).await?;
        if exists {
            tx.commit().await?;
            continue;
        }
        let retired: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM investigation_definition WHERE kind='rule' AND name=$1 AND version>$2 AND release_id<=$3)")
            .bind(name).bind(version).bind(cut).fetch_one(&mut *tx).await?;
        ensure!(!retired, "rule version superseded at this release");
        exports::append(g, &mut tx, &execution, cut, &evaluations).await?;
        let table =
            trajectory_writer::monitor::stage(&g.storage, &g.catalog.1, evaluations).await?;
        ensure!(
            Reader::for_principal(runner.clone())?.policy == owner.policy,
            "rule grant changed during evaluation"
        );
        let inserted=sqlx::query("INSERT INTO monitor_run (rule_name,rule_version,release_id,execution_key,previous_key,runner_policy,firing,transition,output_table)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT (rule_name,rule_version,release_id) DO NOTHING")
            .bind(name).bind(version).bind(cut).bind(&execution).bind(prior.as_ref().map(|p|&p.0)).bind(&grant_digest)
            .bind(firing).bind(transition).bind(serde_json::to_value(table)?).execute(&mut *tx).await?.rows_affected();
        if inserted == 1 {
            for (key, action, subject) in actions {
                sqlx::query("INSERT INTO monitor_outbox(action_key,execution_key,action,subject) VALUES ($1,$2,$3,$4)")
                    .bind(key).bind(&execution).bind(action).bind(subject).execute(&mut *tx).await?;
            }
        }
        tx.commit().await?;
    }
    Ok(())
}

pub(super) async fn query(s: &Server, r: &Reader, v: &Value, op: &str) -> Result<Value> {
    let scope = string(v, "scope")?;
    let g = s.project(r, scope)?;
    let cut = v["release"]
        .as_i64()
        .filter(|n| *n > 0)
        .context("expected an explicit sealed release")?;
    let release = g.pin(Some(cut)).await?;
    if op == "monitor-exports-for-run" {
        return exports::for_run(g, r, scope, release.id, v).await;
    }
    let name = string(v, "name")?;
    let version = v["version"].as_i64().context("missing rule version")?;
    if op == "save-rule" {
        ensure!(r.grants[scope].manage, "rule management denied");
        let rule: Rule = serde_json::from_value(v["spec"].clone())?;
        rule.filter.prepare(&r.grants[scope].paths)?;
        ensure!(!rule.feedback_key.is_empty(), "missing feedback key");
        let spec = Definition {
            runner: r.principal.clone(),
            rule,
        };
        definitions::save(g, RULE, name, version, cut, serde_json::to_value(spec)?).await?;
        return Ok(json!({"name":name,"version":version,"release":cut}));
    }
    if op == "monitor-sync" {
        ensure!(r.grants[scope].manage, "rule management denied");
        sync(s, g, scope, name, version, cut, i64::MAX).await?;
    }
    delivery::query(s, r, g, &release, v, op).await
}
