use super::*;

pub(super) async fn query(
    s: &Server,
    r: &Reader,
    g: &Gateway,
    release: &Release,
    v: &Value,
    op: &str,
) -> Result<Value> {
    let scope = string(v, "scope")?;
    let name = string(v, "name")?;
    let version = v["version"].as_i64().context("missing version")?;
    let (execution,previous,transition,runner_policy,firing,pin):(String,Option<String>,String,String,bool,Value)=sqlx::query_as(
        "SELECT execution_key,previous_key,transition,runner_policy,firing,output_table FROM monitor_run WHERE rule_name=$1 AND rule_version=$2 AND release_id=$3")
        .bind(name).bind(version).bind(release.id).fetch_optional(&g.catalog.0).await?.context("evaluation pending")?;
    let (_, _, definition) = definitions::load(g, RULE, name, Some(version)).await?;
    let spec: Definition = serde_json::from_value(definition)?;
    let permitted: BTreeSet<_> =
        views::matches(s, r, scope, release, &spec.rule.filter, None, false)
            .await?
            .into_iter()
            .map(|hit| hit.id)
            .collect();
    let mut records = output(g, serde_json::from_value(pin)?).await?;
    let total = records.len();
    records.retain(|row| {
        serde_json::from_value::<RunId>(row.clone()).is_ok_and(|id| permitted.contains(&id))
    });
    records.sort_by(|a, b| {
        ["source_ns", "trace_id", "run_id"]
            .map(|f| a[f].as_str())
            .cmp(&["source_ns", "trace_id", "run_id"].map(|f| b[f].as_str()))
    });
    let same_grant = digest(&r.grants[scope])? == runner_policy;
    let previous_grant_matches = if let Some(ref key) = previous {
        sqlx::query_scalar::<_, bool>(
            "SELECT runner_policy=$2 FROM monitor_run WHERE execution_key=$1",
        )
        .bind(key)
        .bind(&runner_policy)
        .fetch_one(&g.catalog.0)
        .await?
    } else {
        true
    };
    let unchanged = records.len() == total && same_grant && previous_grant_matches;
    let mut result = json!({"scope":scope,"name":name,"version":version,"release":release.id,"execution_key":execution,"previous_execution":previous.filter(|_| unchanged),
        "transition":if unchanged {&transition} else {"suppressed"},"matched":records.len()});
    if op == "monitor-export" {
        let rows = records
            .iter()
            .map(|r| serde_json::from_value::<RunId>(r.clone()))
            .collect::<Result<Vec<_>, _>>()?;
        result["sha256"] = json!(digest(&(&execution, &rows))?);
        result["rows"] = json!(rows);
        return Ok(result);
    }
    if op == "monitor-feedback" {
        ensure!(r.grants[scope].manage, "feedback write denied");
        let key = string(v, "evaluation_key")?;
        let mut row = records
            .iter()
            .find(|rec| rec["evaluation_key"] == key)
            .context("unknown visible evaluation")?
            .clone();
        ensure!(row["outcome"] == "pending", "evaluator already completed");
        let score = v.get("score").and_then(Value::as_f64);
        let error = v.get("error").and_then(Value::as_str);
        ensure!(
            (score.is_some() ^ error.is_some()) && error != Some(""),
            "expected score or evaluator error"
        );
        row["outcome"] = json!(if score.is_some() { "scored" } else { "failed" });
        row["score"] = json!(score);
        row["error"] = json!(error);
        let hash = digest(&row)?;
        let mut tx = g.catalog.0.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(key)
            .execute(&mut *tx)
            .await?;
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT outcome_digest FROM monitor_completion WHERE evaluation_key=$1",
        )
        .bind(key)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(previous) = existing {
            ensure!(previous == hash, "conflicting evaluator completion");
        } else {
            let pin =
                trajectory_writer::monitor::stage(&g.storage, &g.catalog.1, vec![row]).await?;
            ensure!(
                Reader::for_principal(r.principal.clone())?.policy == r.policy,
                "feedback grant changed"
            );
            sqlx::query("INSERT INTO monitor_completion(evaluation_key,execution_key,outcome_digest,output_table) VALUES($1,$2,$3,$4)")
                .bind(key).bind(&execution).bind(&hash).bind(serde_json::to_value(pin)?).execute(&mut *tx).await?;
        }
        tx.commit().await?;
    }
    let finished: Vec<(String, Value)> = sqlx::query_as(
        "SELECT evaluation_key,output_table FROM monitor_completion WHERE execution_key=$1",
    )
    .bind(&execution)
    .fetch_all(&g.catalog.0)
    .await?;
    for (key, pin) in finished {
        if let Some(row) = records.iter_mut().find(|rec| rec["evaluation_key"] == key) {
            let mut completed = output(g, serde_json::from_value(pin)?).await?;
            ensure!(
                completed.len() == 1 && completed[0]["evaluation_key"] == key,
                "wrong completion artifact"
            );
            *row = completed.remove(0);
        }
    }
    let ids: BTreeMap<_, _> = records
        .iter()
        .map(|row| Ok((serde_json::from_value::<RunId>(row.clone())?, row)))
        .collect::<Result<_>>()?;
    type Entry = (String, String, Option<Value>, bool, i32, Option<String>);
    let entries: Vec<Entry> = if op == "monitor-review" {
        if firing {
            // The latest admission per still-matching subject survives unchanged releases.
            sqlx::query_as("SELECT DISTINCT ON (o.subject) o.action_key,o.action,o.subject,o.delivered,o.attempts,o.last_error
                FROM monitor_outbox o JOIN monitor_run m USING(execution_key)
                WHERE m.rule_name=$1 AND m.rule_version=$2 AND m.release_id<=$3 AND o.action='review'
                ORDER BY o.subject,m.release_id DESC").bind(name).bind(version).bind(release.id).fetch_all(&g.catalog.0).await?
        } else {
            Vec::new()
        }
    } else {
        sqlx::query_as("SELECT action_key,action,subject,delivered,attempts,last_error FROM monitor_outbox WHERE execution_key=$1 ORDER BY action,action_key")
        .bind(&execution).fetch_all(&g.catalog.0).await?
    };
    let mut actions = Vec::new();
    for (key, action, subject, delivered, attempts, error) in entries {
        if action == "notify" && (!unchanged || !r.grants[scope].manage) {
            continue;
        }
        let member = subject.map(serde_json::from_value::<RunId>).transpose()?;
        if member.as_ref().is_some_and(|id| !ids.contains_key(id)) {
            continue;
        }
        let record = member.as_ref().and_then(|id| ids.get(id));
        actions.push(
            json!({"action_key":key,"action":action,"subject":member,"delivered":delivered,
            "attempts":attempts,"last_error":error.filter(|_| r.grants[scope].manage),"evaluation":record}),
        );
    }
    if op == "monitor-delivery" {
        ensure!(r.grants[scope].manage, "outbox delivery denied");
        let key = string(v, "action_key")?;
        ensure!(
            actions.iter().any(|a| a["action_key"] == key),
            "unknown visible action"
        );
        let error = v
            .get("error")
            .map(|e| e.as_str().context("expected delivery error string"))
            .transpose()?;
        let (delivered,attempts):(bool,i32)=sqlx::query_as("UPDATE monitor_outbox SET attempts=attempts+CASE WHEN delivered THEN 0 ELSE 1 END,
            last_error=CASE WHEN delivered THEN last_error ELSE $2 END, delivered=delivered OR $2::text IS NULL
            WHERE action_key=$1 RETURNING delivered,attempts").bind(key).bind(error).fetch_one(&g.catalog.0).await?;
        return Ok(json!({"action_key":key,"delivered":delivered,"attempts":attempts}));
    }
    result["actions"] = json!(actions);
    if op != "monitor-outbox" && op != "monitor-review" {
        result["evaluations"] = json!(records);
    }
    Ok(result)
}
