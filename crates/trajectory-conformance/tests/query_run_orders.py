"""Q03 pinned newest and oldest pages over all runs and roots in two projects."""
import json
from scoped_stack import batch, event, rejects, scoped_stack


ORDERS = {"newest": "start_order_key", "oldest": "oldest_order_key",
          "newest_roots": "root_newest_key", "oldest_roots": "root_oldest_key"}


def smoke():
    with scoped_stack() as stack:
        red, blue = stack.scopes[:2]
        times = ["1969-12-31T23:59:59.999999999Z", "2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z"]
        # Each ledger row describes a run independently of the service's encoded sort key.
        ledger = [(red,"tie","T",1,None), (blue,"tie","T",1,None), (red,"tie","U",1,"p"),
                  (red,"p","T",0,None), (red,"z","T",2,"p"), (blue,"none","T",None,None),
                  (blue,"hidden","T",0,None)]
        for index, scope in enumerate((red,blue)):
            events = []
            for project, run, trace, stamp, parent in ledger:
                if project != scope:
                    continue
                if stamp is not None:
                    events.append(event(run, trace=trace, time=times[stamp], parent_run_id=parent))
                events.append(event(run, "run.finished", trace=trace, time=times[-1], status="error"))
            stack.send(index,batch("initial",events))
            assert stack.project(index).strip() == "Published R1"

        def key(row):
            return row["project_id"], row["run_id"], row["trace_id"]

        def expected(population, order, window=False):
            rows = [r for r in population if r[1] != "hidden" and ("roots" not in order or r[4] is None)
                    and (not window or r[3] in (0,1))]
            def ordering(row):
                scope, run, trace, stamp, _ = row
                time = (stamp if order.startswith("oldest") else -stamp) if stamp is not None else 0
                return stamp is None, time, run, scope, trace
            return [(s.split("/")[1],run,trace) for s,run,trace,_,_ in sorted(rows,key=ordering)]

        records, plans = [], {}
        def check(population, order, release, window=False):
            req = dict(cuts={red:release, blue:1}, order=order, size=2)
            if window:
                req["filter"] = dict(status="error", start=times[0], end=times[2])
            want = expected(population,order,window)
            for physical in (True,False):
                page = stack.api("list", {**req, "physical":physical})
                rows = list(map(key,page["rows"]))
                while page["next_cursor"]:
                    page = stack.api("list",dict(cursor=page["next_cursor"],size=2,physical=physical))
                    rows.extend(map(key,page["rows"]))
                assert rows == want, (order,req,physical,rows,want)
            records.append(dict(order=order,red_release=release,window=window,expected=want,actual=rows))
        cursors = {}
        for order, field in ORDERS.items():
            for window in (False,True):
                check(ledger,order,1,window)
            first = stack.api("list",dict(cuts={red:1,blue:1},size=1,order=order))
            cursors[order] = first["next_cursor"]
            # Flight SQL sorts raw timestamp and identity columns on the pinned red project.
            root_filter = " AND parent_run_id IS NULL" if order.endswith("roots") else ""
            direction = "ASC" if order.startswith("oldest") else "DESC"
            sql_rows = stack.sql(f"""AT RELEASE 'R1' SELECT project_id,run_id,trace_id FROM runs
                WHERE run_id <> 'hidden' {root_filter} ORDER BY start_time {direction} NULLS LAST,
                run_id ASC,tenant_id ASC,project_id ASC,source_ns ASC,trace_id ASC""")
            assert list(map(key,sql_rows)) == expected([r for r in ledger if r[0]==red],order)
            rejects(stack.api,"list",dict(cursor=cursors[order],order="oldest" if order=="newest" else "newest"))
            # Force a selective point probe to identify the published Lance index.
            one = stack.sql(f"AT RELEASE 'R1' SELECT {field} AS key FROM runs WHERE run_id='p'")[0]["key"]
            plan = stack.sql(f"AT RELEASE 'R1' EXPLAIN ANALYZE SELECT run_id FROM runs WHERE {field}='{one}'")
            assert any("ScalarIndexQuery" in line["plan"] and field+"_btree" in line["plan"] for line in plan)
            plans[order] = plan
        stack.send(0,batch("reparent",[
            event("tie",trace="T",time=times[1],parent_run_id="p",revision=1),
            event("z",trace="T",time=times[2],revision=1)]))
        assert stack.project().strip() == "Published R2"
        assert stack.project(compact=True).strip() == "Published R3"
        repaired = [(s,r,t,i,("p" if r=="tie" else None) if s==red and t=="T" and r in ("tie","z") else p)
                    for s,r,t,i,p in ledger]
        for order, cursor in cursors.items():
            for release in (2,3):
                check(repaired,order,release)
            rest = stack.api("list",dict(cursor=cursor,size=20))
            assert list(map(key,rest["rows"])) == expected(ledger,order)[1:]
        stack.grants[red]["hidden_runs"].append("p")
        stack.write_policy()
        for cursor in cursors.values():
            rejects(stack.api,"list",dict(cursor=cursor))
        return dict(orders=records, plans=plans, pinned_cursors=len(cursors), revoked_cursors=len(cursors))


if __name__ == "__main__":
    print(json.dumps(smoke(),sort_keys=True))
