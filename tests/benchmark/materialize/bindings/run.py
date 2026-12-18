#!/usr/bin/env python3
"""
Measures how one materialize-postgres task behaves as its binding count N
grows. One invocation is one run at one N and one configuration.

A run recreates the destination database, optionally fills the target schema
with unrelated tables, renders a task of N bindings and a fixture, and drives
them through `flowctl raw preview-next` with two traffic sessions. Preview
appends a final session without traffic. Each session restarts the connector,
so a run observes:

  session 1   Apply of N new tables, Open, a first transaction in which every
              binding stores documents, then steady transactions.
  session 2   a restart whose first transaction loads and stores a key in
              every binding, then steady transactions.
  drain       a restart with no traffic.

The connector runs under cgroup-wrap.sh, capped at 2 CPUs and 1 GiB per
process. While the preview runs, pg_locks is sampled every 50 ms.

Shapes:
  distinct  N collections with one binding each. Steady transactions touch
            --active bindings, or every binding with --traffic all. With
            --mixed, binding 0 is standard and the rest are delta, and
            --traffic-to picks which of them steady transactions touch.
  fanout    --collections collections, each bound N/collections times and
            separated by a partition selector on /part. Fixture documents
            reach every binding of their collection regardless of selectors,
            so every binding is active in every transaction.

Writes to --out-dir: flow.yaml, fixture.ndjson, build.log, preview.log,
pg_locks.txt, postgres.log and results.json.
"""

import argparse
import datetime as dt
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import time

import yaml

ROOT = subprocess.run(
    ["git", "rev-parse", "--show-toplevel"], capture_output=True, text=True, check=True
).stdout.strip()
HERE = os.path.join(ROOT, "tests", "benchmark", "materialize", "bindings")
CONNECTOR_DIR = os.path.join(ROOT, "materialize-postgres")
CONNECTOR_BIN = os.path.join(CONNECTOR_DIR, "connector")
COMPOSE = [
    "docker", "compose",
    "-f", os.path.join(CONNECTOR_DIR, "docker-compose.yaml"),
    "-f", os.path.join(HERE, "materialize-postgres.compose.yaml"),
]
CONTAINER = "materialize-postgres-postgres-1"
ENDPOINT = {
    "address": "localhost:5435",
    "user": "flow",
    "password": "flow",
    "database": "flow",
    "schema": "public",
}

LOCKS_QUERY = r"""
select to_char(clock_timestamp(), 'YYYY-MM-DD"T"HH24:MI:SS.MS'), l.pid, l.fastpath, count(*),
       coalesce(left(regexp_replace(a.query, '\s+', ' ', 'g'), 60), ''), coalesce(a.state, '')
from pg_locks l left join pg_stat_activity a on a.pid = l.pid
where l.pid is distinct from pg_backend_pid()
group by 1, 2, 3, 5, 6
"""


def psql(sql: str, **kw) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["docker", "exec", "-i", CONTAINER, "psql", "-U", "flow", "-d", "flow",
         "-v", "ON_ERROR_STOP=1", "-qAt"],
        input=sql, text=True, capture_output=True, **kw,
    )


def reset_database(pg_version: str, max_locks: int) -> None:
    env = {**os.environ, "PG_VERSION": pg_version, "PG_MAX_LOCKS": str(max_locks)}
    subprocess.run(COMPOSE + ["down", "-v"], env=env, check=True, capture_output=True)
    subprocess.run(COMPOSE + ["up", "--wait"], env=env, check=True, capture_output=True)
    for _ in range(60):
        if psql("select 1").returncode == 0:
            return
        time.sleep(1)
    raise RuntimeError("database did not accept connections")


def create_unrelated_tables(count: int, fields: int) -> None:
    columns = ", ".join(f"f{j} text" for j in range(1, fields))
    for start in range(0, count, 500):
        stmts = "".join(
            f"create table other_{i:06d} (id bigint primary key, {columns});\n"
            for i in range(start, min(start + 500, count))
        )
        out = psql("begin;\n" + stmts + "commit;\n")
        if out.returncode:
            raise RuntimeError(f"creating unrelated tables: {out.stderr}")


def collection_schema(fields: int, fanout: bool) -> dict:
    props = {"id": {"type": "integer"}}
    required = ["id"]
    if fanout:
        props["part"] = {"type": "integer"}
        required.append("part")
    for j in range(1, fields - len(props) + 1):
        props[f"f{j}"] = {"type": "string"}
    return {"type": "object", "properties": props, "required": required}


def render_spec(args, task: str, slice_name: str) -> tuple[dict, list[list[str]]]:
    """Returns the catalog and, per collection, the names of its bindings'
    partition values (fanout) or a single entry (distinct)."""
    fanout = args.shape == "fanout"
    n_collections = args.collections if fanout else args.n
    schema = collection_schema(args.fields, fanout)

    collections = {}
    for c in range(n_collections):
        spec = {"key": ["/id"], "schema": schema}
        if fanout:
            spec["projections"] = {"part": {"location": "/part", "partition": True}}
        collections[f"bench/c{c:06d}"] = spec

    bindings = []
    parts: list[list[int]] = [[] for _ in range(n_collections)]
    for i in range(args.n):
        c = i % n_collections
        resource = {"table": f"t_{i:06d}"}
        if args.delta or (args.mixed and i > 0):
            resource["delta_updates"] = True
        source: dict | str = f"bench/c{c:06d}"
        if fanout:
            part = i // n_collections
            parts[c].append(part)
            source = {"name": source, "partitions": {"include": {"part": [part]}}}
        bindings.append({"source": source, "resource": resource})

    endpoint_config = dict(ENDPOINT)
    if args.feature_flags:
        endpoint_config["advanced"] = {"feature_flags": args.feature_flags}

    materialization = {
        "endpoint": {
            "local": {
                "command": [
                    "env",
                    f"WRAP_SLICE={slice_name}",
                    f"WRAP_CPUS={args.cpus}",
                    f"WRAP_MEMORY={args.memory}",
                    os.path.join(HERE, "cgroup-wrap.sh"),
                    CONNECTOR_BIN,
                ],
                "protobuf": True,
                "config": endpoint_config,
            }
        },
        "bindings": bindings,
    }
    # The runtime forwards the connector's info logs only at this level.
    materialization["shards"] = {"logLevel": "info"}
    if args.indirect:
        materialization["shards"]["flags"] = {"indirect-specs": "true"}

    return {"collections": collections, "materializations": {task: materialization}}, parts


def write_fixture(args, path: str, parts: list[list[int]]) -> list[int]:
    """Writes the fixture and returns the transaction count of each session."""
    fanout = args.shape == "fanout"
    n_collections = len(parts)
    filler = "x" * args.field_bytes
    n_fields = args.fields - (2 if fanout else 1)
    seq = 0

    def doc(c: int, key: int, part: int | None) -> str:
        nonlocal seq
        seq += 1
        d = {"id": key}
        if part is not None:
            d["part"] = part
        for j in range(1, n_fields + 1):
            d[f"f{j}"] = f"{seq}-{filler}"
        return json.dumps([f"bench/c{c:06d}", d], separators=(",", ":"))

    def docs_for(c: int, keys) -> list[str]:
        if not fanout:
            return [doc(c, k, None) for k in keys]
        # The fixture ignores partition selectors, so every binding of the
        # collection receives every document whatever its partition.
        return [doc(c, k, parts[c][k % len(parts[c])]) for k in keys]

    def steady(out, round_index: int) -> None:
        if fanout or args.traffic == "all":
            active = range(n_collections)
        elif args.mixed and args.traffic_to == "standard":
            active = [0]
        elif args.mixed:
            # Delta bindings only, which are collections 1 through n-1.
            first = (round_index * args.active) % (n_collections - 1)
            active = [1 + (first + a) % (n_collections - 1)
                      for a in range(min(args.active, n_collections - 1))]
        else:
            first = (round_index * args.active) % n_collections
            active = [(first + a) % n_collections for a in range(min(args.active, n_collections))]
        active = list(active)
        # Steady documents update keys that session 1 stored, so standard
        # bindings load them.
        per = min(args.backfill_docs, max(1, args.steady_docs // len(active)))
        for c in active:
            keys = [(round_index + k) % args.backfill_docs for k in range(per)]
            out.write("\n".join(docs_for(c, keys)) + "\n")
        out.write('{"commit":true}\n')

    sessions = []
    round_index = 0
    with open(path, "w") as out:
        # Session 1: every binding stores its first documents.
        if args.backfill_markers:
            for c in range(n_collections):
                out.write(json.dumps({"backfillBegin": f"bench/c{c:06d}"}) + "\n")
        for c in range(n_collections):
            out.write("\n".join(docs_for(c, range(args.backfill_docs))) + "\n")
        if args.backfill_markers:
            for c in range(n_collections):
                out.write(json.dumps({"backfillComplete": f"bench/c{c:06d}"}) + "\n")
        out.write('{"commit":true}\n')
        for _ in range(args.steady_txns):
            steady(out, round_index)
            round_index += 1
        sessions.append(1 + args.steady_txns)

        # Session 2: the first transaction loads and stores a key in every binding.
        for c in range(n_collections):
            out.write("\n".join(docs_for(c, [0])) + "\n")
        out.write('{"commit":true}\n')
        for _ in range(args.steady_txns):
            steady(out, round_index)
            round_index += 1
        sessions.append(1 + args.steady_txns)
    return sessions


TS_PLAIN = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?)Z")


def parse_ts(s: str) -> float:
    s = s.rstrip("Z")
    if "." in s:
        head, frac = s.split(".", 1)
        s = f"{head}.{frac[:6]}"
        fmt = "%Y-%m-%dT%H:%M:%S.%f"
    else:
        fmt = "%Y-%m-%dT%H:%M:%S"
    return dt.datetime.strptime(s, fmt).replace(tzinfo=dt.timezone.utc).timestamp()


def parse_preview_log(path: str) -> dict:
    sessions: list[dict] = []
    errors: list[str] = []
    cur = None
    with open(path, errors="replace") as f:
        for line in f:
            m = TS_PLAIN.match(line)
            if not m:
                if line.startswith("{") and '"level":"error"' in line:
                    errors.append(line.strip()[:500])
                continue
            ts = parse_ts(m.group(1))
            if "starting preview session" in line:
                sm = re.search(r"session=(\d+)", line)
                cur = {"session": int(sm.group(1)), "start": ts, "drain": "drain=true" in line,
                       "apply_done": None, "opened": None, "commits": []}
                sessions.append(cur)
            elif cur is None:
                if " ERROR " in line:
                    errors.append(line.strip()[:500])
                continue
            elif "connector Apply completed" in line and cur["apply_done"] is None:
                cur["apply_done"] = ts
            elif "Actor::serve started" in line and cur["opened"] is None:
                cur["opened"] = ts
            elif "transaction stats" in line:
                cur["commits"].append(ts)
            elif " ERROR " in line:
                errors.append(line.strip()[:500])

    out = []
    for s in sessions:
        r = {"session": s["session"], "drain": s["drain"], "transactions": len(s["commits"])}
        if s["apply_done"]:
            r["apply_s"] = round(s["apply_done"] - s["start"], 3)
        if s["opened"]:
            r["open_s"] = round(s["opened"] - (s["apply_done"] or s["start"]), 3)
            r["start_to_opened_s"] = round(s["opened"] - s["start"], 3)
        if s["commits"]:
            r["start_to_first_commit_s"] = round(s["commits"][0] - s["start"], 3)
            if s["opened"]:
                r["first_txn_s"] = round(s["commits"][0] - s["opened"], 3)
        steady = [round(b - a, 3) for a, b in zip(s["commits"], s["commits"][1:])]
        if steady:
            r["steady_txn_s"] = steady
            r["steady_txn_median_s"] = round(statistics.median(steady), 3)
        out.append(r)
    return {"sessions": out, "errors": errors[:20]}


def summarize_locks(path: str) -> dict:
    """Peak lock counts per backend, split by fastpath, with the backend's
    role guessed from the queries it was seen running."""
    per_pid: dict[str, dict] = {}
    total_shared_peak = 0
    by_sample: dict[str, int] = {}
    if not os.path.exists(path):
        return {}
    with open(path, errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("|")
            if len(parts) != 6:
                continue
            ts, pid, fastpath, count, query, _state = parts
            count = int(count)
            p = per_pid.setdefault(pid, {"shared": {}, "fastpath": {}, "role": "other"})
            key = "fastpath" if fastpath == "t" else "shared"
            p[key][ts] = p[key].get(ts, 0) + count
            q = query.lower()
            if "union all" in q or "flow_temp" in q:
                p["role"] = "load"
            elif p["role"] == "other" and ("insert into" in q or "update " in q or "delete from" in q):
                p["role"] = "store"
            if fastpath != "t":
                by_sample[ts] = by_sample.get(ts, 0) + count
    total_shared_peak = max(by_sample.values(), default=0)
    backends = []
    for pid, p in per_pid.items():
        backends.append({
            "pid": int(pid),
            "role": p["role"],
            "peak_shared_locks": max(p["shared"].values(), default=0),
            "peak_fastpath_locks": max(p["fastpath"].values(), default=0),
        })
    backends.sort(key=lambda b: -b["peak_shared_locks"])
    return {"peak_shared_locks_all_backends": total_shared_peak, "backends": backends[:10]}


def read_slice(slice_name: str) -> dict:
    """Peak memory, OOM kills and CPU time of every connector process the
    run started, from their shared slice. The peak is of the slice as a
    whole, so it counts connector processes that overlapped."""
    cg = subprocess.run(
        ["systemctl", "--user", "show", "-p", "ControlGroup", "--value", slice_name],
        capture_output=True, text=True,
    ).stdout.strip()
    if not cg:
        return {}
    base = "/sys/fs/cgroup" + cg

    def field(name: str, key: str) -> int:
        try:
            with open(f"{base}/{name}") as f:
                for line in f:
                    k, v = line.split()
                    if k == key:
                        return int(v)
        except OSError:
            pass
        return 0

    try:
        with open(f"{base}/memory.peak") as f:
            peak = int(f.read().strip())
    except OSError:
        peak = 0
    return {
        "peak_memory_mib": round(peak / 2**20, 1),
        "oom_kills": field("memory.events", "oom_kill"),
        "cpu_seconds_total": round(field("cpu.stat", "usage_usec") / 1e6, 1),
    }


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--n", type=int, required=True, help="bindings in the task")
    p.add_argument("--shape", choices=["distinct", "fanout"], default="distinct")
    p.add_argument("--collections", type=int, default=1, help="fanout: collections to bind")
    p.add_argument("--fields", type=int, default=10, help="document fields, the key included")
    p.add_argument("--field-bytes", type=int, default=16, help="approximate bytes per string field")
    p.add_argument("--no-indirect", dest="indirect", action="store_false",
                   help="leave the indirect-specs shard flag off")
    p.add_argument("--delta", action="store_true", help="delta updates on every binding")
    p.add_argument("--mixed", action="store_true",
                   help="distinct shape: binding 0 standard, every other binding delta")
    p.add_argument("--traffic-to", choices=["delta", "standard"], default="delta",
                   help="mixed: steady transactions touch only delta bindings, or only binding 0")
    p.add_argument("--traffic", choices=["few", "all"], default="few")
    p.add_argument("--active", type=int, default=10, help="few: bindings per steady transaction")
    p.add_argument("--backfill-docs", type=int, default=10, help="documents per binding in session 1's first transaction")
    p.add_argument("--steady-docs", type=int, default=1000, help="documents per steady transaction")
    p.add_argument("--steady-txns", type=int, default=5, help="steady transactions per session")
    p.add_argument("--backfill-markers", action="store_true",
                   help="mark every collection's backfill as begun and completed in the first transaction")
    p.add_argument("--unrelated-tables", type=int, default=0, help="tables created in the target schema beforehand")
    p.add_argument("--feature-flags", default="", help="endpoint feature_flags value")
    p.add_argument("--pg-version", default="17")
    p.add_argument("--max-locks", type=int, default=64, help="max_locks_per_transaction")
    p.add_argument("--pg-set", action="append", default=[], metavar="NAME=VALUE",
                   help="server parameter set with ALTER SYSTEM before the run, repeatable")
    p.add_argument("--cpus", type=int, default=2)
    p.add_argument("--memory", default="1G")
    p.add_argument("--timeout", default="45m", help="preview --timeout")
    p.add_argument("--flowctl", default=os.path.join(ROOT, "flow-bin", "flowctl"))
    p.add_argument("--out-dir", required=True)
    p.add_argument("--label", default="", help="free text recorded in results.json")
    args = p.parse_args(argv)
    if args.mixed and (args.shape != "distinct" or args.delta or args.n < 2):
        p.error("--mixed needs the distinct shape, at least 2 bindings, and no --delta")

    os.makedirs(args.out_dir, exist_ok=True)
    out = lambda name: os.path.join(args.out_dir, name)  # noqa: E731
    task = f"bench/bindings_flow_test_{int(time.time())}"
    results: dict = {"label": args.label, "args": vars(args), "task": task}

    t0 = time.time()
    reset_database(args.pg_version, args.max_locks)
    for setting in args.pg_set:
        name, value = setting.split("=", 1)
        out_set = psql(f"alter system set {name} = '{value}';\nselect pg_reload_conf();")
        if out_set.returncode:
            raise RuntimeError(f"setting {setting}: {out_set.stderr}")
    results["pg_version"] = psql("show server_version").stdout.strip()
    results["jit"] = psql("show jit").stdout.strip()
    if args.unrelated_tables:
        t = time.time()
        create_unrelated_tables(args.unrelated_tables, args.fields)
        results["unrelated_tables_create_s"] = round(time.time() - t, 1)
    print(f"database ready in {time.time() - t0:.0f}s", file=sys.stderr)

    slice_name = f"bindbench-{int(time.time())}.slice"
    spec, parts = render_spec(args, task, slice_name)
    with open(out("flow.yaml"), "w") as f:
        yaml.safe_dump(spec, f, sort_keys=False)
    sessions = write_fixture(args, out("fixture.ndjson"), parts)
    results["flow_yaml_bytes"] = os.path.getsize(out("flow.yaml"))
    results["fixture_bytes"] = os.path.getsize(out("fixture.ndjson"))

    # Validate, through a catalog build.
    build_db = out("build.sqlite")
    if os.path.exists(build_db):
        os.remove(build_db)
    t = time.time()
    with open(out("build.log"), "w") as log:
        rc = subprocess.run(
            [args.flowctl, "raw", "build", "--db-path", build_db, "--build-id", "1111111111111111",
             "--source", out("flow.yaml")],
            stdout=log, stderr=subprocess.STDOUT,
        ).returncode
    results["build_s"] = round(time.time() - t, 3)
    results["build_rc"] = rc
    if os.path.exists(build_db):
        results["build_db_bytes"] = os.path.getsize(build_db)
    print(f"build rc={rc} in {results['build_s']}s", file=sys.stderr)

    sampler = None
    if rc == 0:
        lock_file = open(out("pg_locks.txt"), "w")
        sampler = subprocess.Popen(
            ["docker", "exec", "-i", CONTAINER, "psql", "-U", "flow", "-d", "flow", "-qAt", "-F", "|"],
            stdin=subprocess.PIPE, stdout=lock_file, stderr=subprocess.DEVNULL, text=True,
        )
        sampler.stdin.write(LOCKS_QUERY.strip() + " \\watch 0.05\n")
        sampler.stdin.flush()

        t = time.time()
        with open(out("preview.log"), "w") as log, open(out("preview.stdout"), "w") as stdout:
            rc = subprocess.run(
                [args.flowctl, "raw", "preview-next", "--source", out("flow.yaml"), "--task", task,
                 "--fixture", out("fixture.ndjson"), "--fixture-validate=false",
                 "--sessions", ",".join(str(s) for s in sessions), "--timeout", args.timeout],
                stdout=stdout, stderr=log, env={**os.environ, "RUST_LOG": "info"},
            ).returncode
        results["preview_s"] = round(time.time() - t, 3)
        results["preview_rc"] = rc
        sampler.terminate()
        sampler.wait()
        lock_file.close()
        results.update(parse_preview_log(out("preview.log")))
        results["locks"] = summarize_locks(out("pg_locks.txt"))
    else:
        with open(out("build.log"), errors="replace") as f:
            results["errors"] = [l.strip()[:500] for l in f if "ERROR" in l or "error" in l][:20]

    with open(out("postgres.log"), "w") as log:
        subprocess.run(["docker", "logs", CONTAINER], stdout=log, stderr=subprocess.STDOUT)
    results["connector"] = read_slice(slice_name)
    subprocess.run(["systemctl", "--user", "stop", slice_name], capture_output=True)
    for name in ("build.sqlite",):
        if os.path.exists(out(name)):
            os.remove(out(name))
    with open(out("results.json"), "w") as f:
        json.dump(results, f, indent=2)
    print(json.dumps({k: v for k, v in results.items() if k != "args"}, indent=2))
    return 0 if rc == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
