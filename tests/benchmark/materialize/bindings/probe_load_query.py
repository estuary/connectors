#!/usr/bin/env python3
"""
Plans and runs materialize-postgres's load query by hand at each given N,
without the connector, to find the N at which Postgres starts JIT-compiling
it and the N at which planning it exceeds max_stack_depth.

Target tables mirror the baseline sweep: a bigint key, --fields - 1 text
columns and a JSON document, with --rows rows each, analyzed only with
--analyze. Each N runs in a fresh session that creates N temporary key
tables, puts --active keys in --active of them, and runs EXPLAIN (ANALYZE) on
the union with jit on and then off.

  probe_load_query.py --out runs/bindings/probe.json 800 900 1000
"""

import argparse
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from run import CONTAINER, psql, reset_database  # noqa: E402


def target(i: int) -> str:
    return f"t_{i:06d}"


def temp(i: int) -> str:
    return f"flow_temp_table_{i}"


def create_targets(count: int, fields: int, rows: int, analyze: bool) -> None:
    columns = ", ".join(f"f{j} text" for j in range(1, fields))
    fill = ", ".join("'xxxxxxxxxxxxxxxx'" for _ in range(1, fields))
    for start in range(0, count, 500):
        stmts = "".join(
            f"create table {target(i)} (id bigint primary key, {columns}, flow_document json not null);\n"
            f"insert into {target(i)} select k, {fill}, '{{}}' from generate_series(1, {rows}) k;\n"
            for i in range(start, min(start + 500, count))
        )
        out = psql("begin;\n" + stmts + "commit;\n")
        if out.returncode:
            raise RuntimeError(f"creating target tables: {out.stderr}")
    if analyze and psql("analyze;").returncode:
        raise RuntimeError("analyze failed")


def load_query(n: int) -> str:
    return "\nUNION ALL\n".join(
        f"SELECT {i}, r.flow_document FROM {temp(i)} AS l JOIN {target(i)} AS r ON l.id = r.id"
        for i in range(n)
    )


def session_script(n: int, active: int) -> str:
    lines = []
    for start in range(0, n, 500):
        lines.append("begin;")
        lines.extend(
            f"create temporary table {temp(i)} (id bigint) on commit delete rows;"
            for i in range(start, min(start + 500, n))
        )
        lines.append("commit;")
    q = load_query(n)
    lines.append("begin;")
    lines.extend(f"insert into {temp(i)} values (1);" for i in range(0, n, max(1, n // active)))
    lines.append(f"explain (analyze, timing off, format json) {q};")
    lines.append("set local jit = off;")
    lines.append(f"explain (analyze, timing off, format json) {q};")
    lines.append("commit;")
    return "\n".join(lines) + "\n"


def summarize(plan: dict) -> dict:
    jit = plan.get("JIT") or {}
    return {
        "total_cost": plan["Plan"]["Total Cost"],
        "planning_ms": plan.get("Planning Time"),
        "execution_ms": plan.get("Execution Time"),
        "jit_functions": jit.get("Functions"),
        "jit_options": jit.get("Options"),
        "jit_total_ms": (jit.get("Timing") or {}).get("Total"),
    }


def probe(n: int, active: int) -> dict:
    out = subprocess.run(
        ["docker", "exec", "-i", CONTAINER, "psql", "-U", "flow", "-d", "flow", "-qAt"],
        input=session_script(n, active), text=True, capture_output=True,
    )
    plans, text, pos = [], out.stdout, 0
    decoder = json.JSONDecoder()
    while (start := text.find("[", pos)) >= 0:
        value, pos = decoder.raw_decode(text, start)
        plans.append(value[0])
    errors = [line for line in out.stderr.splitlines() if "ERROR" in line]
    result = {"n": n, "errors": errors}
    if len(plans) == 2:
        result["jit_on"], result["jit_off"] = summarize(plans[0]), summarize(plans[1])
    return result


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("n", type=int, nargs="+")
    p.add_argument("--out", required=True)
    p.add_argument("--fields", type=int, default=10)
    p.add_argument("--rows", type=int, default=10)
    p.add_argument("--active", type=int, default=10)
    p.add_argument("--analyze", action="store_true", help="ANALYZE the target tables after filling them")
    p.add_argument("--max-locks", type=int, default=1024)
    p.add_argument("--pg-version", default="17")
    p.add_argument("--reuse", action="store_true", help="keep the database and its target tables")
    args = p.parse_args()

    if not args.reuse:
        reset_database(args.pg_version, args.max_locks)
        create_targets(max(args.n), args.fields, args.rows, args.analyze)
    results = []
    for n in args.n:
        r = probe(n, args.active)
        results.append(r)
        print(json.dumps(r), flush=True)
    with open(args.out, "w") as f:
        json.dump(results, f, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
