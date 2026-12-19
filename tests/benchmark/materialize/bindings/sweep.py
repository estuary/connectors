#!/usr/bin/env python3
"""
Runs run.py at N = --start, doubling each time, until a run fails, its
restart (session 2's start through its first commit) takes longer than
--restart-limit seconds, or N passes --max. The verdict also names the first
N whose steady commit latency exceeds --latency-factor times the first run's,
though that does not stop the sweep.

With --bisect LO HI, where a run at LO passed and a run at HI failed or
degraded, it instead runs --steps midpoints between them, rounded to
--granularity, and the summary names the last N that passed and the first
that did not.

Every argument after `--` passes through to run.py. Each run writes to
<out-dir>/n<N>/, and the sweep writes summary.json and summary.md to
<out-dir>.

  sweep.py --out-dir runs/baseline -- --traffic few
"""

import argparse
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))


def session(results: dict, index: int) -> dict:
    sessions = results.get("sessions", [])
    return sessions[index] if len(sessions) > index else {}


def steady_median(results: dict) -> float | None:
    values = []
    for s in results.get("sessions", []):
        values.extend(s.get("steady_txn_s", []))
    if not values:
        return None
    values.sort()
    return values[len(values) // 2]


def row(n: int, r: dict) -> dict:
    s1, s2 = session(r, 0), session(r, 1)
    drain = next((s for s in r.get("sessions", []) if s.get("drain")), {})
    backends = r.get("locks", {}).get("backends", [])
    load = max((b["peak_shared_locks"] for b in backends if b["role"] == "load"), default=None)
    return {
        "n": n,
        "ok": r.get("build_rc") == 0 and r.get("preview_rc") == 0,
        "validate_s": r.get("build_s"),
        "first_apply_s": s1.get("apply_s"),
        "restart_s": s2.get("start_to_first_commit_s"),
        "restart_no_traffic_s": drain.get("start_to_opened_s"),
        "first_txn_after_restart_s": s2.get("first_txn_s"),
        "first_txn_all_new_s": s1.get("first_txn_s"),
        "steady_median_s": steady_median(r),
        "peak_memory_mib": r.get("connector", {}).get("peak_memory_mib"),
        "oom_kills": r.get("connector", {}).get("oom_kills"),
        "peak_load_backend_locks": load,
        "peak_shared_locks_all": r.get("locks", {}).get("peak_shared_locks_all_backends"),
        "flow_yaml_bytes": r.get("flow_yaml_bytes"),
        "error": (r.get("errors") or [None])[0],
    }


COLUMNS = [
    ("n", "N"),
    ("ok", "ok"),
    ("validate_s", "Validate s"),
    ("first_apply_s", "first Apply s"),
    ("restart_s", "restart s"),
    ("restart_no_traffic_s", "restart, no traffic s"),
    ("first_txn_after_restart_s", "first txn after restart s"),
    ("steady_median_s", "steady commit s"),
    ("peak_memory_mib", "peak MiB"),
    ("peak_load_backend_locks", "load locks"),
    ("peak_shared_locks_all", "all shared locks"),
]


def markdown(rows: list[dict], verdict: str) -> str:
    lines = ["| " + " | ".join(h for _, h in COLUMNS) + " |",
             "|" + "---|" * len(COLUMNS)]
    for r in rows:
        lines.append("| " + " | ".join("" if r[k] is None else str(r[k]) for k, _ in COLUMNS) + " |")
    errors = [f"- N={r['n']}: {r['error']}" for r in rows if r["error"]]
    return "\n".join(lines + ["", verdict] + (["", "Errors:"] + errors if errors else [])) + "\n"


def main() -> int:
    argv = sys.argv[1:]
    passthrough = []
    if "--" in argv:
        i = argv.index("--")
        argv, passthrough = argv[:i], argv[i + 1:]
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--start", type=int, default=100)
    p.add_argument("--max", type=int, default=51200)
    p.add_argument("--restart-limit", type=float, default=600)
    p.add_argument("--latency-factor", type=float, default=10)
    p.add_argument("--label", default="")
    p.add_argument("--bisect", type=int, nargs=2, metavar=("LO", "HI"))
    p.add_argument("--steps", type=int, default=4)
    p.add_argument("--granularity", type=int, default=25)
    args = p.parse_args(argv)

    os.makedirs(args.out_dir, exist_ok=True)

    def run_one(n: int) -> dict:
        out = os.path.join(args.out_dir, f"n{n}")
        print(f"N={n}: running", file=sys.stderr, flush=True)
        with open(os.path.join(args.out_dir, f"n{n}.log"), "w") as log:
            subprocess.run(
                [sys.executable, os.path.join(HERE, "run.py"), "--n", str(n), "--out-dir", out,
                 "--label", args.label] + passthrough,
                stdout=log, stderr=subprocess.STDOUT,
            )
        try:
            with open(os.path.join(out, "results.json")) as f:
                r = json.load(f)
        except (OSError, json.JSONDecodeError):
            r = {"errors": [f"run.py wrote no results; see n{n}.log"]}
        rw = row(n, r)
        print(f"N={n}: {json.dumps(rw)}", file=sys.stderr, flush=True)
        return rw

    def passed(rw: dict) -> bool:
        return rw["ok"] and not (rw["restart_s"] is not None and rw["restart_s"] > args.restart_limit)

    if args.bisect:
        lo, hi = args.bisect
        rows = []
        for _ in range(args.steps):
            mid = round((lo + hi) / 2 / args.granularity) * args.granularity
            if mid <= lo or mid >= hi:
                break
            rw = run_one(mid)
            rows.append(rw)
            lo, hi = (mid, hi) if passed(rw) else (lo, mid)
        rows.sort(key=lambda r: r["n"])
        verdict = f"Last passed at N={lo}; failed or degraded at N={hi}."
        with open(os.path.join(args.out_dir, "bisect.json"), "w") as f:
            json.dump({"label": args.label, "run_args": passthrough, "verdict": verdict, "rows": rows}, f, indent=2)
        with open(os.path.join(args.out_dir, "bisect.md"), "w") as f:
            f.write(markdown(rows, verdict))
        print(verdict)
        return 0

    rows: list[dict] = []
    base_latency = None
    latency_degraded = None
    verdict = f"No limit found up to N={args.max}."
    n = args.start
    while n <= args.max:
        rw = run_one(n)
        rows.append(rw)

        if base_latency is None:
            base_latency = rw["steady_median_s"]
        if not rw["ok"]:
            verdict = f"Failed at N={n}."
            break
        if rw["restart_s"] is not None and rw["restart_s"] > args.restart_limit:
            verdict = f"Degraded at N={n}: restart took {rw['restart_s']} s."
            break
        if (latency_degraded is None and base_latency and rw["steady_median_s"]
                and rw["steady_median_s"] > args.latency_factor * base_latency):
            latency_degraded = (f"Steady commit latency degraded at N={n}: {rw['steady_median_s']} s "
                                f"is over {args.latency_factor}x the {base_latency} s at N={args.start}.")
        n *= 2

    if latency_degraded:
        verdict = f"{verdict} {latency_degraded}"
    with open(os.path.join(args.out_dir, "summary.json"), "w") as f:
        json.dump({"label": args.label, "run_args": passthrough, "verdict": verdict, "rows": rows}, f, indent=2)
    with open(os.path.join(args.out_dir, "summary.md"), "w") as f:
        f.write(markdown(rows, verdict))
    print(verdict)
    return 0


if __name__ == "__main__":
    sys.exit(main())
