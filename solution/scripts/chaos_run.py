"""End-to-end chaos test: mock provider + dispatcher that gets `kill -9`'d and restarted.

    python scripts/chaos_run.py --seed 123 --kills 5
    python scripts/chaos_run.py --seed 5 --crash-at after_intent:30,after_post:25   # deterministic
    python scripts/chaos_run.py --seed 9 --workers 2 --kills 6    # two dispatchers, either one killed

It starts a fresh mock provider on --seed, runs --workers dispatcher(s) sharing one database,
SIGKILLs a random one at random moments (--kills times), restarts it each time with the same
database (and the same port, hence the same worker id), lets them all finish, then
checks the two things the graders check: provider violation_count == 0, and final_state.csv
identical to the provider's /admin/leads. Exit code 0 only if both hold.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
SOLUTION = os.path.dirname(HERE)
ROOT = os.path.dirname(SOLUTION)
B_DIR = os.path.join(ROOT, "assignment-b-workflow")


def http_json(url: str):
    with urllib.request.urlopen(url, timeout=5) as r:
        return json.load(r)


def wait_for(url: str, timeout: float = 20) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            http_json(url)
            return
        except Exception:
            time.sleep(0.2)
    raise SystemExit(f"timed out waiting for {url}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=123)
    ap.add_argument("--speed", type=float, default=600.0)
    ap.add_argument("--failure-scale", type=float, default=1.0)
    ap.add_argument("--kills", type=int, default=4, help="random kill -9s (in addition to --crash-at)")
    ap.add_argument("--workers", type=int, default=1, help="dispatcher processes sharing the database")
    ap.add_argument("--kill-after", nargs=2, type=float, default=[3.0, 25.0], metavar=("MIN", "MAX"),
                    help="real seconds a run lives before it is killed")
    ap.add_argument("--crash-at", default="", help="DISPATCHER_CRASH_AT spec, see dispatcher/crashpoints.py")
    ap.add_argument("--mock-port", type=int, default=8099)
    ap.add_argument("--port", type=int, default=8200)
    ap.add_argument("--workdir", default=None)
    args = ap.parse_args()

    work = args.workdir or tempfile.mkdtemp(prefix="chaos_")
    os.makedirs(work, exist_ok=True)
    db, out, log_path = (os.path.join(work, n) for n in ("state.db", "final_state.csv", "dispatcher.log"))
    for p in (db, db + "-wal", db + "-shm", out):
        if os.path.exists(p):
            os.remove(p)
    rng = random.Random(args.seed)
    base = f"http://127.0.0.1:{args.mock_port}"

    mock = subprocess.Popen(
        [sys.executable, "-m", "mock_telephony", "--seed", str(args.seed), "--speed", str(args.speed),
         "--failure-scale", str(args.failure_scale), "--port", str(args.mock_port)],
        cwd=B_DIR, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_for(f"{base}/v1/clock")
        env = dict(os.environ, PYTHONPATH=SOLUTION)
        if args.crash_at:
            env["DISPATCHER_CRASH_AT"] = args.crash_at
        def command(i):
            return [sys.executable, "-m", "dispatcher", "--provider", base, "--db", db, "--output", out,
                    "--port", str(args.port + i)]

        procs: dict[int, subprocess.Popen] = {}
        finished: dict[int, int] = {}          # worker -> exit code
        kills_left, launches, self_kills, kills_done = args.kills, 0, 0, 0
        next_kill = time.time() + rng.uniform(*args.kill_after)
        killed_by_us: set[int] = set()
        with open(log_path, "ab") as log:
            while len(finished) < args.workers:
                for i in range(args.workers):
                    if i not in procs and i not in finished:
                        launches += 1
                        procs[i] = subprocess.Popen(command(i), cwd=work, env=env, stdout=log,
                                                    stderr=subprocess.STDOUT)
                if kills_left > 0 and time.time() > next_kill and procs:
                    # alternate victims so every worker gets killed; sometimes kill them all at once
                    if args.workers > 1 and rng.random() < 0.25:
                        victims = sorted(procs)
                    else:
                        order = sorted(procs)
                        victims = [order[kills_done % len(order)]]
                    for victim in victims:
                        procs[victim].send_signal(signal.SIGKILL)
                        killed_by_us.add(victim)
                    kills_left -= 1
                    kills_done += 1
                    print(f"  kill -9 worker(s) {victims} (sim_now={http_json(base + '/v1/clock')['sim_now']})")
                    next_kill = time.time() + rng.uniform(*args.kill_after)
                for i, proc in list(procs.items()):
                    rc = proc.poll()
                    if rc is None:
                        continue
                    del procs[i]
                    if rc == -signal.SIGKILL:
                        if i in killed_by_us:
                            killed_by_us.discard(i)
                        else:
                            self_kills += 1
                            print(f"  worker {i}: died at injected crash point")
                        time.sleep(0.3)             # restart (same port => same worker id)
                    else:
                        finished[i] = rc
                        print(f"  worker {i}: exited with {rc}")
                time.sleep(0.1)
        runs, rc = launches, max(finished.values())

        report = http_json(f"{base}/admin/report")
        expected = {(r["campaign_id"], r["lead_id"]): r for r in http_json(f"{base}/admin/leads")}
        mismatches = 0
        if not os.path.exists(out):
            print("FAIL: final_state.csv was not written")
            return 1
        with open(out, newline="") as f:
            rows = list(csv.DictReader(f))
        for r in rows:
            e = expected.get((r["campaign_id"], r["lead_id"]))
            want = (e["expected_state"], str(e["attempts"]), e["last_status"], e["last_disposition"]) if e else None
            got = (r["final_state"], r["attempts"], r["last_status"], r["last_disposition"])
            if got != want:
                mismatches += 1
                print(f"  MISMATCH {r['campaign_id']}/{r['lead_id']}: ours={got} provider={want}")
        keys = [(r["campaign_id"], r["lead_id"]) for r in rows]
        ok = (report["violation_count"] == 0 and mismatches == 0 and len(rows) == len(expected)
              and keys == sorted(keys))
        ok = ok and all(c == 0 for c in finished.values())
        print(f"workers={args.workers} launches={runs} ({kills_done} random kills + {self_kills} injected) "
              f"rows={len(rows)}/{len(expected)} "
              f"mismatches={mismatches} violation_count={report['violation_count']}")
        print(f"violations_by_type={report['violations_by_type']} max_concurrency={report['max_concurrency_seen']}")
        print(f"callback_lateness={report['callback_lateness_minutes']} webhooks={report['webhooks']} "
              f"calls_total={report['calls_total']}")
        print("PASS" if ok else "FAIL", f"(logs: {log_path})")
        return 0 if ok else 1
    finally:
        mock.terminate()
        mock.wait()


if __name__ == "__main__":
    sys.exit(main())
