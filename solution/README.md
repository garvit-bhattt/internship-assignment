# Assignment B solution: durable campaign dispatcher

SQLite-backed state machine + asyncio service. Design notes live in `SUBMISSION.md`.

## Run

```bash
# one-time setup (repo root)
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# terminal 1: the mock carrier (default 600x clock; add --seed N for a different run)
cd assignment-b-workflow && python -m mock_telephony

# terminal 2: the dispatcher; runs until every lead is final, then writes final_state.csv
cd solution && python -m dispatcher
#   ...or from any directory:  python solution/run_dispatcher.py
```

`final_state.csv` and `dispatcher.db` are created in the directory you run the command from
(override with `--output` / `--db`).

### Two or more dispatchers at once

Start the same command in two terminals with different ports; they share `dispatcher.db`:

```bash
python -m dispatcher --port 8200 &  python -m dispatcher --port 8201
```

Each process is a *worker* named after its port (`--worker-id` to override; it must be unique
among live processes). Dial decisions are serialised by the database, and a worker only
cleans up another worker's unresolved calls once that worker has stopped heart-beating
(`--worker-stale`, 5 s).

Useful flags: `--db dispatcher.db`, `--output final_state.csv`, `--port 8200`,
`--provider http://127.0.0.1:8099`, `--reset` (discard saved state). Re-running the same command
after a `kill -9` resumes from the database. If the mock was restarted (new provider run) the
old database is archived automatically and the run starts fresh.

While running: `GET http://127.0.0.1:8200/status` shows per-campaign progress.

## Test

```bash
cd solution && python -m pytest          # unit + deterministic full-system simulation, ~2 s
```

## Chaos test against the real mock

```bash
cd solution
python scripts/chaos_run.py --seed 123 --kills 5          # random kill -9s, then verifies
python scripts/chaos_run.py --seed 9 --workers 2 --kills 8   # two dispatchers; kills one or both
python scripts/chaos_run.py --seed 5 --speed 1200 --kills 0 \
    --crash-at after_intent:30,after_post:25,result_in_txn:22   # kill at named crash points
```

It starts its own mock, restarts the dispatcher after every kill, and exits 0 only if the
provider reports `violation_count == 0` **and** `final_state.csv` matches `/admin/leads`.

## Layout

| File | Role |
|---|---|
| `dispatcher/scheduling.py` | pure rules: windows, next opening, retry/callback timing, priority |
| `dispatcher/store.py` | SQLite schema, atomic `reserve()` (R2/R3/R4/R6/R8 checks + intent), worker ownership |
| `dispatcher/results.py` | `apply_result()`: the one idempotent place a call's result changes a lead |
| `dispatcher/engine.py` | dispatch loop, dial protocol, lost-webhook reconciler |
| `dispatcher/resolver.py` | settles unknown outcomes (504, crash, lost webhook) by `request_id` lookup |
| `dispatcher/webhook.py` | HMAC-verified webhook receiver, `/status` |
| `dispatcher/provider.py` | HTTP client; classifies every POST outcome |
| `dispatcher/crashpoints.py` | env-var driven SIGKILL points for crash testing |
