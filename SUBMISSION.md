# Submission

## Candidate
- **Name:** Garvit Bhatt
- **Assignment chosen:** B (Workflow): durable campaign dispatcher
- **Time spent (honest estimate):** 5 hours (1-2 hrs Understanding problem and designing architecture 1 hrs actual code designing and writing , 1-2 hrs polishing and running tests  )

## How to run
```bash
# setup (repo root, clean clone)
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# terminal 1: mock carrier (add --seed N for an unseen seed, --speed 1200 for a faster clock)
cd assignment-b-workflow && python -m mock_telephony

# terminal 2: dispatcher. Runs until every lead is final, then writes final_state.csv
cd solution && python -m dispatcher        # or from anywhere: python solution/run_dispatcher.py

# tests (about 2 s, no mock needed)
cd solution && python -m pytest

# kill -9 test against the real mock (starts its own mock, kills and restarts the dispatcher)
cd solution && python scripts/chaos_run.py --seed 123 --speed 1200 --kills 5
```
- `final_state.csv` and `dispatcher.db` are written to the **directory you run the command from**
  (override with `--output` / `--db`).
- After a `kill -9`, run the same command again: it resumes from `dispatcher.db`.
- If the mock was restarted (new provider run), the old DB is archived automatically and the
  run starts fresh. `--reset` forces this.

## Design

![Architecture diagram (hand-drawn)](solution/docs/architecture.png)

*My hand-drawn architecture: the dispatch loop, the webhook receiver and the checker
(reconciler) all read and write one SQLite file, and talk to the phone provider.*

**One process, one SQLite file.** An asyncio service holds a dispatch loop, a webhook receiver
(FastAPI, same event loop), and a reconciler. All state lives in `dispatcher.db`
(WAL mode, `synchronous=FULL`). Nothing important is kept only in memory, so `kill -9` at any
line loses nothing.

```
                 +---------------------------+
                 |  SQLite file (the truth)  |
                 |  leads | calls | dnd      |
                 +---------------------------+
                   ^          ^           ^
        reads/     |          |           | reads/writes
        writes     |          | writes    |
        intent     |          | result    |
 +----------------+ |   +-----+-------+  ++-----------+
 | Dispatch loop  | |   | Webhook     |  | Reconciler |
 +-------+--------+ |   | receiver    |  +-----+------+
         | POST call|   +------^------+        | GET call by request_id
         v          |          | result        v
 +------------------+----------+---------------+--------+
 |            Telephony provider (mock carrier)          |
 +--------------------------------------------------------+
```

**Write-ahead intent (the at-most-once guarantee).** Before any POST, `Store.reserve()` checks
every rule *and* inserts a `calls` row in state `intent`, in one `BEGIN IMMEDIATE` transaction.
Only after that commit do we call the provider. The row's key is deterministic:
`request_id = "<campaign>:<lead>:<attempt_no>"`. So a crash anywhere after the commit leaves
a row that says "we may have dialled this"; on restart we ask the provider about that exact
`request_id` instead of dialling again. The provider treats a repeated `request_id` as a replay
(200, no rule checks), so even re-sending the POST is safe.

**Rules are enforced by the database, not just by code.**
- R3: partial unique index `one_open_call_per_phone ON calls(phone) WHERE state IN ('intent','accepted')`.
  A second open call to a phone cannot be inserted, even by a buggy code path or a second worker.
- R4: `UNIQUE(campaign_id, lead_id, attempt_no)`.
- R2: `reserve()` counts open calls (`intent` + `accepted`) per tenant inside the same transaction
  as the insert, so the limit is shared across the tenant's campaigns and cannot be raced.

**Unknown means occupied.** A call whose outcome is unknown (504, timeout, crash) stays
`intent`/`accepted`, so it keeps holding its tenant slot and its phone lock until resolved.
We would rather dial slower than risk R2/R3.

**One place changes a lead after a call ends:** `results.apply_result()`. The webhook handler,
the reconciler and crash recovery all call it. It is idempotent (an already-ended call is a
no-op, so duplicate webhooks are harmless) and runs in one transaction: update the call, decide
the lead's next state (`scheduling.decide_next`), propagate DND to other pending leads with the
same phone. The webhook replies 2xx only **after** that commit, so a crash before the commit
makes the provider redeliver.

**Scheduling is pure functions** in `scheduling.py` (window maths, next opening, retry delay,
callback time, priority), driven by the provider's simulated clock. They take a time as an
argument, so tests use a fake clock and never wait.
Priority order: callbacks (class 0) < retries (class 1) < fresh leads (class 2), then due time.

### Lead state machine
```mermaid
stateDiagram-v2
    [*] --> pending : seeded from CSV

    pending --> active : reserve() wrote an intent row (all rules passed)
    active --> active : POST accepted, waiting for the result

    active --> pending : not placed (503 / connection error): intent voided, attempt not counted
    active --> pending : ended no_answer / busy / failed, attempts < 3 (due after 60 / 60 / 15 min)
    active --> pending : ended completed + callback_requested, attempts < 3 (due at callback_at)

    active --> completed : disposition interested / not_interested / wrong_number / dnd
    active --> exhausted : ended without a terminal disposition and attempts = 3

    pending --> dnd_blocked : another lead with the same phone got "dnd"

    completed --> [*]
    exhausted --> [*]
    dnd_blocked --> [*]
```
Precedence at the end is `completed > exhausted > dnd_blocked`: a lead that already reached
`completed` or `exhausted` is never overwritten by DND propagation (only `pending` leads are).

### A single call's lifecycle (what survives a crash)
```mermaid
stateDiagram-v2
    [*] --> intent : committed BEFORE the POST
    intent --> accepted : 200 / 201
    intent --> voided : 503 / connect error (provider never placed it)
    intent --> intent : 504 / timeout / crash: unknown, ask provider by request_id
    accepted --> ended : webhook OR reconciler poll (same apply_result)
    intent --> ended : lookup shows the call already ended
    ended --> [*]
    voided --> [*]
```

### How we tell the provider's replies apart
| Reply to our POST | Meaning | What we do |
|---|---|---|
| 201 / 200 | placed (or replayed) | mark `accepted`, wait for the result |
| 503, connection refused | provider did **not** place it | void the intent, not an attempt, short cooldown, retry |
| 504, read timeout, other 5xx | **unknown** | keep the intent; `GET /v1/calls?request_id=`: found -> adopt, 404 -> void, error -> retry later |
| 400 / 409 / 422 / 429 | we broke a rule (should never happen) | log loudly, long cooldown, never probe |

Separately, the **result webhook** carries `status` (completed / no_answer / busy / failed) and
`disposition` (interested / not_interested / callback_requested / wrong_number / dnd).
"Customer said try again later" is a *disposition* (`callback_requested` + `callback_at`);
"the carrier could not connect it" is a *status* (`busy`, `no_answer`, `failed`) or a 503.

### Lost webhooks
The reconciler polls every call that has been open longer than 120 simulated seconds
(every 60 sim s) with `GET /v1/calls?request_id=` and feeds the `result` it finds into the
same `apply_result()`. Startup runs the same sweep over every unresolved call.

### Two dispatchers (stretch)
Several processes can share the DB. Each call row has an `owner`; each worker heart-beats into a
`workers` table. A worker never voids another *live* worker's intent; it only cleans up a
worker that stopped heart-beating. A startup `flock` stops two processes from using the same
worker id. The unique indexes above are what actually keep it safe; the owner check just
avoids wasted work.

## Decisions & assumptions
Places where the spec did not decide, and the call I made:
- **SQLite state machine, not Temporal:** one file and no extra server for the grader; the
  guarantees (write-ahead intent, unique indexes, idempotent apply) are easy to point at in code.
- **An unknown outcome (504, timeout, crash) keeps its tenant slot and phone locked** until
  resolved. We dial slower rather than risk breaking R2/R3.
- **Never probe the provider with a speculative call:** every rejected rule is recorded as a
  violation, so a probe would itself be a violation.
- **Closing margin of 15-45 sim seconds before the window ends** (`min(45, max(15, 0.03*speed))`):
  a POST sent just before close can reach the provider after it. Capped below 60 s because
  callbacks are minute-aligned and the provider tolerates 120 s skew.
- **DND blocks only `pending` leads:** keeps the `completed > exhausted > dnd_blocked` precedence.
- **Webhook replies:** 200 for unknown or duplicate calls (so the provider stops redelivering),
  401 for a bad signature, 400 for bad JSON.

## Failure modes considered
- **Crash between "decided to dial" and "POST sent":** intent row exists; on restart the
  resolver asks the provider by `request_id`. Not found -> void and retry; found -> adopt.
- **Crash after the provider accepted, before we stored it:** same lookup finds the call.
- **Crash after the result was applied but before the webhook reply:** provider redelivers;
  `apply_result` sees an already-ended call and does nothing.
- **Webhook arrives before the 201:** handled; the intent row is adopted by `request_id`, and
  the later 201 is a no-op.
- **Duplicate webhooks:** idempotent apply.
- **Lost webhooks:** reconciler poll plus startup sweep.
- **504 (a call that takes real seconds):** unknown stays occupied; resolved by lookup.
- **Webhook with a bad signature or bad JSON:** 401 / 400, never touches the DB.
- **Two live workers:** DB unique indexes; owner check on voiding; heartbeat-based takeover.
- **Restart after finishing:** produces an identical CSV.
- **Stale DB from an older mock run:** detected by the provider's `real_epoch`, archived.
- **Output location:** CSV and DB follow the working directory (documented above).

## Testing
118 tests, about 2 s, none wait on the mock (`cd solution && python -m pytest`).
- **Scheduling (fake clock):** window open/close edges, regulatory window intersection, next
  opening across days, closing margin, retry delays (60/60/15), callback time, priority order
  (callback < retry < fresh), decide_next for every status/disposition.
- **Store rules on real SQLite:** tenant limit shared across campaigns, same phone in two
  campaigns, DND, attempts cap, priority order inside `reserve()`, void/accept.
- **Webhook:** signature (incl. non-ASCII), bad JSON, duplicate, unknown call, reply-after-commit.
- **Dial protocol (scripted provider):** 201, 503, connect error, 504 then found / missing,
  rejection, webhook-before-201.
- **Full-system simulation:** a fake carrier that enforces R1-R9 and counts violations, with
  injected 503/504/lost/duplicate webhooks and crashes at random points, 1-3 workers, many seeds.
- **Real OS processes:** two dispatcher processes on one DB.
- **Mutation checks (by hand):** I planted bugs (tenant limit ignored, retry delay dropped,
  504 treated as "not placed", callbacks not prioritised, void ignoring ownership, dead workers
  never reclaimed) and confirmed the tests fail.
- **Chaos against the real mock:** `scripts/chaos_run.py` does `kill -9` at random times and at
  named crash points (`after_intent`, `after_post`, `result_in_txn`, ...), also with 2 workers.
  Passes only if `violation_count == 0` and the CSV equals `/admin/leads`.
- **Not tested:** real network partitions, a Postgres backend, runs longer than the 200-lead
  fixture, Windows.

## Results
Run: `python scripts/chaos_run.py --seed 123 --speed 1200 --kills 5` (real mock, failures on,
5 x `kill -9` at different simulated times, restarted after each):
```
workers=1 launches=6 (5 random kills + 0 injected) rows=200/200 mismatches=0 violation_count=0
violations_by_type={}  max_concurrency={'acme_insurance': 4, 'zen_retail': 3}
callback_lateness={'count': 53, 'p50': 0.2, 'p90': 9.3, 'max': 33.2} (minutes)
webhooks={'delivered': 433, 'duplicates': 35, 'lost': 10, 'connect_errors': 22}  calls_total=408
PASS
```
- 200/200 leads final, CSV identical to `/admin/leads`, 0 violations, tenant limits never exceeded.
- Other batches I ran, all passing the same check: 600x / 1200x / 2400x, rapid back-to-back
  kills, 2 workers, failure scale 2, 44 injected crash points with
  2 workers, and a clean (no-kill) run.

Raw `/admin/report` from a separate run on an unseen seed, default 600x clock
(`python -m mock_telephony --seed 2026`), dispatcher killed with `kill -9` three times
(at sim 22:08, 01:28 and 04:48) and restarted each time with the same command. It finished
by itself (exit 0); `final_state.csv` had 200 rows and matched `/admin/leads` exactly.
```json
{
  "sim_now": "2026-11-13T17:37:55.890684+05:30",
  "calls_total": 423,
  "calls_active": 0,
  "calls_by_status": {"busy": 58, "completed": 220, "no_answer": 116, "failed": 29},
  "violation_count": 0,
  "violations_by_type": {},
  "violations": [],
  "max_concurrency_seen": {"acme_insurance": 4, "zen_retail": 3},
  "callback_lateness_minutes": {"count": 71, "p50": 0.1, "p90": 6.1, "max": 10.8},
  "webhooks": {"delivered": 442, "duplicates": 31, "lost": 12}
}
```

## If I had another day
1. **Callback lateness:** it is capacity-bound (measured p90 vs tenant limit: 2 -> 4.5 min,
   3 -> 2.5, 4 -> 1.7, 6 -> 0.3). I tried holding slots for imminent callbacks; it gave no
   improvement, so I removed it. A `kill -9` outage that straddles a window close can still add
   many hours to a callback. Next: reconcile first at startup to fix that case.
2. **Quarantine before voiding on a 404.** If a provider places a call *after* our timeout and
   then returns 404 to our lookup, we would void the intent and could dial again. The provider
   in this assignment does not do this, but a real carrier might. The fix is to wait longer
   before treating a 404 as "never placed".
3. **Validate windows at load time** and fail fast on a campaign window that can never open
   (for example empty `days`); today such a lead would wait forever.
4. **Worker liveness across machines.** Heartbeats use wall-clock time, which assumes workers
   share a machine's clock, and the startup lock (`fcntl`) is Unix-only. Move liveness into
   the database's own clock or a lease, and use a portable lock.
5. **Structured logs and metrics** beyond `/status`.
6. **At 1M leads/day across 50 tenants:** move SQLite to Postgres with `SELECT ... FOR UPDATE
   SKIP LOCKED` per tenant, keep the same unique-index guarantees, shard the dispatch loop by
   tenant (the concurrency limit is per tenant, so tenants are independent), batch the
   reconciler by `request_id`, and put the webhook receiver behind a queue so a DB slowdown
   does not cause provider redeliveries.
