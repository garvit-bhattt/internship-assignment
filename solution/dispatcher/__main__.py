"""Entry point:  python -m dispatcher [--fixtures ...] [--provider http://127.0.0.1:8099]

Startup sequence (the same on a first start and after a kill -9):
  1. Ask the provider for its clock; build a local SimClock from it.
  2. Open the database. If it belongs to a different provider run, archive it and start fresh.
  3. Seed leads (INSERT OR IGNORE: never resets progress).
  4. Start the webhook server, then settle every unresolved call with the provider.
  5. Run the dispatch loop + reconciler until every lead is final.
  6. Write final_state.csv and cross-check it against the provider's /admin/leads.
"""
from __future__ import annotations

import argparse
import asyncio
import fcntl
import logging
import os
import sys
import time
from datetime import datetime

import uvicorn

from .clock import SimClock
from .config import load_config, load_leads
from .engine import Dispatcher, Reconciler, heartbeat_loop
from .export import write_final_state
from .provider import Provider
from .scheduling import default_close_margin
from .resolver import Resolver
from .store import Store
from .webhook import create_app

log = logging.getLogger("dispatcher")
HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_FIXTURES = os.path.join(HERE, "..", "..", "assignment-b-workflow", "fixtures", "campaigns.json")


def parse_args(argv=None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(prog="python -m dispatcher", description="Durable campaign dispatcher")
    ap.add_argument("--fixtures", default=DEFAULT_FIXTURES)
    ap.add_argument("--provider", default="http://127.0.0.1:8099", help="telephony provider base URL")
    ap.add_argument("--db", default="dispatcher.db", help="SQLite state file")
    ap.add_argument("--output", default="final_state.csv")
    ap.add_argument("--host", default="127.0.0.1", help="webhook server bind host")
    ap.add_argument("--port", type=int, default=8200, help="webhook server port")
    ap.add_argument("--public-url", default=None,
                    help="base URL the provider uses to reach us (default http://HOST:PORT)")
    ap.add_argument("--close-margin", type=float, default=None,
                    help="sim seconds before window close in which we stop starting calls "
                         "(default: 0.03*speed, between 15 and 45)")
    ap.add_argument("--place-timeout", type=float, default=1.0,
                    help="real seconds to wait for POST /v1/calls before treating it as unknown")
    ap.add_argument("--worker-id", default=None,
                    help="name of this process when several share one database (default: w<port>; "
                         "must be unique among live processes)")
    ap.add_argument("--worker-stale", type=float, default=5.0,
                    help="real seconds without a heartbeat before other workers may clean up "
                         "this worker's unresolved calls")
    ap.add_argument("--reset", action="store_true", help="discard saved state and start from scratch")
    ap.add_argument("--log-level", default="INFO")
    return ap.parse_args(argv)


def open_store(path: str, run_id: str, reset: bool, worker_id: str = "solo",
               stale_after_s: float = 5.0) -> Store:
    """Open the state DB, starting fresh if it was written against a different provider run.

    `run_id` is the provider's real_epoch: it changes whenever the mock restarts, which wipes the
    provider's memory, so any state we kept about its calls would be fiction."""
    def archive(suffix: str) -> None:
        for ext in ("", "-wal", "-shm"):
            if os.path.exists(path + ext):
                os.replace(path + ext, f"{path}.{suffix}{ext}")

    if os.path.exists(path):
        if reset:
            archive("reset")
        else:
            store = Store(path, worker_id, stale_after_s)
            saved = store.get_meta("provider_run_id")
            if saved in (None, run_id):
                return store
            store.close()
            log.warning("database belongs to a different provider run (%s != %s): archiving it", saved, run_id)
            archive(f"stale-{int(time.time())}")
    return Store(path, worker_id, stale_after_s)


async def wait_for_provider(provider: Provider, timeout_s: float = 60.0) -> dict:
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            return await provider.get_clock()
        except Exception as e:  # provider not up yet
            if time.monotonic() > deadline:
                raise SystemExit(f"provider not reachable at {provider.base_url}: {e}")
            await asyncio.sleep(0.5)


async def self_check(provider: Provider, store: Store) -> bool:
    """Compare our result with the provider's own view (/admin/leads) and print its report."""
    try:
        expected = {(r["campaign_id"], r["lead_id"]): r for r in await provider.admin_leads()}
        report = await provider.admin_report()
    except Exception as e:
        log.warning("self-check skipped: %s", e)
        return True
    bad = 0
    for r in store.export_rows():
        e = expected.get((r["campaign_id"], r["lead_id"]))
        got = (r["state"], r["attempts"], r["last_status"], r["last_disposition"])
        want = (e["expected_state"], e["attempts"], e["last_status"], e["last_disposition"]) if e else None
        if got != want:
            bad += 1
            log.error("MISMATCH %s/%s ours=%s provider=%s", r["campaign_id"], r["lead_id"], got, want)
    log.info("provider report: violation_count=%s violations_by_type=%s max_concurrency=%s "
             "callback_lateness=%s webhooks=%s calls_total=%s",
             report["violation_count"], report["violations_by_type"], report["max_concurrency_seen"],
             report["callback_lateness_minutes"], report["webhooks"], report["calls_total"])
    log.info("self-check: %d mismatches vs /admin/leads, %d violations",
             bad, report["violation_count"])
    return bad == 0 and report["violation_count"] == 0


async def amain(args: argparse.Namespace) -> int:
    cfg = load_config(args.fixtures)
    provider = Provider(args.provider, place_timeout_s=args.place_timeout)
    info = await wait_for_provider(provider)
    clock = SimClock(datetime.fromisoformat(info["sim_epoch"]).timestamp(),
                     float(info["real_epoch"]), float(info["speed"]))
    margin_s = args.close_margin if args.close_margin is not None else default_close_margin(clock.speed)
    worker_id = args.worker_id or f"w{args.port}"
    # Several workers may start at once: serialise "open / maybe archive / seed" between them.
    with open(args.db + ".lock", "w") as lockfile:
        fcntl.flock(lockfile, fcntl.LOCK_EX)
        store = open_store(args.db, repr(info["real_epoch"]), args.reset, worker_id, args.worker_stale)
        store.set_meta("provider_run_id", repr(info["real_epoch"]))
        added = store.seed_leads(load_leads(cfg))
        store.heartbeat()
        if added and os.path.exists(args.output):
            os.remove(args.output)      # a fresh run must not leave a previous run's result looking current
    log.info("started: worker=%s speed=%sx margin=%ss leads_seeded=%d (%s)", worker_id, clock.speed,
             margin_s, added, "fresh database" if added else "resuming from saved state")

    callback_url = f"{(args.public_url or f'http://{args.host}:{args.port}').rstrip('/')}/webhooks/telephony"
    holder: dict[str, Dispatcher] = {}
    wake = lambda: holder["d"].wake.set() if "d" in holder else None  # noqa: E731
    resolver = Resolver(store, provider, cfg, clock, margin_s, on_change=wake)
    dispatcher = Dispatcher(cfg, store, provider, clock, resolver, callback_url, margin_s)
    holder["d"] = dispatcher
    reconciler = Reconciler(store, resolver, clock, dispatcher.in_flight)

    app = create_app(store, cfg, clock, margin_s, on_change=wake)
    server = uvicorn.Server(uvicorn.Config(app, host=args.host, port=args.port, log_level="warning"))
    stop = asyncio.Event()
    server_task = asyncio.create_task(server.serve())
    server_task.add_done_callback(lambda _: stop.set())
    while not server.started:
        if server_task.done():
            raise SystemExit(f"webhook server failed to start on {args.host}:{args.port}")
        await asyncio.sleep(0.02)

    # Crash recovery: settle every call that was unresolved when we last stopped.
    settled = await reconciler.sweep(min_age_sim_s=0)
    log.info("recovery: %d unresolved calls settled, %d still open", settled, len(store.unresolved_calls()))

    tasks = [asyncio.create_task(dispatcher.run(stop)), asyncio.create_task(reconciler.run(stop)),
             asyncio.create_task(heartbeat_loop(store, stop))]
    await stop.wait()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    server.should_exit = True
    await server_task

    if not store.all_final():
        log.warning("stopped before all leads were final; state is saved, restart to continue")
        return 1
    store.unregister()
    n = write_final_state(store, args.output)
    log.info("wrote %s (%d leads)", args.output, n)
    ok = await self_check(provider, store)
    await provider.aclose()
    return 0 if ok else 2


def main() -> None:
    args = parse_args()
    logging.basicConfig(level=args.log_level.upper(),
                        format="%(asctime)s %(levelname)-7s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    sys.exit(asyncio.run(amain(args)))


if __name__ == "__main__":
    main()
