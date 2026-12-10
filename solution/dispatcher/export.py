"""final_state.csv writer. Written to a temp file and renamed, so a crash can never leave a
half-written output file."""
from __future__ import annotations

import csv
import os

from .store import Store

HEADER = ["campaign_id", "lead_id", "final_state", "attempts", "last_status", "last_disposition"]


def write_final_state(store: Store, path: str) -> int:
    rows = store.export_rows()
    tmp = f"{path}.{os.getpid()}.tmp"      # unique: several workers may finish together
    with open(tmp, "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(HEADER)
        for r in rows:
            w.writerow([r["campaign_id"], r["lead_id"], r["state"], r["attempts"],
                        r["last_status"], r["last_disposition"]])
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    return len(rows)
