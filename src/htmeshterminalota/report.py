"""Result tracking and final report generation."""

import json
import os
import time
from dataclasses import dataclass

REPORT_DIR = "reports"


@dataclass
class DeviceResult:
    address: str
    name: str = ""
    status: str = "pending"  # pending, not_found, in_progress, done, failed
    error: str = ""
    started_at: float | None = None
    finished_at: float | None = None

    def to_dict(self):
        duration = None
        if self.started_at is not None and self.finished_at is not None:
            duration = round(self.finished_at - self.started_at, 1)
        return {
            "address": self.address,
            "name": self.name,
            "status": self.status,
            "error": self.error,
            "duration_s": duration,
        }


def print_report_table(results):
    print("\n=== OTA Report ===")
    header = f"{'Address':<20}{'Name':<20}{'Status':<12}{'Duration':<10}Error"
    print(header)
    print("-" * len(header))
    for r in results:
        d = r.to_dict()
        duration = f"{d['duration_s']}s" if d["duration_s"] is not None else "-"
        print(f"{r.address:<20}{r.name or '-':<20}{r.status:<12}{duration:<10}{r.error}")
    print("-" * len(header))

    done = sum(1 for r in results if r.status == "done")
    failed = sum(1 for r in results if r.status == "failed")
    not_found = sum(1 for r in results if r.status == "not_found")
    print(f"Total: {len(results)}  Done: {done}  Failed: {failed}  Not found: {not_found}")


def save_report_json(results, config_path):
    os.makedirs(REPORT_DIR, exist_ok=True)
    path = os.path.join(REPORT_DIR, f"report_{time.strftime('%Y%m%d_%H%M%S')}.json")
    payload = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "config": config_path,
        "devices": [r.to_dict() for r in results],
    }
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    print(f"\nReport written to {path}")
    return path
