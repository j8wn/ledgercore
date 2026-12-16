#!/usr/bin/env python3
"""Emit a deterministic, explicitly synthetic labeled history as CSV."""
import argparse
import csv
import random
import sys
from datetime import datetime, timedelta, timezone

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--rows", type=int, default=10000)
parser.add_argument("--seed", type=int, default=8142)
args = parser.parse_args()
rng = random.Random(args.seed)
writer = csv.writer(sys.stdout)
writer.writerow(["synthetic", "timestamp", "sender", "recipient", "amount_minor", "location", "label", "pattern"])
clock = datetime(2025, 1, 1, tzinfo=timezone.utc)
incident_remaining = 0
for index in range(args.rows):
    clock += timedelta(seconds=rng.randint(4, 60))
    if not incident_remaining and rng.random() < .007:
        incident_remaining = rng.randint(5, 14)
        incident_owner = rng.randrange(1000)
    fraud = bool(incident_remaining)
    if fraud:
        incident_remaining -= 1
        writer.writerow([True, clock.isoformat(), incident_owner, 10000+rng.randrange(200),
                         rng.randint(1500, 2000000), rng.choice(["US", "GB", "JP"]), 1, "recipient_fanout"])
    else:
        owner = rng.randrange(1000)
        writer.writerow([True, clock.isoformat(), owner, owner//8 * 8+rng.randrange(8),
                         1+int(rng.lognormvariate(7.4, 1.1)), "US" if rng.random() < .992 else "CA", 0, "routine"])
