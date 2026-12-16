#!/usr/bin/env python3
"""Local-only environment, synthetic data, recovery exercises and benchmarks."""
import argparse
import base64
import csv
import hashlib
import hmac
import json
import os
import platform
import re
import secrets
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
API = os.getenv("LEDGERCORE_API", "http://127.0.0.1:8080") + "/api/v1"
ENV = ROOT / ".env"
TOKEN_FILE = ROOT / "infrastructure/prometheus/token"
RUNS = ROOT / "benchmarks/runs"
ROLES = ("CUSTOMER", "OPS", "FRAUD", "ADMIN", "METRICS")


def settings():
    if not ENV.exists():
        raise SystemExit("Run python scripts/local.py init first.")
    return dict(line.split("=", 1) for line in ENV.read_text().splitlines() if line and not line.startswith("#"))


def token(subject, role, lifetime=3600):
    if role not in ROLES or not re.fullmatch(r"[A-Za-z0-9_.@-]{1,96}", subject):
        raise SystemExit("Use a valid local role and simulated subject.")

    def b64(value):
        return base64.urlsafe_b64encode(value).rstrip(b"=")

    header = b64(b'{"alg":"HS256","typ":"JWT"}')
    now = int(time.time())
    claims = b64(json.dumps({"sub": subject, "iss": "ledgercore-local", "aud": "ledgercore",
                             "iat": now, "exp": now + lifetime, "roles": [role]}).encode())
    message = header + b"." + claims
    signature = hmac.new(settings()["JWT_SECRET"].encode(), message, hashlib.sha256).digest()
    return (message + b"." + b64(signature)).decode()


def initialize():
    names = ["POSTGRES_PASSWORD", "JWT_SECRET", "LC_EVENT_SECRET", "GRAFANA_PASSWORD"] + [
        "DB_" + role + "_PASSWORD" for role in ("LEDGER", "LEDGER_RUNTIME", "TRANSACTION", "FRAUD", "AUDIT")]
    current = settings() if ENV.exists() else {}
    missing = [name for name in names if not current.get(name)]
    if missing:
        descriptor = os.open(ENV, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(descriptor, "a") as output:
            output.write("\n")
            output.writelines(f"{name}={secrets.token_urlsafe(36)}\n" for name in missing)
    # The service user inside Prometheus needs read access to this local scrape-only token.
    TOKEN_FILE.write_text(token("prometheus", "METRICS", 7 * 86400) + "\n")


def docker(*args, **options):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, text=True, **options)


def api(path, bearer, data=None, key=None, timeout=12):
    headers = {"Authorization": "Bearer " + bearer}
    body = None
    if data is not None:
        body = json.dumps(data).encode()
        headers.update({"Content-Type": "application/json", "Idempotency-Key": key})
    req = urllib.request.Request(API + path, data=body, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as response:
        payload = response.read()
        return json.loads(payload) if payload else None


def reconcile():
    report = api("/reconciliation/reports", token("local-ops", "OPS"))
    if report["discrepancies"] or report["customer_minor"] != report["cash_minor"]:
        raise RuntimeError(f"Financial invariant failed: {report}")
    return report


def seed(count, subject, key_prefix, opening=20_000_000):
    bearer = token("local-fixture-operator", "OPS")
    scope = hashlib.sha256(f"{subject}\n{key_prefix}".encode()).hexdigest()[:32]

    def create(index):
        return api("/accounts", bearer, {"currency": "USD", "openingMinor": opening, "owner": subject},
                   f"fixture:{scope}:{index}")["accountId"]

    with ThreadPoolExecutor(max_workers=8) as pool:
        return list(pool.map(create, range(count)))


def move(bearer, source, target, event_key, amount=125):
    movement = {"kind": "TRANSFER", "from": source, "to": target,
                "amountMinor": amount, "currency": "USD", "location": "US"}
    return api("/transactions", bearer, movement, event_key)["transactionId"]


def wait_transaction(bearer, identity, timeout=90):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            state = api("/transactions/" + identity, bearer)["state"]
            if state in {"COMPLETED", "FAILED", "REJECTED", "REVERSED", "REVIEW_REQUIRED"}:
                return state
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(.25)
    raise TimeoutError("Transaction remained unresolved: " + identity)


def query(database, statement):
    return docker("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", database,
                  "-XAt", "-v", "ON_ERROR_STOP=1", "-c", statement, capture_output=True).stdout.strip()


def publish(topic, key, envelope):
    if topic not in {"lc.created.v1", "lc.evaluate.v1", "lc.decision.v1", "lc.approved.v1",
                     "lc.result.v1", "lc.reverse.v1", "lc.lifecycle.v1"}:
        raise SystemExit("Only local workflow topics are supported by replay.")
    uuid.UUID(key)
    signature = hmac.new(settings()["LC_EVENT_SECRET"].encode(),
                         f"{topic}\n{key}\n{envelope}".encode(), hashlib.sha256).digest()
    proof = base64.urlsafe_b64encode(signature).rstrip(b"=").decode()
    docker("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
           "--bootstrap-server", "kafka:9092", "--topic", topic,
           "--property", "parse.headers=true", "--property", "parse.key=true", "--property", "key.separator=|",
           input="lc-signature:" + proof + "\t" + key + "|" + envelope + "\n", capture_output=True)


def replay(event_id):
    identity = str(uuid.UUID(event_id))
    for database in ("transaction", "ledger", "fraud"):
        record = query(database, "SELECT json_build_object('topic',topic,'key',transaction_id,'body',body) "
                       f"FROM outbox WHERE event_id='{identity}'")
        if record:
            event = json.loads(record)
            publish(event["topic"], event["key"], event["body"])
            return
    raise RuntimeError("Event was absent from retained outboxes.")


def dead_letter_head():
    offsets = docker("exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                     "--bootstrap-server", "kafka:9092", "--topic", "lc.dead.v1",
                     "--time", "-1", capture_output=True).stdout
    return sum(int(line.rsplit(":", 1)[1]) for line in offsets.splitlines() if line.startswith("lc.dead.v1:"))


def chaos(scenario, duration):
    if API != "http://127.0.0.1:8080/api/v1":
        raise SystemExit("Chaos experiments require the local Compose gateway.")
    run = "chaos-" + uuid.uuid4().hex[:12]
    bearer = token(run, "CUSTOMER")
    source, target = seed(2, run, run)
    before = reconcile()
    first = move(bearer, source, target, run + "-baseline")
    if wait_transaction(bearer, first) != "COMPLETED":
        raise RuntimeError("Baseline did not complete.")
    elapsed = time.monotonic()
    admitted = []
    submission_errors = 0
    disabled = scenario if scenario in {"ledger", "fraud", "redis", "postgres", "kafka", "transaction", "audit"} else None
    dead_before = dead_letter_head() if scenario == "poison" else None
    if disabled:
        docker("stop", "-t", "0", disabled)
    try:
        if scenario == "poison":
            publish("lc.approved.v1", str(uuid.uuid4()), "{malformed")
        if scenario == "duplicate":
            identity = query("transaction", f"SELECT event_id FROM outbox WHERE transaction_id='{uuid.UUID(first)}' "
                             "AND topic='lc.approved.v1'")
            replay(identity)
        count = max(1, min(duration * 4, 80))
        for index in range(count):
            key = f"{run}-{index}"
            try:
                move(bearer, source, target, key)
            except (OSError, urllib.error.URLError):
                submission_errors += 1
            admitted.append(key)
            time.sleep(.25)
    finally:
        if disabled:
            docker("start", disabled)
    deadline = time.monotonic() + 120
    for key in admitted:
        while True:
            try:
                identity = move(bearer, source, target, key)
                break
            except (OSError, urllib.error.URLError):
                if time.monotonic() > deadline:
                    raise
                time.sleep(1)
        state = wait_transaction(bearer, identity, max(1, deadline - time.monotonic()))
        if state != "COMPLETED":
            raise RuntimeError(f"Movement {identity} ended in {state}.")
    expected = 125 * (len(admitted) + 1)
    actual = int(api(f"/accounts/{target}/balance", bearer)["balanceMinor"])
    remaining = int(api(f"/accounts/{source}/balance", bearer)["balanceMinor"])
    after = reconcile()
    if actual - 20_000_000 != expected or remaining != 20_000_000 - expected:
        raise RuntimeError("Exact-once balance check failed.")
    if after["customer_minor"] != before["customer_minor"]:
        raise RuntimeError("Customer funds changed during the transfer experiment.")
    if dead_before is not None:
        while dead_letter_head() <= dead_before:
            if time.monotonic() >= deadline:
                raise RuntimeError("Poison event did not arrive in the dead-letter topic.")
            time.sleep(1)
    print(json.dumps({"scenario": scenario, "recoveredSeconds": round(time.monotonic()-elapsed,3),
                      "submissionErrors": submission_errors, "completed": len(admitted)+1, "report": after}, indent=2))


def benchmark(args):
    if args.accounts < 2 or args.rate < 1 or args.seconds < 1 or args.drain < 0:
        raise SystemExit("Use positive rate and duration, two or more accounts, and nonnegative drain.")
    run = "bench-" + uuid.uuid4().hex[:12]
    owner = run
    accounts = seed(args.accounts, owner, run, 1_000_000_000)
    before = reconcile()
    started = time.monotonic()
    started_wall = datetime.now(timezone.utc).isoformat()
    extra = {"TOKEN": token(owner, "CUSTOMER"), "ACCOUNTS": ",".join(accounts),
             "RUN_ID": run, "RATE": str(args.rate), "SECONDS": str(args.seconds), "MODE": args.mode}
    try:
        execution = docker("run", "--rm", "-T", *[arg for name in extra for arg in ("-e", name)],
                           "k6", "run", "--quiet", "/scripts/transfers.js",
                           capture_output=True, env=os.environ | extra)
        raw = json.loads(execution.stdout.strip().splitlines()[-1])
    except subprocess.CalledProcessError as error:
        raise RuntimeError("k6 run failed. Check the container output and stack.") from error

    submission_seconds = time.monotonic()-started
    after_load_wall = datetime.now(timezone.utc).isoformat()

    def cohort():
        row = query("transaction", f"""
            SELECT row_to_json(summary) FROM (
              SELECT count(*) AS admitted_unique,count(*) FILTER(WHERE state='COMPLETED') AS completed,
                count(*) FILTER(WHERE state='COMPLETED' AND modified_at <= '{after_load_wall}'::timestamptz)
                  AS completed_before_drain,
                count(*) FILTER(WHERE state IN ('FAILED','REJECTED')) AS failed,
                count(*) FILTER(WHERE state IN ('RISK_PENDING','PROCESSING','REVIEW_REQUIRED')) AS pending,
                percentile_cont(ARRAY[0.5,0.95,0.99]) WITHIN GROUP (
                    ORDER BY extract(epoch FROM (modified_at-created_at))*1000)
                    FILTER (WHERE state='COMPLETED') AS latency_ms
              FROM transfers WHERE owner_id='{owner}'
            ) summary""")
        return json.loads(row)

    initial_cohort = cohort()
    final = initial_cohort
    deadline = time.monotonic()+args.drain
    while final["pending"] and time.monotonic() < deadline:
        time.sleep(1)
        final = cohort()
    drained_seconds = time.monotonic()-started
    after = reconcile()
    if before["customer_minor"] != after["customer_minor"]:
        raise RuntimeError("Transfer benchmark changed total customer funds.")
    stats = docker("ps", "--format", "json", capture_output=True).stdout
    images = docker("images", "--format", "json", capture_output=True).stdout
    counters = raw.get("metrics", {})
    offered = counters.get("submissions_offered", {}).get("values", {})
    accepted = counters.get("submissions_accepted", {}).get("values", {})
    requested_window = args.seconds if args.mode not in {"ramp","spike"} else args.seconds + (1 if args.mode == "spike" else args.seconds) + 1
    summary = {"run": run, "startedUtc": started_wall, "workload": args.mode, "requestedRate": args.rate,
               "accounts": args.accounts, "configuredSeconds": requested_window, "generatorWallSeconds": submission_seconds,
               "host": {"platform": platform.platform(), "cpu": platform.processor(), "logicalCores": os.cpu_count()},
               "images": images.splitlines(), "services": stats.splitlines(),
               "drainWallSeconds": drained_seconds,
               "settings": {k: v for k, v in settings().items() if k in {
                   "KAFKA_PARTITIONS","CONSUMER_THREADS","DB_POOL","OUTBOX_INTERVAL_MS"}},
               "offered": offered, "acceptedResponses": accepted, "atGeneratorExit": initial_cohort,
               "final": final, "completedPerConfiguredSecond": final["completed_before_drain"]/requested_window,
               "reconciliation": after, "k6": raw}
    RUNS.mkdir(parents=True, exist_ok=True)
    path = RUNS / (run + ".json")
    path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(path)
    print(json.dumps({k: summary[k] for k in ("offered","acceptedResponses","final","completedPerConfiguredSecond")}, indent=2))


def export_csv():
    with (RUNS / "summary.csv").open("w", newline="", encoding="utf-8") as target:
        writer = csv.writer(target)
        writer.writerow(["run","mode","target_rate","http_offered","http_202","completed",
                         "completed_before_drain","p50_ms","p95_ms","p99_ms","pending","failed"])
        for path in sorted(RUNS.glob("bench-*.json")):
            run = json.loads(path.read_text(encoding="utf-8"))
            final = run["final"]
            writer.writerow([run["run"],run["workload"],run["requestedRate"],run["offered"].get("count",0),
                             run["acceptedResponses"].get("count",0),final["completed"],
                             final["completed_before_drain"],*(final["latency_ms"] or ["","",""]),
                             final["pending"],final["failed"]])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("init","build","infra","reconcile","export"):
        commands.add_parser(name)
    up = commands.add_parser("up")
    up.add_argument("--demo",action="store_true")
    reset = commands.add_parser("reset")
    reset.add_argument("--destroy-local-data",action="store_true",required=True)
    mint = commands.add_parser("token")
    mint.add_argument("subject")
    mint.add_argument("role",choices=ROLES)
    data = commands.add_parser("seed")
    data.add_argument("--accounts",type=int,default=8)
    data.add_argument("--subject",default="synthetic")
    data.add_argument("--transfers",type=int,default=0)
    redrive = commands.add_parser("replay")
    redrive.add_argument("event_id")
    failure = commands.add_parser("chaos")
    failure.add_argument("scenario",choices=["ledger","fraud","redis","postgres","kafka","transaction","audit","duplicate","poison"])
    failure.add_argument("--seconds",type=int,default=5)
    bench = commands.add_parser("benchmark")
    bench.add_argument("--rate",type=int,default=100)
    bench.add_argument("--seconds",type=int,default=30)
    bench.add_argument("--accounts",type=int,default=100)
    bench.add_argument("--drain",type=int,default=120)
    bench.add_argument("--mode",choices=["steady","ramp","spike","stress","duplicate","contention"],default="steady")
    args = parser.parse_args()
    match args.command:
        case "init": initialize()
        case "infra": docker("up","-d","postgres","kafka","redis")
        case "build": docker("--profile","demo","build")
        case "up": docker(*(["--profile","demo"] if args.demo else []),"up","-d","--build")
        case "reset": docker("--profile","demo","down","--volumes")
        case "token": print(token(args.subject,args.role))
        case "reconcile": print(json.dumps(reconcile(),indent=2))
        case "replay": replay(args.event_id)
        case "export": export_csv()
        case "chaos": chaos(args.scenario,args.seconds)
        case "benchmark": benchmark(args)
        case "seed":
            if args.accounts < 2 or args.transfers < 0:
                raise SystemExit("Use two or more accounts and a nonnegative transfer count.")
            identities = seed(args.accounts,args.subject,"sample")
            bearer = token(args.subject,"CUSTOMER")
            transfers = [move(bearer,identities[i%len(identities)],identities[(i+1)%len(identities)],f"sample-{i}")
                         for i in range(args.transfers)]
            print(json.dumps({"synthetic":True,"subject":args.subject,"accounts":identities,"transactions":transfers},indent=2))


if __name__ == "__main__":
    main()
