#!/usr/bin/env python3
"""Render the saved benchmark measurements to a single offline HTML chart."""
import html
import json
from pathlib import Path

directory = Path(__file__).resolve().parent
cohorts = []
for source in sorted(directory.glob("native-*.json")):
    data = json.loads(source.read_text(encoding="utf-8"))
    if "latency" in data:
        source_name = "Native integration cohort"
        metrics = [data["latency"][f"p{percentile}_ms"] for percentile in (50, 95, 99)]
        elapsed, admission = data["drainedSeconds"], data["admissionSeconds"]
        accepted = data["http202"]
    else:
        interval = data["environment"].get("outboxIntervalMs", 75)
        source_name = f"k6 · {data['requestedRate']} req/s target · {interval} ms outbox interval"
        metrics = [data["latencyMs"][f"p{percentile}"] for percentile in (50, 95, 99)]
        elapsed, admission = data["drainWallSeconds"], data["generatorWallSeconds"]
        accepted = data["acceptedResponses"]
    cohorts.append((source.name, source_name, data["offered"], accepted, data["completed"], elapsed, admission, metrics))

for source in sorted((directory / "runs").glob("bench-*.json")):
    data = json.loads(source.read_text(encoding="utf-8"))
    if data["final"]["latency_ms"] is None:
        continue
    cohorts.append((f"runs/{source.name}", f"k6 · {data['workload']} · {data['requestedRate']} req/s target",
                    data["offered"].get("count", 0), data["acceptedResponses"].get("count", 0),
                    data["final"]["completed"], data.get("drainWallSeconds"), data["generatorWallSeconds"],
                    data["final"]["latency_ms"]))

if not cohorts:
    raise SystemExit("No benchmark measurements found.")

maximum_latency = max(max(row[-1]) for row in cohorts)
sections = []
for source, title, offered, accepted, completed, elapsed, admission, latency in cohorts:
    rows = []
    for label, value in (("Offered", offered), ("HTTP 202", accepted), ("Completed", completed)):
        rows.append(f'<div class="bar"><span>{label}</span><meter min="0" max="{max(offered, 1)}" '
                    f'value="{value}"></meter><strong>{value:,}</strong></div>')
    for percentile, value in zip(("P50", "P95", "P99"), latency):
        rows.append(f'<div class="bar delay"><span>{percentile}</span><meter min="0" max="{maximum_latency}" '
                    f'value="{value}"></meter><strong>{value:,.0f} ms</strong></div>')
    duration = f"{admission:.2f} s to generator exit."
    if elapsed:
        duration = f"{admission:.2f} s to generator exit · {elapsed:.2f} s with drain."
    sections.append(f'<section><h2>{html.escape(title)}</h2><p>{duration}</p>{"".join(rows)}'
                    f'<p><a href="{html.escape(source)}">Raw results</a></p></section>')

output = directory / "charts.html"
output.write_text("""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>LedgerCore benchmark measurements</title>
<style>
:root { color-scheme: dark; font: 16px/1.5 system-ui, sans-serif; color: #ecf2ff; background: #10131a; }
main { max-width: 930px; padding: 30px 20px; margin: auto; }
section { border: 1px solid #343d50; border-radius: 8px; background: #171d29; padding: 20px; margin-bottom: 16px; }
h1, h2 { margin: 0; } h2 { font-size: 1.15rem; } p { color: #a8b7d0; }
.bar { display: grid; grid-template-columns: 105px minmax(55px, 1fr) 95px; align-items: center; gap: 12px; margin: 5px 0; }
.bar strong { text-align: right; font-variant-numeric: tabular-nums; }
meter { width: 100%; height: 17px; }
meter::-webkit-meter-optimum-value { background: #7aacf9; }
.delay meter::-webkit-meter-optimum-value { background: #77d3b2; }
a { color: #a1c8ff; }
</style></head>
<body><main><h1>LedgerCore benchmark measurements</h1>
<p>Submission counts and completion latency from measured synthetic workloads. Latency bars share one scale.</p>
""" + "\n".join(sections) + "\n</main></body></html>\n", encoding="utf-8")
print(output)
