# Native measurements

The recorded smoke cohort uses the Java 21 integration harness directly against PostgreSQL and Kafka. A separate native k6 run, when present, uses the same k6 JavaScript workload as the Compose benchmark.

```sh
python benchmarks/plot.py
```

Open `charts.html` locally. The charts retain the underlying JSON links. Admission time includes the generator wall time for k6 and the parallel HTTP admission phase for the integration cohort. Completion latency measures the interval from durable transaction creation to completion. The drain statistic includes processing that finishes after the generator exits. These short trials are useful for repeatedly exercising the workflow.
