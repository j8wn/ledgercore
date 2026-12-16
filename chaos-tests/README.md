# Local recovery experiments

Start the development stack, allow it to become ready and run one experiment at a time.

```sh
python scripts/local.py chaos ledger
python scripts/local.py chaos fraud
python scripts/local.py chaos transaction
python scripts/local.py chaos kafka
python scripts/local.py chaos redis
python scripts/local.py chaos postgres
python scripts/local.py chaos audit
python scripts/local.py chaos duplicate
python scripts/local.py chaos poison
```

Each trial creates a separate synthetic account pair, submits a baseline transfer, injects a local fault, submits transfers during the fault, restores the service, retries every key and requires exact final balances. The report includes service interruption and drain time, submission errors, completed transfers and reconciliation. Run against an otherwise idle stack since the global cash/liability comparison assumes no outside deposits or account openings during the trial.

Stopping a process does not establish the exact instruction at which it was interrupted. The automated duplicate-delivery test separately verifies the effect of redelivery after a committed journal. The poison trial injects a malformed value and requires the dead-letter offsets to advance.

Only the explicitly named local Compose services are affected by these commands. Use the native lab below for controlled network interruption and transport latency.

## Native chaos lab

Read the [measured report](REPORT.md) for the executed experiment and regression. The native lab needs Java 21, the built Spring Boot JAR, PostgreSQL binaries, Kafka 3.9.2 runtime JARs and Node 22 or newer. On Windows, set these environment variables before executing the lab. On a POSIX shell, use the same variables with `export`.

```powershell
mvn -B -ntp package
$env:LC_LAB_JAR = (Resolve-Path target/ledgercore-0.1.0.jar).Path
$env:LC_LAB_JAVA = (Get-Command java).Source
$env:LC_LAB_POSTGRES_BIN = 'C:\path\to\pgsql\bin'
$env:LC_LAB_KAFKA_LIBS = 'C:\path\to\kafka_2.13-3.9.2\libs'
$env:LC_LAB_DIR = Join-Path $PWD 'chaos-native-run-01'
node chaos-tests/native.mjs
```

Choose a new directory on each run. Default loopback ports start at 55500 and the default cohort size is 1,200. Adjust those with `LC_LAB_BASE_PORT` and `LC_LAB_COUNT`. The default trials are `process,network`. To exercise rate-limiter loss separately, set `LC_LAB_TRIALS=redis` and `LC_LAB_REDIS_BIN` to the full path of a locally executable Redis server. Set `LC_LAB_REDIS_FIXTURE=1` to exercise the gateway and transport path with the repository's minimal RESP fixture. The report labels the fixture distinctly. PostgreSQL and Kafka remain genuine processes in either configuration.

The lab aborts on unconfirmed, missing, mismatched, or extra financial postings. It writes per-trial checkpoints and raw time series to `chaos-results.json` in the supplied output directory. Runtime logs, ephemeral data directories and credentials do not belong in the repository.
