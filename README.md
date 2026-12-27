# Real-time Server Monitoring Pipeline

Streams CPU, memory, network and disk metrics from 20 servers through Kafka, spots problems
with Spark Structured Streaming, and shows them on a live Grafana dashboard. Everything runs
on one laptop with a single command.

![Dashboard showing alerts, per-server metrics and the most affected servers](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    D[(dataset.csv)] --> P[Producer<br/>Python]
    P -->|4 topics,<br/>keyed by server| K[Kafka]
    K --> S[Spark Structured Streaming<br/>30 s windows, alert rules]
    S <-->|position and<br/>open windows| C[(Checkpoint)]
    S -->|upsert| DB[(PostgreSQL)]
    DB --> G[Grafana dashboard]
```

## Highlights

- **Correct:** every full run is checked against a separate pandas calculation. All 14,320
  windows are present once, with matching values.
- **Survives crashes:** with Spark force-killed twice during a replay, the final results were still
  complete, with no duplicates.
- **Useful alerts:** a better alert rule cut flagged network/disk windows from 71.1% to 2.8%
  while still catching 98% of injected 30-second faults ([details](#choosing-the-alert-rule)).

## How to run

### 1. Install what you need

- **Windows or macOS:** [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- **Linux:** Docker Engine with the Compose plugin

Kafka, Spark, PostgreSQL, Grafana and Python all run inside Docker, so nothing else needs
installing. Allow about 4 GB of free memory, and an internet connection for the first run.

### 2. Get the project

Clone or download this repository, then open a terminal in its folder (the one containing
`docker-compose.yml`).

### 3. Start it

Open Docker Desktop and wait until it says **Engine running**. Then run:

| System | Command |
|---|---|
| Windows (PowerShell) | `powershell -ExecutionPolicy Bypass -File run_all.ps1` |
| Linux or macOS | `bash run_all.sh` |

The first run takes several extra minutes to download and build everything.

### 4. Open the dashboard

When the terminal prints the dashboard link, open <http://localhost:3000/d/server-monitoring>.
No login is needed. The charts fill in over about 4 minutes, as two hours of readings are
replayed at 30x speed. Use the menu at the top left to choose a server.

### 5. Check that it worked

The terminal should end with:

```
Check passed: all 14320 windows are present once and correct.
Windows flagged: CPU/memory 1.8%, network/disk 2.8%.
```

### 6. Stop it

| To | Run |
|---|---|
| Stop and keep the results | `docker compose stop` |
| Start again with the same results | `docker compose start kafka postgres stream-processor grafana` |
| Remove everything, including the results | `docker compose down --volumes` |

Running the script in step 3 again starts from scratch and **deletes the previous results**.

### Options

- **Replay speed:** add `-Speed 60` on Windows, or use `bash run_all.sh 60` on Linux or macOS.
  Speed 1 is real time and takes two hours.
- **Watch Spark working:** `docker compose logs -f stream-processor` (Ctrl+C to stop watching)
- **Query the results:**

  ```
  docker compose exec postgres psql -U monitoring -c "SELECT * FROM alerts ORDER BY window_end DESC LIMIT 20"
  ```

### Troubleshooting

| Problem | Fix |
|---|---|
| `Docker is not running` | Open Docker Desktop, wait for **Engine running**, and try again. |
| Port 3000 is already in use | Choose another port first: `$env:GRAFANA_PORT = 3001` in PowerShell, or `export GRAFANA_PORT=3001` on Linux or macOS. |
| The dashboard is empty | It shows the last 2 hours. Choose a longer time range at the top right. |
| `Check FAILED` or another error | Run `docker compose logs --tail 100` to see what went wrong. |

## How it works

- **Producer:** the dataset has times but no dates, so the producer adds full UTC timestamps
  and replays the readings with their original spacing. Messages are keyed by server, which
  keeps each server's readings in order within a topic.
- **Windows:** each window covers 30 seconds (6 readings) and a new one starts every 10 seconds.
- **Late data:** a window stays open until readings 30 seconds newer than its end arrive (the
  watermark). In a short real-time test, results appeared about 43 seconds after a window ended.
  Readings later than the watermark may be dropped. The last few windows of a replay stay open.
- **Crash recovery:** Spark saves its Kafka position and unfinished windows in a checkpoint.
  If it stops between saving a batch and recording it as done, it repeats the batch. The
  database allows one row per server and window, so the repeat replaces rows instead of
  adding duplicates.

## Choosing the alert rule

CPU and memory alert on the window's average. Network and disk first alerted on the highest
reading, which flagged 71.1% of windows: about 1 reading in 10 is over the limit, so most
windows contain at least one. A window now needs several high readings of the same kind.

The dataset does not say when real incidents happened, so `evaluate.py` injects known faults
and measures how many each rule catches:

| High readings needed | Windows flagged | 15 s faults caught | 30 s faults caught | 60 s faults caught |
|---|---|---|---|---|
| 1 of 6 (old rule) | 71.1% | 100% | 100% | 100% |
| 2 of 6 | 20.0% | 95% | 100% | 100% |
| **3 of 6 (used)** | **2.8%** | **68%** | **98%** | **100%** |
| 4 of 6 | 0.2% | 22% | 90% | 100% |
| 5 of 6 | 0.0% | 2% | 63% | 93% |

Three readings keeps the noise low without missing 30-second faults. The cost is that
about a third of 15-second faults are missed. Reproduce the table with
`python -m monitoring_pipeline.evaluate`. The limits are in `config/thresholds.json`; start a
new run after changing them.

## Known limits

- The dataset looks synthetic: readings do not depend on earlier ones, and all servers behave
  alike. The injected faults are simulated too, so real servers would need their own tuning.
- There is one Kafka broker and one Spark machine, so this shows the design, not high availability.
- The passwords in `docker-compose.yml` and `db/init.sql` are for local use only. The database is
  not reachable from outside Docker, and the dashboard is reachable only from your own machine.

## Layout

```
config/thresholds.json        Alert limits
data/dataset.csv              Input dataset
db/init.sql                   Database table, alerts view and read-only dashboard user
grafana/                      Dashboard and its database connection
src/monitoring_pipeline/
  producer.py                 Replays the dataset into Kafka
  stream_processor.py         Spark streaming job
  transforms.py               Window and alert logic
  store.py                    Saves windows to PostgreSQL
  verify.py                   Checks the results with pandas
  evaluate.py                 Compares alert rules using injected faults
  config.py                   Topics, window sizes and other settings
tests/                        Unit tests
.github/workflows/tests.yml   Runs the unit tests and a full replay on GitHub
```

## Tests

Needs Python 3.9 to 3.11 and Java 8, 11 or 17. Kafka and PostgreSQL are not needed.

```
pip install -e ".[dev]"
pytest
```
