# Threat hunting over network telemetry in Flink

A PDI project based on [this assignment](https://github.com/rysavy-ondrej/pdi-projects/blob/main/2026/03-flink-cep-threat-hunting.md). It searches Zeek logs for beaconing, scanning and DNS→TLS connections to suspicious domains as a stream in Flink (SQL and FlinkCEP), and compares the detections with a batch job in Spark.

- Technical report: [`report/report.pdf`](report/report.pdf)
- Presentation: [`report/presentation.pdf`](report/presentation.pdf)
- Measured results and plots: [`results/`](results)
- Github repository: https://github.com/cranycrane/pdi-flink-threat-hunting

## Requirements

Docker with Compose, `make`, `curl` and `unzip`. The TaskManagers alone use up to 4.4 GB of memory; the measurements were made with 4 CPUs and 8 GB assigned to Docker.

```sh
make data     # downloads the captures (about 1 GB) and generates Zeek logs
```

`make help` lists all commands.

## Live demo

```sh
make demo     # then open http://localhost:8090
```

Starts Kafka, Flink (a JobManager and two TaskManagers) and all patterns. The button on the page (in Czech) replays the first 2 hours of the record, which takes about 2 minutes at 60× speed. Detections appear as Flink reports them, and clicking one shows the Zeek events behind it. To replay again, run `make demo` once more.

The Flink UI is at <http://localhost:8081>. `make down` stops everything.

## Reproducing the results

All outputs are saved in `results/`. Run the commands one at a time, as most of them empty the Kafka topics or cancel running Flink jobs.

**Correctness** against the batch reference:

```sh
make up
make batch                    # expected.csv, the expected detections
make reset
make replay SPEED=0
make detect                   # all patterns in SQL
make cep                      # DNS→TLS in FlinkCEP
make cep PATTERN=dns_conn     # DNS→any connection in FlinkCEP
make compare                  # correctness.csv
make normal                   # correctness_normal-7.csv, the second benign capture
```

**Other experiments**, each repeated three times:

| Command | Measures | Time | Output |
| --- | --- | --- | --- |
| `make experiment-disorder` | effect of late and out-of-order events | 2.5 h | `disorder*` |
| `make experiment-performance` | throughput and latency | 1 h | `performance*` |
| `make experiment-state` | state and checkpoint size by window length | 20 min | `state*` |

- **The measured runs are included and finished runs are skipped**, so these commands only redraw the plots. To measure again, first delete the files with individual runs: `disorder.csv`, `performance_max.csv` and `performance_rate.csv`, or `state.csv`. An interrupted experiment continues when started again.
- `QUICK=1` runs only a short trial of the first two experiments, without deleting anything.
- The reference for the first 2 hours, `expected_2h.csv`, is included and can be recomputed with `make batch HOURS=2`.
- On a Mac, the performance and state measurements wait until the charger is connected and low power mode is off.

**DGA classifier:** `make model` trains it again and writes the accuracy to `dga/metrics.json`. The trained model is included.

**Replayer:** late and out-of-order events can be added by hand, for example `make replay ARGS="--late-share 0.05 --late-by 60"` or `ARGS="--ooo-share 0.1 --ooo-max 5"`.

## Data

| Logs in `data/zeek/` | Source | Downloaded |
| --- | --- | --- |
| `1`, `5`, `8`, `12` | CTU-13, scenarios [1](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Malware-Capture-Botnet-42/), [5](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Malware-Capture-Botnet-46/), [8](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Malware-Capture-Botnet-49/) and [12](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Malware-Capture-Botnet-53/) | 2026-12-29 |
| `zloader-1` | [malware-traffic-analysis.net, 2020-06-09](https://www.malware-traffic-analysis.net/2020/06/09/index.html) | 2026-12-29 |
| `normal-20` | [CTU-Normal-20](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Normal-20/), benign | 2026-12-29 |
| `normal-7` | [CTU-Normal-7](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Normal-7/), benign, evaluated separately | 2026-12-31 |

The classifier uses the [Tranco](https://tranco-list.eu) list from 2026-12-27 and [sample DGA domains](https://github.com/baderj/domain_generation_algorithms) from a fixed commit.

- **Merging:** each capture is shifted by a constant to start at 2026-01-01 00:00 UTC, and its local addresses are renumbered so that captures do not mix. `capture` and `uid` in each event lead back to the original Zeek line.
- **Synthetic events:** the captures contain no DNS→TLS connection to a suspicious domain, so the replayer adds 40 marked cases, 20 of which should be detected.
- The captures contain real malware traffic. Process them only in a container or a virtual machine.

## Structure

| Path | Content |
| --- | --- |
| `flink-sql/` | Patterns in Flink SQL and table definitions |
| `flink-java/` | DNS patterns in FlinkCEP and the `dga_score` function |
| `batch/` | Batch reference in Spark |
| `replayer/` | Log merging, replay to Kafka, comparison and measurements |
| `dga/` | Classifier training and the trained model |
| `experiments/` | Experiment and plotting scripts |
| `demo/` | Web demo |
| `deploy/` | Docker Compose and the Flink image |
