# Cluster start, log replay, measurements and submission. Data download is in data.mk.
#   make help    list of targets
# Requires: make, curl, unzip, Docker. Finished files are not created again.

COMPOSE    := docker compose -f deploy/docker-compose.yml
REPLAYER    = $(COMPOSE) run --rm --build
EVENTS     := data/replay/events.jsonl

# Replay: make replay SPEED=0 ARGS="--late-share 0.05 --late-by 60"
SPEED      ?= 100
ARGS       ?=
PATTERN    ?= dns_tls
PATTERNS   ?= scan_horizontal scan_vertical beaconing dns_tls dns_conn

# Submission archive and its maximum size in bytes (5 MB)
SUBMIT     := odevzdani.zip
SUBMIT_MAX := 5000000

.DEFAULT_GOAL := help
.DELETE_ON_ERROR:
.PHONY: help data up down sql alerts detect cep demo events reset replay batch compare experiment-disorder experiment-performance experiment-state normal report model submit

# Data download (make data) and classifier training (make model)
include data.mk

help:
	@echo "Getting started:"
	@echo "  make data    downloads the captures (about 1 GB) and generates Zeek logs from them"
	@echo "  make demo    web demo at http://localhost:8090 (empties the topics, cancels jobs)"
	@echo "  make down    stops everything"
	@echo ""
	@echo "Detection step by step:"
	@echo "  make up      starts Kafka and Flink"
	@echo "  make reset   empties the topics before another replay"
	@echo "  make detect  runs all SQL patterns in the background (PATTERNS=...)"
	@echo "  make cep     runs a pattern in FlinkCEP (PATTERN=dns_tls or dns_conn)"
	@echo "  make replay  replays the events to Kafka (SPEED=100, ARGS=...)"
	@echo "  make alerts  prints detections as they arrive in Kafka"
	@echo "  make sql     opens the SQL client with the tables ready"
	@echo ""
	@echo "Comparison with the batch and measurements:"
	@echo "  make batch   computes the reference results in Spark"
	@echo "  make compare compares the detections from Flink with the batch"
	@echo "  make normal  compares the second benign capture with the batch too"
	@echo "  make experiment-disorder     effect of late events, about 2.5 h (QUICK=1 for a trial)"
	@echo "  make experiment-performance  throughput and latency, about 1 h (QUICK=1 for a trial)"
	@echo "  make experiment-state        state size by window length, about 20 min"
	@echo ""
	@echo "Other:"
	@echo "  make events  merges the logs into $(EVENTS) (otherwise runs by itself)"
	@echo "  make model   trains the DGA classifier (a trained model is in Git)"
	@echo "  make report  builds the technical report into report/report.pdf"
	@echo "  make submit  packs the project for submission into $(SUBMIT)"

up:
	$(COMPOSE) up -d --build
down:
	$(COMPOSE) --profile tools down

sql:
	$(COMPOSE) exec jobmanager ./bin/sql-client.sh -i /opt/flink-sql/tables.sql
# SELECT in the SQL client shows new detections only after a checkpoint, this shows them at once.
alerts:
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alerts --from-beginning
detect:
	$(COMPOSE) exec jobmanager sh /opt/flink-sql/submit.sh sql $(PATTERNS)
cep:
	$(COMPOSE) exec jobmanager sh /opt/flink-sql/submit.sh cep $(PATTERN)
# Starts clean: the demo keeps detections in memory and running jobs would fail once the topics are deleted.
demo: $(EVENTS) up
	$(COMPOSE) rm -sf demo
	$(REPLAYER) --entrypoint python replayer /app/experiment.py clean
	$(COMPOSE) exec jobmanager sh /opt/flink-sql/submit.sh sql $(PATTERNS)
	$(COMPOSE) exec jobmanager sh /opt/flink-sql/submit.sh cep dns_tls dns_conn
	$(COMPOSE) up -d --no-deps demo
	@echo "The demo runs at http://localhost:8090"

events: $(EVENTS)
$(EVENTS): $(LOGS) replayer/replay.py
	$(REPLAYER) --no-deps --user "$$(id -u):$$(id -g)" replayer prepare $(CAPTURES) --synthetic

reset:
	$(REPLAYER) replayer reset
replay: $(EVENTS)
	$(REPLAYER) replayer send --speed $(SPEED) $(ARGS)

batch: $(EVENTS)
	@mkdir -p results
	$(COMPOSE) run --rm --build batch $(if $(HOURS),--hours $(HOURS) --out /results/expected_$(HOURS)h.csv)
compare:
	@mkdir -p results
	$(REPLAYER) --entrypoint python replayer /app/compare.py collect
	$(REPLAYER) --no-deps --entrypoint python replayer /app/compare.py report

experiment-disorder: $(EVENTS) up
	bash experiments/disorder.sh $(if $(QUICK),quick)
experiment-performance: $(EVENTS) up
	bash experiments/performance.sh $(if $(QUICK),quick)
experiment-state: $(EVENTS) up
	bash experiments/state.sh

$(NORMAL_EVENTS): $(NORMAL_LOG)
	$(REPLAYER) --no-deps --user "$$(id -u):$$(id -g)" replayer prepare $(NORMAL) --out /data/replay/$(NORMAL)
normal: $(NORMAL_EVENTS) up
	bash experiments/normal.sh $(NORMAL)

# Report in Typst; uses the installed typst, otherwise a Docker image. It downloads the template itself.
TYPST := $(shell command -v typst || echo "docker run --rm --entrypoint typst -v \"$(CURDIR):/work\" -w /work ghcr.io/typst/typst:0.13.1")
report:
	$(TYPST) compile --root . report/main.typ report/report.pdf

# Packs the current files including uncommitted ones, without data and other things in .gitignore.
# Works with a temporary index, so anything already staged with git add stays as it is.
submit:
	@test -f report/report.pdf && test -f report/presentation.pdf || { echo "Missing report/report.pdf or report/presentation.pdf"; exit 1; }
	@rm -f $(SUBMIT)
	@set -e; dir=$$(mktemp -d "$${TMPDIR:-/tmp}/submit.XXXXXX"); trap 'rm -rf "$$dir"' EXIT; export GIT_INDEX_FILE="$$dir/index"; \
	  git read-tree HEAD; git add -A; tree=$$(git write-tree); \
	  git archive --format=zip -9 --prefix=pdi-flink-threat-hunting/ -o "$$dir/a.zip" $$tree; \
	  size=$$(($$(wc -c < "$$dir/a.zip"))); \
	  if [ $$size -gt $(SUBMIT_MAX) ]; then echo "The archive has $$size B, the limit is $(SUBMIT_MAX) B"; exit 1; fi; \
	  mv "$$dir/a.zip" $(SUBMIT); echo "$(SUBMIT): $$((size / 1000)) kB of $$(($(SUBMIT_MAX) / 1000)) kB"
