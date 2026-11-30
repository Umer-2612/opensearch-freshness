# Common entry points. Benchmark knobs are environment variables read by scripts/bench.py:
#   STRATEGY=push-full|push-partial|pull-full|pull-lanes  REFRESH=1s  REPLICATION=SEGMENT|DOCUMENT
#   PRODUCTS=50000  HOT_RATE=200  BULK_RATE=800  DURATION=120  QPS=30  ZIPF=1.0
export APP_HEAP STRATEGY REFRESH REPLICATION PRODUCTS HOT_RATE BULK_RATE DURATION QPS ZIPF RUN_ID

PRODUCTS ?= 50000

.PHONY: up down data jars test it bench bench-all report fmt clean rules-test lab-up lab-down lab-status \
	drill-flood drill-bad-config drill-restart gate

up:
	docker compose up -d --build --wait

down:
	docker compose down -v

data: data/products.jsonl

data/products.jsonl:
	./scripts/download-esci.sh $(PRODUCTS)

jars:
	./gradlew bootJar -q

test:
	./gradlew spotlessCheck test

it:
	./gradlew test -Pintegration

bench: jars data
	python3 scripts/bench.py

bench-all: jars data
	for s in push-full push-partial pull-full pull-lanes; do STRATEGY=$$s python3 scripts/bench.py || exit 1; done

report:
	python3 scripts/report.py

fmt:
	./gradlew spotlessApply

clean:
	./gradlew clean
	rm -rf results/raw

# SLO lab (docs/adr/0006 to 0008). One heavy workload at a time: the lab, a benchmark, or the gate.
PROMETHEUS_IMAGE ?= prom/prometheus:v3.7.3
ALERTMANAGER_IMAGE ?= prom/alertmanager:v0.35.0

rules-test:
	docker run --rm -v "$(CURDIR)/docker/prometheus:/etc/prometheus:ro" --entrypoint promtool $(PROMETHEUS_IMAGE) check config /etc/prometheus/prometheus.yml
	docker run --rm -v "$(CURDIR)/docker/prometheus:/p:ro" -w /p/tests --entrypoint promtool $(PROMETHEUS_IMAGE) test rules freshness-slo.test.yml
	docker run --rm -v "$(CURDIR)/docker/alertmanager:/a:ro" --entrypoint amtool $(ALERTMANAGER_IMAGE) check-config /a/alertmanager.yml

lab-up: data
	python3 scripts/lab.py up

lab-down:
	python3 scripts/lab.py down

lab-status:
	python3 scripts/lab.py status

drill-flood:
	python3 scripts/drill.py flood

drill-bad-config:
	python3 scripts/drill.py bad-config

drill-restart:
	python3 scripts/drill.py restart

gate: jars data
	python3 scripts/release_gate.py
