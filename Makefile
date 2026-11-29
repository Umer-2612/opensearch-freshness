# Common entry points. Benchmark knobs are environment variables read by scripts/bench.py:
#   STRATEGY=push-full|push-partial|pull-full|pull-lanes  REFRESH=1s  REPLICATION=SEGMENT|DOCUMENT
#   PRODUCTS=50000  HOT_RATE=200  BULK_RATE=800  DURATION=120  QPS=30  ZIPF=1.0
export APP_HEAP STRATEGY REFRESH REPLICATION PRODUCTS HOT_RATE BULK_RATE DURATION QPS ZIPF RUN_ID

PRODUCTS ?= 50000

.PHONY: up down data jars test it bench bench-all report fmt clean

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
