SMOKE = -e RISKBYTES_ROOT=hdfs://namenode:8020/smoke -e RISKBYTES_RESULTS=/tmp/smoke-results
CLIENT = docker compose exec -T

.PHONY: all build up down test smoke load pipeline experiments

all: build up load pipeline

build:
	docker compose build

up:
	docker compose up -d --scale worker=3
	$(CLIENT) client sh -c 'until hdfs dfs -test -d /spark-logs 2>/dev/null; do sleep 3; done'

down:
	docker compose down

test:
	$(CLIENT) client python3 -m pytest -q -p no:cacheprovider /app/tests

# the whole pipeline on generated data, no download needed
smoke:
	$(CLIENT) $(SMOKE) client sh -c 'python3 /app/tests/sample_data.py /tmp/sample && /app/scripts/load_raw.sh /tmp/sample && /app/scripts/pipeline.sh'

load:
	$(CLIENT) client /app/scripts/load_raw.sh /data

pipeline:
	$(CLIENT) client /app/scripts/pipeline.sh

experiments:
	./scripts/run_experiments.sh
