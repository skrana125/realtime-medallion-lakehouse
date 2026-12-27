PY ?= .venv/Scripts/python
ifeq ($(OS),)
PY = .venv/bin/python
endif

.PHONY: up down test lint quality maintain evaluate bench

up:        ## start Kafka (KRaft)
	docker compose up -d

down:
	docker compose down

test:
	$(PY) -m pytest -v

lint:
	$(PY) -m ruff check . && $(PY) -m ruff format --check .

quality:
	$(PY) src/quality_checks.py

maintain:  ## OPTIMIZE + VACUUM (run on a schedule, not inside the streams)
	$(PY) src/maintenance.py

evaluate:  ## precision/recall of alerts vs injected spikes
	$(PY) src/evaluate_alerts.py

bench:
	$(PY) benchmarks/run_benchmark.py --events 50000
