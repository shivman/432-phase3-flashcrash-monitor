# Flash Crash Monitor: common tasks. Docker Desktop (or any Docker with
# Compose v2) is the only requirement for the stack; Go 1.26+ for local builds.
SHELL := /bin/bash
COMPOSE ?= docker compose
API ?= http://localhost:8080
SIM ?= http://localhost:8090
PSQL = $(COMPOSE) exec -T timescaledb psql -U flashcrash -d flashcrash

.PHONY: help env up down reset logs ps seed demo-crash disconnect alerts agent-notes counts archive retention \
        scaleout single build test race cover bench bench-store bench-python dashboards k8s-up k8s-down lint smoke

help:            ## list targets
	@grep -E '^[a-z0-9-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

env:             ## create .env from the example (never committed)
	@test -f .env || { cp .env.example .env; echo "created .env (simulator mode; add FINNHUB_API_KEY for live)"; }

up: env          ## build and start the stack (simulator unless a key is set)
	$(COMPOSE) up -d --build
	@echo "Grafana http://localhost:3000  ·  API $(API)/api/v1/alerts  ·  metrics http://localhost:9100/metrics"

down:            ## stop the stack (keeps the database volume)
	$(COMPOSE) --profile scaleout --profile archive down

reset:           ## stop and delete the database volume
	$(COMPOSE) --profile scaleout --profile archive down -v

logs:            ## follow ingest + api + agent logs
	$(COMPOSE) logs -f ingest alert-api agent

ps:              ## service status
	$(COMPOSE) ps -a

seed:            ## re-run migrations, reference seed and venue geocoding
	$(COMPOSE) run --rm migrate
	$(COMPOSE) run --rm enrich

demo-crash:      ## crash NVDA 3.5% over 8 s now (override SYMBOL=, PCT=, OVER=)
	curl -s -X POST "$(SIM)/crash?symbol=$${SYMBOL:-NVDA}&pct=$${PCT:-3.5}&over=$${OVER:-8s}"; echo

smoke:           ## up + demo-crash + require a critical NVDA alert (PASS/FAIL)
	bash scripts/smoke_test.sh

disconnect:      ## drop every simulator socket (tests reconnect + dedupe)
	curl -s -X POST "$(SIM)/disconnect"; echo

alerts:          ## newest alerts from the API
	curl -s "$(API)/api/v1/alerts?limit=$${LIMIT:-10}"

agent-notes:     ## newest agent / Black Swan notes
	curl -s "$(API)/api/v1/agent-notes?limit=$${LIMIT:-10}"

counts:          ## row counts of core tables (+ agent_notes)
	$(PSQL) -c "SELECT 'raw.ticks_raw' t, count(*) FROM raw.ticks_raw UNION ALL SELECT 'clean.ticks_clean', count(*) FROM clean.ticks_clean UNION ALL SELECT 'clean.symbol_window_stats', count(*) FROM clean.symbol_window_stats UNION ALL SELECT 'clean.instrument_ref', count(*) FROM clean.instrument_ref UNION ALL SELECT 'clean.venue_ref', count(*) FROM clean.venue_ref UNION ALL SELECT 'serving.alerts', count(*) FROM serving.alerts UNION ALL SELECT 'serving.latency_metrics', count(*) FROM serving.latency_metrics UNION ALL SELECT 'serving.agent_notes', count(*) FROM serving.agent_notes"

archive:         ## export today's clean ticks to ./data/archive (Parquet)
	$(COMPOSE) --profile archive run --rm archive

retention:       ## show TimescaleDB retention/compression jobs and sizes
	$(COMPOSE) run --rm --no-deps migrate retention

scaleout:        ## switch to the Redis Streams topology (2 detectors, writer)
	$(COMPOSE) --profile scaleout up -d --scale ingest=0

single:          ## back to the single-process ingest
	$(COMPOSE) --profile scaleout rm -sf ingest-scaleout detector-0 detector-1 writer
	$(COMPOSE) up -d ingest

build:           ## build the binary to bin/flashcrash
	CGO_ENABLED=0 go build -o bin/flashcrash ./cmd/flashcrash

test:            ## unit tests
	go test ./...

race:            ## tests with the race detector
	go test -race ./...

cover:           ## coverage summary
	go test -coverprofile=coverage.out ./... && go tool cover -func=coverage.out | tail -1

bench: build     ## in-process load tests (rules, 10k ticks/s scale, herd)
	./bin/flashcrash bench -run rules,scale,herd -duration 10s -out bench/results/inprocess.local.json

bench-store: build ## COPY vs INSERT against the running TimescaleDB
	PG_PORT=$$(awk -F= '/^PG_PORT=/{print $$2}' .env 2>/dev/null); \
	DATABASE_URL="postgres://flashcrash:flashcrash@localhost:$${PG_PORT:-5432}/flashcrash?sslmode=disable" \
	  ./bin/flashcrash bench -run store -out bench/results/store.local.json

bench-python:    ## pure-Python pct_drop baseline
	python3 bench/python_baseline.py

dashboards:      ## regenerate grafana/dashboards/*.json
	python3 scripts/gen_dashboards.py

lint:
	gofmt -l . | (! grep .) && go vet ./...

k8s-up:          ## apply k8s/ to the current kube context (image flashcrash:local)
	kubectl apply -f k8s/00-namespace.yaml
	kubectl -n flashcrash get secret finnhub-api-key >/dev/null 2>&1 || kubectl apply -f k8s/01-secret-template.yaml
	kubectl -n flashcrash create configmap grafana-dashboards --from-file=grafana/dashboards --dry-run=client -o yaml | kubectl apply -f -
	kubectl -n flashcrash create configmap grafana-datasources --from-file=grafana/provisioning/datasources --dry-run=client -o yaml | kubectl apply -f -
	kubectl -n flashcrash create configmap grafana-dashboard-provider --from-file=grafana/provisioning/dashboards --dry-run=client -o yaml | kubectl apply -f -
	kubectl apply -f k8s/02-config.yaml -f k8s/10-timescaledb.yaml -f k8s/11-redis.yaml -f k8s/20-migrate-job.yaml \
	  -f k8s/30-simulator.yaml -f k8s/40-ingest.yaml -f k8s/41-detector.yaml -f k8s/42-writer.yaml \
	  -f k8s/50-alert-api.yaml -f k8s/60-grafana.yaml

k8s-down:        ## delete the namespace
	kubectl delete namespace flashcrash
