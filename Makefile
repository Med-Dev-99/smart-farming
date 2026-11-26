# Smart farming data platform. Run `make help`.
SHELL := /bin/bash
.PHONY: help up down clean logs ps test lint dbt-build dbt-docs seeds e2e

help: ## list the targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

up: ## build and start everything
	docker compose up -d --build
	@echo; echo "Grafana http://localhost:3002 · Dagster http://localhost:3001 · TimescaleDB localhost:5433 · MQTT localhost:1883"

down: ## stop (keeps data)
	docker compose down

clean: ## stop and delete all data
	docker compose down -v

logs: ## follow the gateway and simulator
	docker compose logs -f gateway simulator

ps: ## container status
	docker compose ps

test: ## unit tests
	uv run pytest -q

lint: ## ruff
	uv run ruff check . && uv run ruff format --check .

seeds: ## regenerate dbt/seeds/fields.csv from src/farm/farms.py
	uv run farm seeds

dbt-build: ## dbt build against the running database
	cd dbt && FARM_DB_PORT=5433 uv run dbt build --profiles-dir .

dbt-docs: ## dbt docs (lineage graph) on http://localhost:8082
	cd dbt && FARM_DB_PORT=5433 uv run dbt docs generate --profiles-dir . && uv run dbt docs serve --profiles-dir . --port 8082

e2e: ## end-to-end check against a running stack
	uv run python scripts/e2e_check.py
