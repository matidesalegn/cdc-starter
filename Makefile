SHELL := /bin/bash
.DEFAULT_GOAL := help
.PHONY: help up demo dbt check test stop down

help: ## List the targets
	@grep -E '^[a-z]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-6s %s\n", $$1, $$2}'

.env:
	cp .env.example .env

up: .env ## Start the stack and register the CDC connector
	docker compose up -d --wait postgres redpanda connect clickhouse
	./scripts/register-connector.sh

demo: up ## Start everything, change some rows, model them with dbt, and run the checks
	./scripts/demo.sh
	$(MAKE) dbt
	./scripts/check.sh

dbt: .env ## Build and test the dbt models
	docker compose --profile tools run --rm dbt build

check: .env ## Reconcile source and warehouse, check lag and connector health
	./scripts/check.sh

test: ## Test the checks themselves, without containers
	./scripts/test_checks.sh

stop: ## Stop the containers and keep the data
	docker compose --profile tools stop

down: ## Remove the containers and all data, the replication slot with them
	docker compose --profile tools down -v
