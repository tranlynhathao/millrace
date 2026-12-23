COMPOSE := docker compose -f deploy/compose/compose.yaml

.PHONY: help test lint engine up monitoring down logs e2e

help: ## Show the targets
	@awk -F ':.*## ' '/^[a-z0-9-]+:.*## / { printf "%-12s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

test: ## Unit tests
	go test ./...

lint: ## Formatting and static checks
	@test -z "$$(gofmt -l client cmd internal test)" || (gofmt -d client cmd internal test && false)
	go vet ./... && go vet -tags e2e ./test/...
	promtool check rules deploy/monitoring/rules.yaml
	cd deploy/monitoring && promtool test rules rules_test.yaml

engine: ## Build the stitching engine for this machine
	cmake -S engine -B .build/engine -G Ninja && cmake --build .build/engine

up: ## Start the service on http://localhost:58080
	$(COMPOSE) up --build --detach --wait

monitoring: ## Add Prometheus and Grafana, on http://localhost:53000
	$(COMPOSE) --profile monitoring up --detach --wait

down: ## Stop it and delete its data
	$(COMPOSE) --profile monitoring down --volumes

logs: ## Follow the api and worker logs
	$(COMPOSE) logs --follow api worker

e2e: ## Check the running service end to end
	E2E_COMPOSE=1 go test -tags e2e -count 1 -v ./test/e2e
