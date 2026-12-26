COMPOSE := docker compose -f deploy/compose/compose.yaml

.PHONY: help test lint engine up monitoring down logs e2e console-test kind kind-gpu kind-e2e kind-upgrade kind-down diagram

help: ## Show the targets
	@awk -F ':.*## ' '/^[a-z0-9-]+:.*## / { printf "%-12s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

test: ## Unit tests
	go test ./...
	cd sdk/python && PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -q

lint: ## Formatting and static checks
	@test -z "$$(gofmt -l client cmd demo internal test)" || (gofmt -d client cmd demo internal test && false)
	go vet ./... && go vet -tags e2e ./test/...
	promtool check rules deploy/monitoring/rules.yaml
	cd deploy/monitoring && promtool test rules rules_test.yaml

engine: ## Build the stitching engine for this machine
	cmake -S tools/panorama -B .build/engine -G Ninja && cmake --build .build/engine

up: ## Start the service on http://localhost:58080
	$(COMPOSE) up --build --detach --wait

monitoring: ## Add Grafana, on http://localhost:53000, and Jaeger, on http://localhost:53001
	TRACES_TO=http://jaeger:4318 $(COMPOSE) --profile monitoring up --detach --wait

down: ## Stop it and delete its data
	$(COMPOSE) --profile monitoring down --volumes

logs: ## Follow the logs of the api and the tools
	$(COMPOSE) logs --follow api panorama scene transcribe pdf-text embed run-python

e2e: ## Check the running service end to end; after `make monitoring`, its traces too with E2E_TRACES=http://localhost:53001
	E2E_COMPOSE=1 go test -tags e2e -count 1 -v ./test/e2e

PLAYWRIGHT := .build/playwright

console-test: ## Use the running console in a browser, at a phone's width and a laptop's
	test -d $(PLAYWRIGHT)/node_modules/playwright || npm install --silent --prefix $(PLAYWRIGHT) playwright@1.66.1
	$(PLAYWRIGHT)/node_modules/.bin/playwright install --with-deps chromium
	NODE_PATH=$(PLAYWRIGHT)/node_modules node --test --test-concurrency=1 test/console/console.test.js

# Every command names the cluster, so none can reach another one by accident.
KUBECTL := kubectl --context kind-millrace
HELM := helm --kube-context kind-millrace

kind: ## Install the chart with KEDA in a local kind cluster, on http://localhost:58180
	kind get clusters | grep -qx millrace || kind create cluster --config deploy/kind/cluster.yaml
	$(COMPOSE) build
	kind load docker-image --name millrace millrace/api:dev millrace/panorama:dev millrace/scene:dev millrace/transcribe:dev millrace/pdf-text:dev millrace/embed:dev millrace/run-python:dev
	$(HELM) upgrade --install keda keda --repo https://kedacore.github.io/charts --version 2.21.2 --namespace keda --create-namespace --wait
	$(KUBECTL) apply -f deploy/kind/dependencies.yaml
	$(KUBECTL) wait --for=condition=Available --timeout=5m deployment/postgres deployment/nats deployment/s3
	$(HELM) upgrade --install millrace deploy/chart -f deploy/kind/values.yaml --wait --timeout 5m

# No GPU is needed: the node only says that it has one, so what is checked is what
# the chart asks for and what the service says, not any computing on a GPU.
kind-gpu: ## Add a tool that needs a GPU to the cluster, and a GPU that is only announced
	docker build -t millrace/gpu-trial:dev --build-context worker=docker-image://millrace/worker:dev test/e2e/gpu
	kind load docker-image --name millrace millrace/gpu-trial:dev
	$(KUBECTL) label node millrace-control-plane --overwrite nvidia.com/gpu.memory=16384
	$(KUBECTL) patch node millrace-control-plane --subresource=status --type=json -p '[{"op":"add","path":"/status/capacity/nvidia.com~1gpu","value":"1"}]'
	$(HELM) upgrade millrace deploy/chart -f deploy/kind/values.yaml -f test/e2e/gpu/values.yaml --wait --timeout 5m

# The release an upgrade starts from.
FROM ?= 0.5.0

kind-upgrade: ## Upgrade from a release under load in kind, roll back and upgrade again
	kind get clusters | grep -qx millrace || kind create cluster --config deploy/kind/cluster.yaml
	$(HELM) upgrade --install keda keda --repo https://kedacore.github.io/charts --version 2.21.2 --namespace keda --create-namespace --wait
	$(KUBECTL) apply -f deploy/kind/dependencies.yaml
	$(KUBECTL) wait --for=condition=Available --timeout=5m deployment/postgres deployment/nats deployment/s3
	$(HELM) install millrace oci://ghcr.io/tranlynhathao/millrace/charts/millrace --version $(FROM) -f test/upgrade/released.yaml --wait --timeout 5m
	$(COMPOSE) build api pdf-text
	kind load docker-image --name millrace millrace/api:dev millrace/pdf-text:dev
	go test -tags upgrade -count 1 -v -timeout 25m ./test/upgrade

kind-e2e: ## Check the service in the cluster, scaling included
	MILLRACE_SERVER=http://localhost:58180 E2E_KUBE=1 go test -tags e2e -count 1 -v ./test/e2e

kind-down: ## Delete the local cluster
	kind delete cluster --name millrace

diagram: ## Export the README's diagram with draw.io (its icons: Lucide 1.94.0, ISC licence)
	cd docs/diagrams && for theme in light dark; do drawio -x -f svg --theme $$theme -b 8 -o service.$$theme.svg service.drawio; done
