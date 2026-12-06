SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

GO_IMAGE ?= docker.io/library/golang:1.24-alpine
COMPOSE_FILE ?= deploy/compose.yaml
BIN_DIR ?= bin

CONTAINER_RUNTIME := $(shell command -v podman 2>/dev/null || command -v docker 2>/dev/null)
COMPOSE_CMD := $(if $(shell command -v podman 2>/dev/null),podman compose,docker compose)

.PHONY: help test build companiond check-publish compose-up-hub compose-up-edge compose-up-assistant compose-dev-test compose-down clean

help:
	@echo "Open-Source All-Go Model Hub & Personal Assistant Framework"
	@echo ""
	@echo "Targets:"
	@echo "  make test                  Run publish gate, go vet, and go test (native go or Podman/Docker)"
	@echo "  make build                 Build all cmd/ binaries into ./bin (native go or Podman/Docker)"
	@echo "  make companiond            Build the companiond local companion daemon"
	@echo "  make check-publish         Run automated leakage, CI-ban, and JSON schema checks"
	@echo "  make compose-up-hub        Start model-hub profile via Podman/Docker Compose"
	@echo "  make compose-up-edge       Start model-edge profile via Podman/Docker Compose"
	@echo "  make compose-up-assistant  Start postgres + assistant-core profile via Compose"
	@echo "  make compose-dev-test      Start full hermetic dev-test profile via Compose"
	@echo "  make compose-down          Stop and remove Compose services"
	@echo "  make clean                 Remove local build artifacts in ./bin"

check-publish:
	@./scripts/check-publish.sh

test:
	@./scripts/test-all.sh

build:
	@mkdir -p "$(BIN_DIR)"
	@if command -v go >/dev/null 2>&1; then \
		set -e; \
		for cmd in model-hub model-edge assistant-core assistantctl companiond x-bridge; do \
			if [ -d "./cmd/$$cmd" ]; then \
				echo "Building $$cmd (native go)..."; \
				CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "$(BIN_DIR)/$$cmd" "./cmd/$$cmd"; \
			fi; \
		done; \
	elif [ -n "$(CONTAINER_RUNTIME)" ]; then \
		echo "Building binaries via $(CONTAINER_RUNTIME) ($(GO_IMAGE))..."; \
		"$(CONTAINER_RUNTIME)" run --rm -v "$$(pwd):/src:Z" -w /src "$(GO_IMAGE)" sh -c '\
			set -e; mkdir -p /src/$(BIN_DIR); \
			for cmd in model-hub model-edge assistant-core assistantctl companiond x-bridge; do \
				if [ -d "/src/cmd/$$cmd" ]; then \
					echo "Building $$cmd..."; \
					CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "/src/$(BIN_DIR)/$$cmd" "./cmd/$$cmd"; \
				fi; \
			done'; \
	else \
		echo "ERROR: neither go nor podman/docker found on PATH." >&2; \
		exit 1; \
	fi

companiond: build

compose-up-hub:
	@$(COMPOSE_CMD) -f "$(COMPOSE_FILE)" --profile hub up -d --build

compose-up-edge:
	@$(COMPOSE_CMD) -f "$(COMPOSE_FILE)" --profile edge up -d --build

compose-up-assistant:
	@$(COMPOSE_CMD) -f "$(COMPOSE_FILE)" --profile assistant up -d --build

compose-dev-test:
	@$(COMPOSE_CMD) -f "$(COMPOSE_FILE)" --profile dev-test up -d --build

compose-down:
	@$(COMPOSE_CMD) -f "$(COMPOSE_FILE)" --profile dev-test down

clean:
	@rm -rf "$(BIN_DIR)"
