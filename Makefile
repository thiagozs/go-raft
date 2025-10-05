GO ?= go
GOFLAGS ?=

BINARY := raft-kv
BUILD_DIR := build
PKG := ./examples/raft-kv
PORTS := 3131 3132 3133

.DEFAULT_GOAL := help

.PHONY: help build compile test run leader follow1 follow2 clean

help:
	@echo "Targets disponíveis:";
	@echo "  make build    - Gera o binário em $(BUILD_DIR)/$(BINARY).";
	@echo "  make compile  - Compila todos os pacotes do módulo.";
	@echo "  make test     - Executa os testes.";
	@echo "  make run      - Sobe três nós nas portas $(PORTS).";
	@echo "  make leader   - Sobe apenas o nó leader na porta 3131.";
	@echo "  make follow1  - Sobe apenas o nó follow1 na porta 3132.";
	@echo "  make follow2  - Sobe apenas o nó follow2 na porta 3133.";
	@echo "  make clean    - Remove a pasta $(BUILD_DIR).";

build:
	@mkdir -p $(BUILD_DIR)
	$(GO) build $(GOFLAGS) -o $(BUILD_DIR)/$(BINARY) $(PKG)

compile:
	$(GO) build $(GOFLAGS) ./...

test:
	$(GO) test $(GOFLAGS) ./...

run: build
	@echo "Iniciando cluster em $(PORTS). Use Ctrl+C para encerrar."
	@cleanup() { \
		procs=$$(jobs -p); \
		if [ -n "$$procs" ]; then \
			kill $$procs 2>/dev/null || true; \
			wait $$procs 2>/dev/null || true; \
		fi; \
	}; \
	trap 'cleanup' INT TERM EXIT; \
	$(BUILD_DIR)/$(BINARY) --id node1 --http :3131 --peers node2=:3132,node3=:3133 --verbose & \
	$(BUILD_DIR)/$(BINARY) --id node2 --http :3132 --peers node1=:3131,node3=:3133 --verbose & \
	$(BUILD_DIR)/$(BINARY) --id node3 --http :3133 --peers node1=:3131,node2=:3132 --verbose & \
	wait; \
	trap - INT TERM EXIT

leader: build
	$(BUILD_DIR)/$(BINARY) --id leader --http :3131 --peers follow1=:3132,follow2=:3133 --verbose

follow1: build
	$(BUILD_DIR)/$(BINARY) --id follow1 --http :3132 --peers leader=:3131,follow2=:3133 --verbose

follow2: build
	$(BUILD_DIR)/$(BINARY) --id follow2 --http :3133 --peers leader=:3131,follow1=:3132 --verbose

clean:
	rm -rf $(BUILD_DIR)
