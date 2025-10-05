GO ?= go
GOFLAGS ?=

BINARY := raft-kv
BUILD_DIR := build
PKG := ./examples/raft-kv
PORTS := 3131 3132 3133

.PHONY: build compile test run clean

build:
	@mkdir -p $(BUILD_DIR)
	$(GO) build $(GOFLAGS) -o $(BUILD_DIR)/$(BINARY) $(PKG)

compile:
	$(GO) build $(GOFLAGS) ./...

test:
	$(GO) test $(GOFLAGS) ./...

run: build
	@echo "Initiate cluster on $(PORTS). Use Ctrl+C to stop."
	@trap 'kill 0' INT TERM; \
	$(BUILD_DIR)/$(BINARY) --id node1 --http :3131 --peers node2=:3132,node3=:3133 --v & \
	$(BUILD_DIR)/$(BINARY) --id node2 --http :3132 --peers node1=:3131,node3=:3133 --v & \
	$(BUILD_DIR)/$(BINARY) --id node3 --http :3133 --peers node1=:3131,node2=:3132 --v & \
	wait

clean:
	rm -rf $(BUILD_DIR)
