.PHONY: build test race clean run-workers demo bench

BIN_DIR := bin

build:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/router ./cmd/router
	go build -o $(BIN_DIR)/mockworker ./cmd/mockworker
	go build -o $(BIN_DIR)/bench ./cmd/bench

demo: build
	@echo "Starting infermux interactive demo on http://127.0.0.1:8080/ui (Ctrl+C to stop)..."
	./$(BIN_DIR)/router -config configs/local.yaml -demo

run-workers: build
	@echo "Starting 3 mock workers on :9001, :9002, :9003 (Ctrl+C to stop)..."
	@trap 'kill 0' INT TERM EXIT; \
	./$(BIN_DIR)/mockworker -id worker-1 -addr :9001 & \
	./$(BIN_DIR)/mockworker -id worker-2 -addr :9002 & \
	./$(BIN_DIR)/mockworker -id worker-3 -addr :9003 & \
	wait

bench:
	./scripts/run_benchmarks.sh

test:
	go test ./...

race:
	go test -race -v ./...

clean:
	rm -rf $(BIN_DIR)
