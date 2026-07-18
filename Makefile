# Raft-Go Makefile

.PHONY: all build test test-race test-integration test-linearizability test-stress \
        build-examples clean lint vet fmt deps

# Go parameters
GOCMD = go
GOBUILD = $(GOCMD) build
GOTEST = $(GOCMD) test
GOCLEAN = $(GOCMD) clean
GOGET = $(GOCMD) get
GOMOD = $(GOCMD) mod
GOVET = $(GOCMD) vet
GOFMT = $(GOCMD) fmt

# Build flags
BUILD_FLAGS = -v
RACE_FLAGS = -race
TEST_FLAGS = -v -count=1

# Directories
BINDIR = bin
EXAMPLEDIR = examples

all: build test

# Build main package
build:
	$(GOBUILD) $(BUILD_FLAGS) ./...

# Build with race detector
build-race:
	$(GOBUILD) $(BUILD_FLAGS) $(RACE_FLAGS) ./...

# Run all tests
test:
	$(GOTEST) $(TEST_FLAGS) ./...

# Run tests with race detector
test-race:
	$(GOTEST) $(TEST_FLAGS) $(RACE_FLAGS) ./...

# Run integration tests
test-integration:
	$(GOTEST) $(TEST_FLAGS) -run TestIntegration ./...

# Run linearizability tests
test-linearizability:
	$(GOTEST) $(TEST_FLAGS) -run TestLinearizability ./rafttest -timeout 10m

# Run stress tests
test-stress:
	$(GOTEST) $(TEST_FLAGS) -run TestStress ./rafttest -timeout 30m

# Run membership change tests
test-membership:
	$(GOTEST) $(TEST_FLAGS) -run TestMembership ./raft -timeout 30m

# Run snapshot tests
test-snapshot:
	$(GOTEST) $(TEST_FLAGS) -run TestSnapshot ./raft -timeout 30m

# Run read index tests
test-readindex:
	$(GOTEST) $(TEST_FLAGS) -run TestReadIndex ./raft -timeout 10m

# Run persistence tests
test-persistence:
	$(GOTEST) $(TEST_FLAGS) -run TestPersistence ./raft -timeout 20m

# Lint
lint:
	golangci-lint run ./...

# Vet
vet:
	$(GOVET) ./...

# Format
fmt:
	$(GOFMT) ./...

# Dependencies
deps:
	$(GOMOD) download
	$(GOMOD) tidy
	$(GOMOD) verify

# Build examples
build-examples:
	$(GOBUILD) $(BUILD_FLAGS) -o $(BINDIR)/kvstore ./examples/kvstore
	$(GOBUILD) $(BUILD_FLAGS) -o $(BINDIR)/kvstore-client ./examples/kvstore-client

# Run example cluster (3 nodes)
run-example:
	@echo "Starting 3-node cluster..."
	@mkdir -p /tmp/raft1 /tmp/raft2 /tmp/raft3
	@go run ./examples/kvstore -id 1 -peers 1@localhost:9001,2@localhost:9002,3@localhost:9003 -addr :9001 -data /tmp/raft1 &
	@go run ./examples/kvstore -id 2 -peers 1@localhost:9001,2@localhost:9002,3@localhost:9003 -addr :9002 -data /tmp/raft2 &
	@go run ./examples/kvstore -id 3 -peers 1@localhost:9001,2@localhost:9002,3@localhost:9003 -addr :9003 -data /tmp/raft3 &
	@echo "Cluster started. Use kvstore-client to interact."
	@echo "Press Ctrl+C to stop."
	@wait

# Clean
clean:
	$(GOCLEAN)
	rm -rf $(BINDIR)
	rm -rf /tmp/raft1 /tmp/raft2 /tmp/raft3

# Generate mocks (if using mockgen)
mocks:
	mockgen -source=raft/transport.go -destination=raft/transport_mock.go -package=raft

# Install tools
install-tools:
	go install golang.org/x/lint/golint@latest
	go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
	go install github.com/golang/mock/mockgen@latest

# Help
help:
	@echo "Raft-Go Makefile"
	@echo ""
	@echo "Targets:"
	@echo "  build              - Build all packages"
	@echo "  build-race         - Build with race detector"
	@echo "  test               - Run all tests"
	@echo "  test-race          - Run tests with race detector"
	@echo "  test-integration   - Run integration tests"
	@echo "  test-linearizability - Run linearizability tests (10min timeout)"
	@echo "  test-stress        - Run stress tests (30min timeout)"
	@echo "  test-membership    - Run membership change tests"
	@echo "  test-snapshot      - Run snapshot tests"
	@echo "  test-readindex     - Run read index tests"
	@echo "  test-persistence   - Run persistence tests"
	@echo "  build-examples     - Build example binaries"
	@echo "  run-example        - Run 3-node example cluster"
	@echo "  clean              - Clean build artifacts"
	@echo "  lint               - Run linter"
	@echo "  vet                - Run go vet"
	@echo "  fmt                - Format code"
	@echo "  deps               - Download and verify dependencies"
	@echo "  install-tools      - Install development tools"
	@echo "  help               - Show this help"