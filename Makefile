# Optional checkout-local SDK for development machines with an older Go.
ifneq ($(wildcard .local/go/bin/go),)
GO ?= ./.local/go/bin/go
export PATH := $(CURDIR)/.local/go/bin:$(PATH)
export GOPATH := $(CURDIR)/.local/gopath
export GOCACHE := $(CURDIR)/.local/build-cache
unexport GOROOT
endif
GO ?= go

.PHONY: test unit integration race bench run-sandbox demo capacity check verify-recovery trace view-trace
test:
	$(GO) test ./...
unit:
	$(GO) test . ./driver/... ./dashboard ./examples/...
integration:
	$(GO) test -count=1 ./tests/integration
check:
	@files=$$(gofmt -l *.go dashboard examples driver tests) && test -z "$$files" || { echo "$$files"; exit 1; }
	$(GO) mod verify
	$(GO) mod tidy -diff
	$(GO) vet ./...
	$(GO) test -count=1 ./...
capacity:
	$(GO) test -count=1 -run '^TestCapacity' -v ./tests/integration
trace:
	$(GO) test -run '^TestHTTPTraceAcrossRestart$$' -count=1 -trace=trace.out ./tests/integration
view-trace: trace
	$(GO) tool trace trace.out
demo:
	$(GO) run ./examples/reconciliation
verify-recovery:
	$(GO) test -count=1 -v -run '^(TestSharedEngines|TestFile|TestCheckpointRollback|TestRetryAfterRestart)$$' ./driver/sqlite ./tests/integration

race:
	$(GO) test -race ./...

bench:
	$(GO) test -run '^$$' -bench . -benchmem ./...

run-sandbox:
	$(GO) run ./examples/sandbox-server
