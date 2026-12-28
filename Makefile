# Optional checkout-local SDK for development machines with an older Go.
ifneq ($(wildcard .local/go/bin/go),)
GO ?= ./.local/go/bin/go
export PATH := $(CURDIR)/.local/go/bin:$(PATH)
export GOPATH := $(CURDIR)/.local/gopath
export GOCACHE := $(CURDIR)/.local/build-cache
unexport GOROOT
endif
GO ?= go

.PHONY: test race bench run-sandbox demo capacity check verify-recovery trace view-trace
test:
	$(GO) test ./...
check:
	@files=$$(gofmt -l *.go dashboard examples store) && test -z "$$files" || { echo "$$files"; exit 1; }
	$(GO) mod verify
	$(GO) mod tidy -diff
	$(GO) vet ./...
	$(GO) test -count=1 ./...
capacity:
	$(GO) test -count=1 -run '^TestCapacity' -v ./store
trace:
	$(GO) test -run '^TestHTTPTraceAcrossRestart$$' -count=1 -trace=trace.out ./dashboard
view-trace: trace
	$(GO) tool trace trace.out
demo:
	$(GO) run ./examples/reconciliation
verify-recovery:
	$(GO) test -count=1 -v -run '^(TestSharedEngines|TestFile|TestCheckpointRollback|TestRetryAfterRestart)$$' ./store/sqlite

race:
	$(GO) test -race ./...

bench:
	$(GO) test -run '^$$' -bench . -benchmem ./...

run-sandbox:
	$(GO) run ./examples/sandbox-server
