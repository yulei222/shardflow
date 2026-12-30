# Optional checkout-local SDK for development machines with an older Go.
ifneq ($(wildcard .local/go/bin/go),)
GO ?= ./.local/go/bin/go
export PATH := $(CURDIR)/.local/go/bin:$(PATH)
export GOPATH := $(CURDIR)/.local/gopath
export GOCACHE := $(CURDIR)/.local/build-cache
export GOLANGCI_LINT_CACHE := $(CURDIR)/.local/lint-cache
unexport GOROOT
endif
GO ?= go
LOCAL_LINT := $(firstword $(wildcard .local/golangci-lint-2.8.0-*/golangci-lint))
GOLANGCI_LINT ?= $(if $(LOCAL_LINT),$(LOCAL_LINT),golangci-lint)

.PHONY: test unit integration race stress bench run-sandbox demo capacity check verify lint verify-recovery trace view-trace
test:
	$(GO) test -v ./...
unit:
	$(GO) test . ./driver/... ./dashboard ./examples/...
integration:
	$(GO) test -count=1 ./tests/integration
check: verify lint
	$(GO) test -count=1 ./...
lint:
	$(GOLANGCI_LINT) run ./...
verify:
	@files=$$(gofmt -l *.go dashboard examples driver tests) && test -z "$$files" || { echo "$$files"; exit 1; }
	$(GO) mod verify
	$(GO) mod tidy -diff
	$(GO) vet ./...
capacity:
	$(GO) test -count=1 -run '^TestCapacity' -v ./tests/integration
trace:
	$(GO) test -run '^TestHTTPTraceAcrossRestart$$' -count=1 -trace=trace.out ./tests/integration
view-trace: trace
	$(GO) tool trace trace.out
demo:
	$(GO) run ./examples/reconciliation
verify-recovery:
	$(GO) test -count=1 -v ./driver/sqlite ./tests/integration

race:
	$(GO) test -race ./...

stress:
	$(GO) test -race -shuffle=on -count=5 -timeout=120s ./...

bench:
	$(GO) test -run '^$$' -bench . -benchmem ./...

run-sandbox:
	$(GO) run ./examples/sandbox-server
