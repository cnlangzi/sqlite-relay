# Local checks for SQLiteRelay. CI runs the same targets.

GO ?= go
PKGS ?= ./...
E2E_PKGS ?= ./e2e/...
# The work directories of the end-to-end tests live in the checkout: a
# tmpfs does not honor fsync and the persistence barriers of the relay are
# not told apart on it.
SQLITE_RELAY_E2E_ROOT ?= $(CURDIR)/.e2e-root
export SQLITE_RELAY_E2E_ROOT
GOLANGCI_LINT_VERSION ?= v2.15.0
GOLANGCI_LINT_PKG := github.com/golangci/golangci-lint/v2/cmd/golangci-lint

# The build of the program. The workflow of the release hands the three
# values of the build to the target as the environment.
GOOS ?= $(shell $(GO) env GOOS)
GOARCH ?= $(shell $(GO) env GOARCH)
VERSION ?= dev
COMMIT ?= none
DATE ?= unknown
# The flags of the version of the build. The linker sets the three values:
# they are part of every build, so that a build reports its version even
# when the environment carries flags of the linker of its own.
VERSION_LDFLAGS := -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.date=$(DATE)
# The extra flags of the linker. They follow the flags of the version.
LDFLAGS ?=
DIST ?= dist

.DEFAULT_GOAL := help

.PHONY: help build binary tests e2e bench vet lint fmt fmt-check tools

help: ## Show the available targets
	@awk -F':.*## ' '/^[a-z0-9-]+:.*## / && $$1 != "help" { printf "%-12s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

build: ## Compile every package
	$(GO) build $(PKGS)

binary: ## Build the program into $(DIST) with the build information
	mkdir -p $(DIST)
	GOOS=$(GOOS) GOARCH=$(GOARCH) $(GO) build -ldflags "$(VERSION_LDFLAGS) $(LDFLAGS)" -o $(DIST)/sqlite-relay ./cmd/sqlite-relay

tests: ## Run the tests with the race detector (PKGS=./driver/... to scope them)
	$(GO) test -race $(PKGS)

e2e: ## Run the end-to-end tests of the relay (E2E_PKGS to scope them)
	$(GO) test -race -count=1 -timeout 25m -tags e2e $(E2E_PKGS)

bench: ## Run the benchmarks
	$(GO) test -bench . -benchmem -run '^$$' -tags e2e -p 1 $(PKGS)

vet: ## Run go vet
	$(GO) vet -tags e2e $(PKGS)

lint: fmt-check ## Check formatting and run golangci-lint
	@command -v golangci-lint >/dev/null || { echo "golangci-lint not found, run 'make tools'"; exit 1; }
	@pinned=$$($(GO) env GOPATH)/bin/golangci-lint; \
	if [ -x "$$pinned" ]; then linter="$$pinned"; else linter=golangci-lint; fi; \
	"$$linter" run --build-tags=e2e $(PKGS) && \
	"$$linter" run --build-tags=e2e --tests=true $(E2E_PKGS)

fmt: ## Format every file
	gofmt -w .

fmt-check: ## Fail when a file is not gofmt clean
	@files=$$(gofmt -l .) || { echo "gofmt could not read the tree"; exit 1; }; \
	if [ -n "$$files" ]; then echo "gofmt needed:"; echo "$$files"; exit 1; fi

tools: ## Install the pinned golangci-lint
	$(GO) install $(GOLANGCI_LINT_PKG)@$(GOLANGCI_LINT_VERSION)
