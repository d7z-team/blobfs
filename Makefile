GOCACHE ?= $(CURDIR)/.gocache
GOFILES := $(shell find . -name '*.go' -not -path './.git/*')
LINT_GOTOOLCHAIN ?= go1.25.3
LINT_VERSION := v2.6.0
LINT_DIR := $(abspath $(GOCACHE))/tools/golangci-lint/$(LINT_VERSION)/$(LINT_GOTOOLCHAIN)
LINT_BIN := $(LINT_DIR)/golangci-lint

.PHONY: fmt test race vet cover lint

fmt:
	@gofmt -w $(GOFILES)

test:
	@GOCACHE=$(GOCACHE) go test -timeout=30s ./...

race:
	@GOCACHE=$(GOCACHE) go test -race -timeout=30s ./...

vet:
	@GOCACHE=$(GOCACHE) go vet ./...

cover:
	@GOCACHE=$(GOCACHE) go test -cover -timeout=30s ./...

lint: $(LINT_BIN)
	@GOTOOLCHAIN=$(LINT_GOTOOLCHAIN) "$(LINT_BIN)" run -c ./.golangci.yml ./...

$(LINT_BIN):
	@mkdir -p "$(LINT_DIR)"
	@GOTOOLCHAIN=$(LINT_GOTOOLCHAIN) GOBIN="$(LINT_DIR)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(LINT_VERSION)
