GO      ?= go
PKGS    ?= ./...

.PHONY: all test race vet fmt fmt-fix check

all: check

## test: run unit tests
test:
	$(GO) test $(PKGS)

## race: run tests with the race detector, verbose
race:
	$(GO) test -race -v $(PKGS)

## vet: run go vet
vet:
	$(GO) vet $(PKGS)

## fmt: fail if any file is not gofmt-formatted (CI-safe, does not rewrite)
fmt:
	@unformatted="$$(gofmt -l .)"; \
	if [ -n "$$unformatted" ]; then \
		echo "gofmt needed on:"; echo "$$unformatted"; exit 1; \
	fi

## fmt-fix: rewrite files in place with gofmt
fmt-fix:
	gofmt -w .

## check: the verification gate every change must pass
check: fmt vet race
