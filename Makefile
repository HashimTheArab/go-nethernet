.PHONY: lint lint-ci

LINT_VERSION := 2.15.0
LINT_DIST := golangci-lint-$(LINT_VERSION)-linux-amd64
LINT_SHA256 := 9b7fe6a6bf6334b98decf8d86b11415ea7889afdabdd1959fdce23af2a9ebcea

lint:
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v$(LINT_VERSION) run ./...

# GitHub's Ubuntu runner can use the release binary instead of compiling the linter.
lint-ci:
	@set -eu; \
	dir=$$(mktemp -d); \
	trap 'rm -rf "$$dir"' EXIT; \
	curl -fsSL --retry 3 -o "$$dir/lint.tar.gz" \
		"https://github.com/golangci/golangci-lint/releases/download/v$(LINT_VERSION)/$(LINT_DIST).tar.gz"; \
	echo "$(LINT_SHA256)  $$dir/lint.tar.gz" | sha256sum --check; \
	tar -xzf "$$dir/lint.tar.gz" -C "$$dir" "$(LINT_DIST)/golangci-lint"; \
	"$$dir/$(LINT_DIST)/golangci-lint" run ./...
