# Run each recipe with the pinned Go toolchain and CI tools, even outside nix develop.
set shell := ["nix", "--extra-experimental-features", "nix-command flakes", "develop", ".#ci", "--command", "bash", "-euo", "pipefail", "-c"]
set positional-arguments

# List the available commands.
default:
    @just --list

# Compile the daemon to bin/jetstream-spaces. Extra arguments are Go build flags.
build *args:
    go build "$@" -o bin/jetstream-spaces ./cmd/jetstream-spaces

# Keep the shorter command as an alias for the non-integration suite.
alias test := test-unit

# Run race tests without the integration build tag. Extra arguments are Go test flags.
test-unit *args:
    go test -race "$@" ./...

# Run all race tests, including the full storage integration stress tests.
test-integration *args:
    go test -race -tags=integration -count=1 -timeout=20m "$@" ./...

# Format Go files.
fmt:
    gofmt -w .

# Fail and list Go files that need formatting.
fmt-check:
    gofmt -l . | diff -u /dev/null -

# Lint Go code, including integration and load tests without running them.
lint:
    golangci-lint run --build-tags=integration,loadtest --timeout=5m ./...

# Lint GitHub Actions workflows.
lint-workflows:
    actionlint

# Run the same standard checks as CI.
check: fmt-check build lint lint-workflows test-unit
