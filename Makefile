# The client's code is this package; the `kqm` binary is built by the application (kqm/cmd/cli: make cli).
.PHONY: test
test: ## vet + tests
	go vet ./... && go test ./...
