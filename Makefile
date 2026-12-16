.PHONY: test test-race vet fmt lint

test:
	go test ./...

test-race:
	go test -race -count=1 ./...

vet:
	go vet ./...

fmt:
	gofmt -s -w .

lint:
	golangci-lint run ./...
