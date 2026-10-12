BINARY := bin/hydra
GO := go

.PHONY: build test clean tidy fmt

build:
	@mkdir -p bin
	$(GO) build -o $(BINARY) ./cmd/hydra

test:
	$(GO) test -race -v ./...

tidy:
	$(GO) mod tidy

fmt:
	$(GO) fmt ./...

clean:
	rm -rf bin/
