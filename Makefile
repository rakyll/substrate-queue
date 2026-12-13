# BENCH selects benchmarks by regexp, BENCHTIME how long each runs, e.g.
#   make benchmark BENCH=Throughput BENCHTIME=5s
BENCH ?= .
BENCHTIME ?= 1s

.PHONY: build test test-short benchmark

build:
	go build -o bin/ ./cmd/...

test:
	go test -race ./...

test-short:
	go test -race -short ./...

benchmark:
	go test -run '^$$' -bench '$(BENCH)' -benchtime $(BENCHTIME) -benchmem ./internal/...
