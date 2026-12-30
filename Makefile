.PHONY: all build test race vet fmt bench clean

all: vet test build

build:
	go build ./...

test:
	go test -v ./...

race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

bench:
	go test -bench=. -benchmem -run=^$ ./...

clean:
	rm -rf bin/ coverage.out
