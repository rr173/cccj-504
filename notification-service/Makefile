.PHONY: build build-real test test-race vet integration tidy clean

TAGS ?=

build:
	go build $(TAGS) ./...

build-real:
	go build -tags "amqp,jetstream" ./...

test:
	go test ./... -count=1

test-race:
	go test ./... -race -count=1

vet:
	go vet ./...
	go vet -tags "amqp,jetstream" ./...
	go vet -tags "integration amqp jetstream" ./test/integration/

# Requires deploy/docker-compose.yml infrastructure running.
integration:
	go test -tags "integration amqp jetstream" ./test/integration/ -count=1 -v

tidy:
	go mod tidy

clean:
	go clean ./...
