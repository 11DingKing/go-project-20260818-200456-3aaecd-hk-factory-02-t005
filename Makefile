.PHONY: build test vet fmt run-api run-worker race docker-eval

build:
	go build ./...

test:
	go test -timeout=300s -count=1 ./...

race:
	go test -race -timeout=420s -count=1 ./...

vet:
	go vet ./...

fmt:
	go fmt ./...

run-api:
	go run ./cmd/apiserver

run-worker:
	go run ./cmd/worker

docker-eval:
	./build_eval_docker.sh eqms-eval linux/amd64
