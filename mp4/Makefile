.PHONY: generate build test run-local

generate:
	protoc --go_out=. --go_opt=module=rainstorm \
		--go-grpc_out=. --go-grpc_opt=module=rainstorm \
		proto/*.proto

build:
	mkdir -p bin
	go build -o bin/leader ./cmd/leader
	go build -o bin/source ./cmd/source
	go build -o bin/worker ./cmd/worker
	go build -o bin/rainstorm ./cmd/client
	go build -o bin/grep ./cmd/grep
	go build -o bin/replace ./cmd/replace
	go build -o bin/final_stage_output ./cmd/final_stage_output

test:
	go test -count=1 ./...

run-local: build
	SKIP_BUILD=1 ./scripts/run_local.sh $(ARGS)