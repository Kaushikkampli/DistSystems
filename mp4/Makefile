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
	go build -o bin/grep ./ops/grep
	go build -o bin/replace ./ops/replace
	go build -o bin/final_stage_output ./cmd/final_stage_output
	go build -o bin/list_tasks ./cmd/list_tasks
	go build -o bin/kill_task ./cmd/kill_task
	go build -o bin/dump_log ./cmd/dump_log
	go build -o bin/terminate_run ./cmd/terminate_run
	go build -o bin/identity ./ops/identity
	go build -o bin/filter ./ops/filter
	go build -o bin/fields ./ops/fields
	go build -o bin/aggregate ./ops/aggregate

test:
	go test -count=1 ./...

run-local: build
	SKIP_BUILD=1 ./scripts/run_local.sh $(ARGS)