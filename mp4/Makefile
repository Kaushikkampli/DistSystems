.PHONY: generate

generate:
	protoc --go_out=. --go_opt=module=rainstorm \
		--go-grpc_out=. --go-grpc_opt=module=rainstorm \
		proto/rainstorm.proto