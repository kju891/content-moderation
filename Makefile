PROTO_DIR=proto
PROTO_OUT=proto

build:
	go build -o bin/api cmd/api-gateway/main.go
	go build -o bin/mod cmd/moderation-service/main.go

proto:
	protoc \
	  --go_out=$(PROTO_OUT) --go-grpc_out=$(PROTO_OUT) \
	  $(PROTO_DIR)/moderation.proto

run-local:
	docker-compose up -d
