PROTO_DIR=api
OUT_DIR=.
MODULE=github.com/qasimhafeez/crypto_price_service

proto:
	protoc -I $(PROTO_DIR) \
	  --go_out=$(OUT_DIR) --go_opt=module=$(MODULE) \
	  --go-grpc_out=$(OUT_DIR) --go-grpc_opt=module=$(MODULE) \
	  $(PROTO_DIR)/price.proto

tidy:
	go mod tidy

run:
	go run ./cmd/server

race:
	go run -race ./cmd/server