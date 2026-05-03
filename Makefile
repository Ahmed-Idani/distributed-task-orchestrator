.PHONY: proto build run-node1 run-node2 run-node3 client docker-up docker-down

proto:
	protoc \
		--go_out=internal/pb --go_opt=paths=source_relative \
		--go-grpc_out=internal/pb --go-grpc_opt=paths=source_relative \
		proto/node.proto

build:
	go build ./...

run-node1:
	go run ./cmd/node -id=1 -port=50051

run-node2:
	go run ./cmd/node -id=2 -port=50052

run-node3:
	go run ./cmd/node -id=3 -port=50053

client:
	go run ./cmd/client

docker-up:
	docker-compose up --build

docker-down:
	docker-compose down
