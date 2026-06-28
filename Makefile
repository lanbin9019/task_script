.PHONY: all proto go-build py-setup test go-test py-test integration-test docker-up docker-down clean

PROTO_DIR := proto
GO_OUT := go-gateway/internal/proto
PY_OUT := py-control/src/proto

all: proto go-build py-setup

proto:
	@echo "Generating protobuf code..."
	mkdir -p $(GO_OUT) $(PY_OUT)
	protoc -I=$(PROTO_DIR) \
		--go_out=$(GO_OUT) --go_opt=paths=source_relative \
		--go-grpc_out=$(GO_OUT) --go-grpc_opt=paths=source_relative \
		$(PROTO_DIR)/*.proto
	python -m grpc_tools.protoc \
		-I=$(PROTO_DIR) \
		--python_out=$(PY_OUT) \
		--pyi_out=$(PY_OUT) \
		--grpc_python_out=$(PY_OUT) \
		$(PROTO_DIR)/*.proto

go-build:
	cd go-gateway && go build -o bin/gateway ./cmd/gateway

py-setup:
	cd py-control && pip install -r requirements.txt

go-test:
	cd go-gateway && go test ./... -v -race

py-test:
	cd py-control && python -m pytest tests/ -v

test: go-test py-test

integration-test: docker-up
	@echo "Waiting for cluster to stabilize..."
	sleep 10
	cd integration-tests && python -m pytest . -v --timeout=120
	$(MAKE) docker-down

docker-up:
	docker-compose -f deploy/docker-compose.yml up --build -d

docker-down:
	docker-compose -f deploy/docker-compose.yml down -v

clean:
	rm -rf go-gateway/bin/
	rm -rf $(GO_OUT)/*.pb.go
	rm -rf $(PY_OUT)/*_pb2*.py $(PY_OUT)/*_pb2*.pyi
	find . -name "__pycache__" -type d -exec rm -rf {} +
