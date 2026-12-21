.PHONY: generate lint test test-integration up down loadgen helm-check

generate: ## Regenerate Go code from proto (needs buf, protoc-gen-go, protoc-gen-go-grpc)
	buf lint
	buf generate

lint:
	gofmt -l . | (! grep .)
	go vet ./...
	go vet -tags integration ./...

test: ## Unit tests; Redis-backed tests run when PULSEWIRE_TEST_REDIS is set
	go test -race ./...

test-integration: ## Needs `make up` (Kafka, Redis, ClickHouse)
	PULSEWIRE_TEST_REDIS=localhost:6379 go test -race ./...
	go test -tags integration -count=1 ./test/e2e/

up:
	docker compose -f deploy/compose.yaml up -d kafka redis clickhouse

down:
	docker compose -f deploy/compose.yaml down -v

loadgen: ## Send demo events to the compose stack
	go run ./cmd/loadgen -addr localhost:8080 -key demo-key -tenant demo -n 20000

helm-check:
	helm lint deploy/helm/pulsewire --strict
	helm template pw deploy/helm/pulsewire | kubeconform -strict -summary -skip ServiceMonitor
