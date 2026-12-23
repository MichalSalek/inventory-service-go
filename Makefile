.PHONY: check test up

check: ## what CI runs, without the containers
	test -z "$$(gofmt -l .)"
	go vet ./...
	go test -short -race ./...

test: ## everything, with PostgreSQL and Kafka in containers
	go test -race ./...

up: ## the service with its own PostgreSQL and Kafka
	docker compose up --build --detach --wait
