EVENT ?= drop-1
UNITS ?= 50000

.PHONY: build test test-race up down seed spike check chaos-psp-outage chaos-redis-lost-writes diagram

build:
	go build -o bin/ ./cmd/...

test:
	go vet ./...
	go test ./...

# Needs cgo (a C compiler); on Windows run it inside WSL2.
test-race:
	go test -race ./...

# Integration tests need Postgres + Redis (make up, or your own):
#   DATABASE_URL=... REDIS_ADDR=... go test ./internal/integration/ -v

up:
	docker compose up -d --build

down:
	docker compose down -v

seed:
	docker compose run --rm api seed -event $(EVENT) -units $(UNITS) -hold-ttl 10m

# Full scenario: spike + PSP faults + chaos, then verify every invariant.
spike:
	./scripts/spike-test.sh

check:
	docker compose run --rm api check -event $(EVENT) -psp-url http://mockpsp:8090 -wait 120s

chaos-psp-outage:
	./scripts/chaos-psp-outage.sh 15

chaos-redis-lost-writes:
	./scripts/chaos-redis-lost-writes.sh $(EVENT) 200

diagram:
	dot -Tpng -Gdpi=150 docs/diagrams/hld.dot -o docs/diagrams/hld.png
	dot -Tsvg docs/diagrams/hld.dot -o docs/diagrams/hld.svg
