MODULES  := $(patsubst %/go.mod,%,$(wildcard pkg/go.mod services/*/go.mod tools/*/go.mod))
SQLC     := $(patsubst %/sqlc.yaml,%,$(wildcard services/*/sqlc.yaml))
CLUSTER  := chirp
STAGE    ?= full

.PHONY: up stage down destroy cluster env migrate seed loadtest test test-short lint generate smoke docs docs-check ts-lint

up: env cluster
	tilt up -- --stage=$(STAGE)

stage:
	tilt args -- --stage=$(STAGE)

down:
	tilt down

destroy: down
	kind delete cluster --name $(CLUSTER)

cluster:
	@kind get clusters | grep -qx $(CLUSTER) || kind create cluster --name $(CLUSTER)

env: .env

.env:
	sed "s|^AUTH_SIGNING_KEY=.*|AUTH_SIGNING_KEY=$$(openssl rand -base64 32)|" .env.example > .env
	@echo "wrote .env"

migrate:
	@for m in $(SQLC); do s=$$(basename $$m); \
		DATABASE_URL=postgres://$$s:$$s@localhost:5432/chirp?sslmode=disable go run ./$$m migrate || exit 1; \
	done

seed:
	go run ./tools/seed

loadtest:
	./scripts/loadtest.sh

test:
	@for m in $(MODULES); do echo "== $$m"; (cd $$m && go test -race -count=1 ./...) || exit 1; done

test-short:
	@for m in $(MODULES); do (cd $$m && go test -short ./...) || exit 1; done

lint: ts-lint
	@for m in $(MODULES); do echo "== $$m"; (cd $$m && golangci-lint run ./...) || exit 1; done

ts-lint:
	bun install --frozen-lockfile
	bun run format:check
	bun run lint:check
	bun run ts:check

generate:
	@for m in $(SQLC); do (cd $$m && sqlc generate); done

smoke:
	./scripts/smoke.sh $(STAGE)
