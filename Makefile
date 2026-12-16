.PHONY: build dist test test-int test-e2e test-all lint migrate migrate-reset install-hooks

# ── Build ─────────────────────────────────────────────
build:
	go build -v ./cmd/server/...
	go build -v ./cmd/scheduler/...

# Cross-compiled release archives + checksums in dist/ (used by release.yml).
VERSION   ?= dev
SOURCE_DATE_EPOCH ?= $(shell git log -1 --format=%ct 2>/dev/null || echo 0)
PLATFORMS ?= linux/amd64 linux/arm64 darwin/amd64 darwin/arm64
LDFLAGS   := -s -w -X github.com/ErlanBelekov/dist-job-scheduler/internal/http/handler.Version=$(VERSION)

dist:
	@echo '$(VERSION)' | grep -Eq '^(dev|v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?)$$' || { echo 'VERSION must be dev or vX.Y.Z[-pre]'; exit 1; }
	rm -rf dist && mkdir -p dist
	set -e; for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; name=fliq_$(VERSION)_$${os}_$${arch}; \
		mkdir -p dist/$$name; \
		for bin in server scheduler; do \
			CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$$name/$$bin ./cmd/$$bin; \
		done; \
		cp README.md dist/$$name/; \
		tar -C dist --sort=name --mtime=@$(SOURCE_DATE_EPOCH) --owner=0 --group=0 --numeric-owner \
			--mode='u+rwX,go+rX,go-w' -cf - $$name | gzip -n > dist/$$name.tar.gz; \
		rm -rf dist/$$name; \
	done
	cd dist && sha256sum *.tar.gz > checksums.txt

# ── Tests ─────────────────────────────────────────────
test:
	go test -race -count=1 -timeout=60s -short ./...

test-int:
	go test -race -count=1 -timeout=120s -tags=integration ./...

test-e2e:
	./scripts/e2e-local.sh

test-all: test test-int

# ── Lint ──────────────────────────────────────────────
lint:
	golangci-lint run ./...

# ── Pre-commit (lint + unit tests) ────────────────────
pre-commit: lint test

# ── Git hooks ─────────────────────────────────────────
install-hooks:
	cp scripts/pre-commit .git/hooks/pre-commit
	chmod +x .git/hooks/pre-commit
	@echo "Pre-commit hook installed."

# ── Database ──────────────────────────────────────────
migrate:
	goose -dir ./migrations postgres "$$DATABASE_URL" up

migrate-reset:
	goose -dir ./migrations postgres "$$DATABASE_URL" reset
	goose -dir ./migrations postgres "$$DATABASE_URL" up

migrate-status:
	goose -dir ./migrations postgres "$$DATABASE_URL" status

# ── Dev ───────────────────────────────────────────────
seed:
	go run ./cmd/seed

run-server:
	go run ./cmd/server

run-scheduler:
	go run ./cmd/scheduler
