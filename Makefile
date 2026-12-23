DATABASE_URL ?= postgres://musicbrainz:musicbrainz@localhost:5490/musicbrainz_db
SHIRABE_BIND ?= 0.0.0.0:8800

export DATABASE_URL
export SHIRABE_BIND

.PHONY: build check test test-integration fmt lint clean run
.PHONY: db/up db/down db/migrate/up db/psql
.PHONY: scan/lock image/build image/scan image/push image/release

# Images are published to GitHub Container Registry. Override IMAGE_REGISTRY to
# publish elsewhere.
IMAGE_REGISTRY ?= ghcr.io/dorskfr
IMAGE_REPO     ?= shirabe
IMAGE_VERSION  ?= $(shell awk -F'"' '/^\[package\]/{f=1} f && /^version/{print $$2; exit}' Cargo.toml)
IMAGE          ?= $(IMAGE_REGISTRY)/$(IMAGE_REPO)

# ── Build ──────────────────────────────────────────────────

build:  ## Build in release mode
	cargo build --release

check:  ## Type check
	cargo check

# ── Format & Lint ──────────────────────────────────────────

fmt:  ## Auto-format (nightly rustfmt for unstable options)
	cargo +nightly fmt

lint:  ## Run clippy with deny warnings
	cargo clippy --all-targets -- -D warnings

# ── Test ───────────────────────────────────────────────────

test:  ## Run unit tests (no DB required)
	cargo test

# DB-gated tests create throwaway databases on the server behind
# DATABASE_URL_TEST, so it must NEVER point at a real MusicBrainz mirror.
DATABASE_URL_TEST ?= postgres://musicbrainz:musicbrainz@localhost:5490/musicbrainz_db

test-integration:  ## Run ALL tests incl. DB-gated (throwaway postgres; `make db/up` locally first)
	DATABASE_URL_TEST=$(DATABASE_URL_TEST) cargo test --no-fail-fast -- --include-ignored

# ── Run ────────────────────────────────────────────────────

run:  ## Run the server locally (needs DATABASE_URL pointing at a MB mirror)
	cargo run

# ── Database (MusicBrainz mirror) ──────────────────────────

db/up:  ## Start the local (empty) postgres for smoke-testing
	docker compose up -d shirabe-postgres
	@until docker exec shirabe-postgres pg_isready -U musicbrainz -d musicbrainz_db > /dev/null 2>&1; do sleep 1; done
	@echo "Postgres ready on port 5490"

db/down:  ## Stop the local postgres
	docker compose down -v --remove-orphans

db/migrate/up:  ## Apply the shirabe index migration to $(DATABASE_URL)
	sqlx migrate run --source migrations

db/psql:  ## Open psql shell to the local database
	docker exec -it shirabe-postgres psql -U musicbrainz -d musicbrainz_db

# ── Vulnerability scan (needs trivy and jq) ────────────────

scan/lock:  ## Fail on a known vulnerability in Cargo.lock
	trivy fs --scanners vuln --exit-code 1 Cargo.lock

# Without cargo-auditable metadata trivy sees no crates and passes any binary.
image/scan:  ## Fail on a known vulnerability in the image, or if its crates are not listed
	trivy image --scanners vuln --exit-code 1 $(IMAGE):$(IMAGE_VERSION)
	trivy image --scanners vuln --list-all-pkgs --format json --quiet $(IMAGE):$(IMAGE_VERSION) \
	  | jq -e '[.Results[]? | select(.Type == "rustbinary") | .Packages[]] | length | if . > 0 then "\(.) crates scanned" else error("no crates in the image") end'

# ── Image ──────────────────────────────────────────────────

image/build:  ## Build container image tagged with the Cargo.toml version (no :latest)
	docker build --platform linux/amd64 -f deploy/Dockerfile \
	  -t $(IMAGE):$(IMAGE_VERSION) .

image/push:  ## Push the versioned image tag
	docker push $(IMAGE):$(IMAGE_VERSION)

image/release: scan/lock image/build image/scan image/push  ## Scan, build + push container image

# ── Clean ──────────────────────────────────────────────────

clean:  ## Remove build artifacts
	cargo clean

# ── Help ───────────────────────────────────────────────────

help:  ## Show this help
	@grep -E '^[a-zA-Z_/]+:.*##' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*##"}; {printf "\033[36m%-22s\033[0m %s\n", $$1, $$2}'

.DEFAULT_GOAL := help
