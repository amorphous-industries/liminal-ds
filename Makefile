.PHONY: help lint fmt fmt-fix typecheck check \
       rust-test python-test integration-test notebook-test test \
       dev install clean

PYTHON_DIR := crates/liminalds-py
NOTEBOOKS  := notebooks

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:[^#]*## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":[^#]*## "}; {printf "  %-20s %s\n", $$1, $$2}'

# ---------------------------------------------------------------------------
# Linting & formatting
# ---------------------------------------------------------------------------

lint: ## Run ruff linter
	cd $(PYTHON_DIR) && ruff check python/ tests/ ../../$(NOTEBOOKS)/

fmt: ## Check formatting (ruff)
	cd $(PYTHON_DIR) && ruff format --check python/ tests/ ../../$(NOTEBOOKS)/

fmt-fix: ## Auto-fix formatting
	cd $(PYTHON_DIR) && ruff format python/ tests/ ../../$(NOTEBOOKS)/
	cd $(PYTHON_DIR) && ruff check --fix python/ tests/ ../../$(NOTEBOOKS)/

typecheck: ## Run pyright type-checker
	cd $(PYTHON_DIR) && pyright

check: lint fmt typecheck ## Run all linters and type-checks

# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

rust-test: ## Run Rust unit tests
	cargo test -p liminalds --lib

python-test: ## Run Python unit tests (requires `make dev` first)
	cd $(PYTHON_DIR) && python -m pytest tests/test_unit.py -v

integration-test: ## Run integration tests (requires AWS creds + S3 bucket)
	cargo test -p liminalds --test integration_put -- --ignored
	cargo test -p liminalds --test integration_get -- --ignored
	cargo test -p liminalds --test integration_list -- --ignored
	cargo test -p liminalds --test integration_delete -- --ignored
	cd $(PYTHON_DIR) && python -m pytest tests/test_integration.py -v -n auto

notebook-test: ## Execute notebooks via jupytext
	@set -e; \
	tmp=$$(mktemp --suffix=.ipynb 2>/dev/null || mktemp -t nb.XXXXXX.ipynb); \
	trap 'rm -f "$$tmp"' EXIT; \
	for f in $(NOTEBOOKS)/*.py; do \
		echo "--- executing $$f ---"; \
		jupytext --to notebook --execute "$$f" --output "$$tmp"; \
	done

test: rust-test python-test ## Run Rust + Python unit tests

# ---------------------------------------------------------------------------
# Build & install
# ---------------------------------------------------------------------------

dev: ## Build and install the extension in dev mode (debug, fast rebuild)
	cd $(PYTHON_DIR) && maturin develop

install: ## Build and install the extension in release mode
	cd $(PYTHON_DIR) && maturin develop --release

clean: ## Remove build artifacts
	cargo clean
	rm -rf $(PYTHON_DIR)/target
