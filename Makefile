.PHONY: help lint fmt fmt-fix typecheck check \
       rust-test feature-check python-test \
       integration-test notebook-test test \
       dev install clean

PYTHON_DIR := crates/liminal-ds-py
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
	cargo test -q -p liminal-ds -p liminal-ds-deleter -p liminal-ds-cli -p liminal-ds-storage -p liminal-ds-s3-backend -p liminal-ds-local-backend --lib --bins
	cargo test -q -p liminal-ds --test local_store --test local_stream
	cargo test -q -p liminal-ds-deleter --test local_hard_delete

feature-check: ## Check Python feature isolation and the local-only CLI build
	@tree=$$(cargo tree -p liminal-ds-py -e features) || exit $$?; \
	if printf '%s\n' "$$tree" | grep -F 'feature "hard-delete"'; then \
		echo 'Error: Python dependencies enable hard-delete' >&2; exit 1; \
	fi
	@tree=$$(cargo tree -p liminal-ds-cli --no-default-features -e normal) || exit $$?; \
	if printf '%s\n' "$$tree" | grep -E '(^|[^[:alnum:]_-])aws-[[:alnum:]_-]+ v'; then \
		echo 'Error: local-only CLI dependencies include AWS crates' >&2; exit 1; \
	fi
	cargo check -p liminal-ds-cli --no-default-features

python-test: ## Run Python unit tests (requires `make dev` first)
	cd $(PYTHON_DIR) && python -m pytest tests/test_unit.py -q

integration-test: ## Run integration tests (requires AWS creds + S3 bucket)
	cargo test -p liminal-ds-s3-integration -p liminal-ds-cli --tests -- --ignored
	cd $(PYTHON_DIR) && python -m pytest tests/test_integration.py -v -n auto

notebook-test: ## Execute notebooks via jupytext
	@set -e; \
	rm -rf _build/notebooks; \
	mkdir -p _build/notebooks; \
	for f in $(NOTEBOOKS)/*.py; do \
		name=$$(basename "$$f" .py); \
		echo "--- executing $$f ---"; \
		jupytext --to notebook --execute "$$f" --output "_build/notebooks/$$name.ipynb"; \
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
