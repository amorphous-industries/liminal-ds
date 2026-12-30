.PHONY: help lint fmt fmt-fix typecheck check \
       rust-test python-test deleter-test deleter-integration-test \
       integration-test notebook-test test \
       dev install clean

PYTHON_DIR := crates/liminal-ds-py
DELETER_DIR := crates/liminal-ds-deleter
CLI_DIR    := crates/liminal-ds-cli
NOTEBOOKS  := notebooks

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:[^#]*## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":[^#]*## "}; {printf "  %-20s %s\n", $$1, $$2}'

# ---------------------------------------------------------------------------
# Linting & formatting
# ---------------------------------------------------------------------------

lint: ## Run ruff linter
	cd $(PYTHON_DIR) && ruff check python/ tests/ ../../$(NOTEBOOKS)/
	cd $(DELETER_DIR) && ruff check python/ tests/
	cd $(CLI_DIR) && ruff check python/

fmt: ## Check formatting (ruff)
	cd $(PYTHON_DIR) && ruff format --check python/ tests/ ../../$(NOTEBOOKS)/
	cd $(DELETER_DIR) && ruff format --check python/ tests/
	cd $(CLI_DIR) && ruff format --check python/

fmt-fix: ## Auto-fix formatting
	cd $(PYTHON_DIR) && ruff format python/ tests/ ../../$(NOTEBOOKS)/
	cd $(PYTHON_DIR) && ruff check --fix python/ tests/ ../../$(NOTEBOOKS)/
	cd $(DELETER_DIR) && ruff format python/ tests/
	cd $(DELETER_DIR) && ruff check --fix python/ tests/
	cd $(CLI_DIR) && ruff format python/
	cd $(CLI_DIR) && ruff check --fix python/

typecheck: ## Run pyright type-checker
	cd $(PYTHON_DIR) && pyright

check: lint fmt typecheck ## Run all linters and type-checks

# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

rust-test: ## Run Rust unit tests
	cargo test -p liminal-ds --lib
	cargo test -p liminal-ds-deleter --lib
	cargo test -p liminal-ds-cli --bin lds

python-test: ## Run Python unit tests (requires `make dev` first)
	cd $(PYTHON_DIR) && python -m pytest tests/test_unit.py -v

deleter-test: ## Run deleter unit tests
	cd $(DELETER_DIR) && python -m pytest tests/test_unit.py -v

deleter-integration-test: ## Run deleter integration tests (requires AWS creds + S3 bucket)
	cd $(DELETER_DIR) && python -m pytest tests/test_integration.py -v

integration-test: ## Run integration tests (requires AWS creds + S3 bucket)
	cargo test -p liminal-ds --tests -- --ignored
	cargo test -p liminal-ds-deleter --tests -- --ignored
	cargo test -p liminal-ds-cli --test read_only -- --ignored
	cd $(PYTHON_DIR) && python -m pytest tests/test_integration.py -v -n auto
	$(MAKE) deleter-integration-test

notebook-test: ## Execute notebooks via jupytext
	@set -e; \
	rm -rf _build/notebooks; \
	mkdir -p _build/notebooks; \
	for f in $(NOTEBOOKS)/*.py; do \
		name=$$(basename "$$f" .py); \
		echo "--- executing $$f ---"; \
		jupytext --to notebook --execute "$$f" --output "_build/notebooks/$$name.ipynb"; \
	done

test: rust-test python-test deleter-test ## Run Rust + Python unit tests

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
