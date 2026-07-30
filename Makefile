.PHONY: help
help:
	@echo "Available targets:"
	@echo ""
	@echo "Development:"
	@echo "  install            - Install dev dependencies with uv"
	@echo ""
	@echo "Quality:"
	@echo "  lint               - Run ruff check --fix"
	@echo "  format             - Run ruff format"
	@echo "  check              - Run ruff check + ruff format check"
	@echo ""
	@echo "Testing:"
	@echo "  test               - Run pytest"
	@echo ""
	@echo "Release:"
	@echo "  build              - Build the sdist and wheel"

.PHONY: install
install:
	uv sync --all-groups

.PHONY: lint
lint:
	uv run ruff check --fix .

.PHONY: format
format:
	uv run ruff format .

.PHONY: check
check:
	uv run ruff check .
	uv run ruff format --check .

.PHONY: test
test:
	uv run pytest

.PHONY: build
build:
	uv build
