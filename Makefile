.PHONY: help install lint test

help:
	@echo "make install   install dependencies (uv sync)"
	@echo "make lint      ruff check + format check"
	@echo "make test      run the test suite"

install:
	uv sync

lint:
	uv run ruff check .
	uv run ruff format --check .

test:
	uv run pytest
