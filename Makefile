.PHONY: help install lint test up seed demo down

# Throwaway credentials of the local S3 container (demo/s3.json).
DEMO_ENV = AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=password AWS_REGION=us-east-1
LAKEDIFF = $(DEMO_ENV) uv run lakediff

help:
	@echo "make install   install dependencies (uv sync)"
	@echo "make lint      ruff check + format check"
	@echo "make test      run the test suite"
	@echo "make up        start SeaweedFS (S3) + Iceberg REST catalog (docker compose)"
	@echo "make seed      create the demo tables"
	@echo "make demo      up + seed + run lakediff on the demo tables"
	@echo "make down      stop the demo stack and delete its data"

install:
	uv sync

lint:
	uv run ruff check .
	uv run ruff format --check .

test:
	uv run pytest

up:
	docker compose up -d --wait

seed: up
	$(DEMO_ENV) uv run python demo/seed.py

demo: seed
	@echo
	@echo "== 1. Raw diff: Iceberg sales.orders vs its Delta copy"
	@$(LAKEDIFF) demo_iceberg.sales.orders demo_delta:s3://lake/orders --key order_id -c demo/lakediff.yml || true
	@echo
	@echo "== 2. Check file with rule null_equals_empty_string (demo/checks/orders.yml)"
	@$(LAKEDIFF) run demo/checks/ -c demo/lakediff.yml || true

down:
	docker compose down -v
