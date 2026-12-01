.PHONY: install test lint run
install:
	pip install -r requirements-dev.txt
lint:
	ruff check .
test:
	pytest -q
run:
	PYTHONPATH=src python -m lakehouse.run --month 2024-01 --check-idempotency
