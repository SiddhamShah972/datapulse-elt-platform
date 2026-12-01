.PHONY: install dev demo run test lint format mock-api report status lineage docker-up docker-down clean

install:            ## install the package
	pip install -e .

dev:                ## install with dev + S3 extras
	pip install -e ".[dev,s3]"

demo:               ## end-to-end demo: mock API, full load, incremental load, KPI report
	datapulse demo

run:                ## run the pipeline against configured sources
	datapulse run

mock-api:           ## serve the mock SaaS API on :8000
	datapulse mock-api --port 8000

report:             ## print headline KPIs
	datapulse report

status:             ## run history, watermarks, quarantine, DQ
	datapulse status

lineage:            ## model dependency graph
	datapulse lineage

test:               ## run the test suite with coverage
	pytest --cov=datapulse --cov-report=term-missing

lint:
	ruff check . && ruff format --check .

format:
	ruff check . --fix && ruff format .

docker-up:          ## MinIO + mock API + pipeline run
	docker compose up --build

docker-down:
	docker compose down -v

clean:
	rm -rf data/lake data/warehouse .pytest_cache .ruff_cache .coverage
