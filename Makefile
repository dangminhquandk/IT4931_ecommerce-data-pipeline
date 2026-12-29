.PHONY: help test demo demo-fast dashboard docker-up docker-submit docker-down

PYTHON ?= $(shell if [ -x ../.venv/bin/python ]; then echo ../.venv/bin/python; elif [ -x .venv/bin/python ]; then echo .venv/bin/python; else echo python3; fi)

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

test: ## Run all 25 unit & edge-case tests
	$(PYTHON) -m unittest discover -s tests -v

demo-fast: ## Run fast local pipeline demo (50k transactions, 1.2k events)
	$(PYTHON) scripts/run_local_demo.py --rows 50000 --events 1200 --force

demo: ## Run full local pipeline & SQL benchmark (1.05M transactions, 3.6k events)
	$(PYTHON) scripts/run_local_demo.py --rows 1050000 --events 3600 --force

dashboard: ## Launch Streamlit Dashboard at http://localhost:8501
	$(PYTHON) -m streamlit run src/dashboard/app.py

docker-up: ## Build and start all 9 Docker Compose services
	docker compose up -d --build

docker-submit: ## Upload data to HDFS and submit Spark Batch & Streaming jobs
	bash scripts/submit_spark_jobs.sh

docker-down: ## Stop Docker Compose services
	docker compose down
