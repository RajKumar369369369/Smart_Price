.PHONY: setup up down clean

VENV_NAME?=venv
PYTHON=${VENV_NAME}/bin/python

setup:
	@echo "Setting up virtual environment..."
	python3 -m venv $(VENV_NAME)
	$(VENV_NAME)/bin/pip install --upgrade pip
	$(VENV_NAME)/bin/pip install -r requirements.txt
	@echo "Creating local Parquet directories..."
	mkdir -p data/raw/m5
	mkdir -p data/processed
	mkdir -p models

up:
	docker compose up -d

down:
	docker compose down

clean: down
	rm -rf $(VENV_NAME)
	rm -rf data
	rm -rf models
	@echo "Cleaned up."
