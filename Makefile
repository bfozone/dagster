.PHONY: build up down restart logs ps test lint format typecheck check lock clean dev

# --- Docker Compose ---

build:
	docker compose build

up: build
	docker compose up -d
	@echo "Waiting for services to become healthy..."
	@sleep 5
	@docker compose ps

down:
	docker compose down

restart:
	docker compose down
	$(MAKE) up

logs:
	docker compose logs -f $(SVC)

ps:
	docker compose ps

# --- Development ---

sync:
	cd user-code && uv sync

dev:
	set -a && . ./.env && set +a && cd user-code && uv run dagster dev -m etl_pipelines.definitions

test:
	cd user-code && uv run pytest -v

lint:
	cd user-code && uv run ruff check .

format:
	cd user-code && uv run ruff format .

typecheck:
	cd user-code && uv run basedpyright etl_pipelines

check: lint typecheck
	@cd user-code && uv run ruff format --check .

lock:
	cd user-code && uv lock

# --- Helpers ---

shell:
	docker exec -it dagster-code-location /bin/bash

webserver-logs:
	docker compose logs -f dagster-webserver

daemon-logs:
	docker compose logs -f dagster-daemon

clean:
	docker compose down -v
	@echo "Removed containers, networks, and volumes"
