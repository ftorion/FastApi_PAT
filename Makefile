.PHONY: help sync lint fmt test up down migrate

help:
	@echo "sync    — установить зависимости"
	@echo "lint    — ruff + mypy"
	@echo "fmt     — ruff format"
	@echo "test    — pytest"
	@echo "up      — docker compose up (инфра)"
	@echo "down    — docker compose down"
	@echo "migrate — alembic upgrade head"

sync:
	uv sync --all-groups

lint:
	uv run ruff check .
	uv run mypy .

fmt:
	uv run ruff format .

test:
	uv run pytest

up:
	docker compose up -d

down:
	docker compose down -v

migrate:
	uv run alembic upgrade head

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

nuke:
	docker compose down -v
