.PHONY: up down logs ps psql redis-cli

up:
	docker compose up -d

down:
	docker compose down

logs:
	docker compose logs -f

ps:
	docker compose ps

psql:
	docker compose exec timescaledb psql -U $${POSTGRES_USER:-stockapp} -d $${POSTGRES_DB:-stockdata}

redis-cli:
	docker compose exec redis redis-cli
