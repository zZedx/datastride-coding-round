.PHONY: up down test logs ps kill-worker

up:
	docker compose up --build -d --wait

down:
	docker compose down

test:
	docker compose run --rm --build tests

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

# Usage: make kill-worker W=worker-2
kill-worker:
	docker compose kill -s SIGKILL $(or $(W),worker-2)
