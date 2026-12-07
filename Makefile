.PHONY: up down clean logs test e2e failures

up:
	docker compose up -d --build

down:
	docker compose down

# Also deletes the stored events and run manifests.
clean:
	docker compose down -v

logs:
	docker compose logs -f generator writer dashboard

test:
	docker run --rm -v "$(CURDIR):/src" -w /src mcr.microsoft.com/dotnet/sdk:10.0 dotnet test tests/Clickstream.Tests --nologo

e2e:
	sh scripts/e2e.sh

failures:
	sh scripts/failures.sh
