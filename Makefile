.PHONY: check up down e2e e2e-report e2e-open

check:
	go test -race ./...
	go vet ./...
	docker compose config -q

up:
	docker compose up --build -d --wait --wait-timeout 360

down:
	docker compose down

e2e:
	bash scripts/e2e.sh

e2e-report:
	bash scripts/allure.sh generate

e2e-open:
	bash scripts/allure.sh open
