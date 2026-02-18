COMPOSE ?= docker compose
PYTHON ?= python3

.PHONY: demo demo-reset demo-up demo-events demo-down demo-logs

demo: demo-reset demo-up demo-events
	@echo ""
	@echo "Demo run complete."
	@echo "Dashboard: http://localhost:8080/dashboard"
	@echo "Kafka UI:   http://localhost:8090"

demo-reset:
	bash reset-demo-state.sh

demo-up:
	$(COMPOSE) up -d --build

demo-events:
	$(PYTHON) data_generator.py

demo-down:
	$(COMPOSE) down

demo-logs:
	$(COMPOSE) logs -f stream-processor
