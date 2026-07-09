.PHONY: build test fatjar image up down logs ps chaos kill-leader clean

GRADLE := ./gradlew

# Build the server fat JAR and the local Docker image.
build: fatjar image

fatjar:
	$(GRADLE) :kronos-server:fatJar

image:
	docker build -t kronos-server:local .

# Unit + integration tests (no cluster needed).
test:
	$(GRADLE) test

# Start the full stack: 3 nodes + Prometheus + Grafana.
up:
	docker compose up -d --build
	@echo "Cluster starting..."
	@echo "  Node 1 HTTP: http://localhost:8081"
	@echo "  Node 2 HTTP: http://localhost:8082"
	@echo "  Node 3 HTTP: http://localhost:8083"
	@echo "  Prometheus:  http://localhost:9090"
	@echo "  Grafana:     http://localhost:3000  (admin / kronos)"

down:
	docker compose down -v

logs:
	docker compose logs -f node1 node2 node3

ps:
	docker compose ps

# Chaos tests against the running compose cluster.
chaos:
	KRONOS_NODE1_URL=http://localhost:8081 \
	KRONOS_NODE2_URL=http://localhost:8082 \
	KRONOS_NODE3_URL=http://localhost:8083 \
	$(GRADLE) :kronos-chaos:chaosTest

# Find the current leader and kill it (requires KRONOS_DEBUG_ENABLED=true).
kill-leader:
	@for p in 8081 8082 8083; do \
		ROLE=$$(curl -fsS http://localhost:$$p/cluster 2>/dev/null | grep -o '"role":"[A-Z]*"' | cut -d'"' -f4); \
		if [ "$$ROLE" = "LEADER" ]; then \
			echo "Killing leader on port $$p"; \
			curl -fsS -X POST http://localhost:$$p/debug/kill; echo; \
			break; \
		fi; \
	done

clean:
	$(GRADLE) clean
