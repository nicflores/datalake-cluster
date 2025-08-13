.PHONY: help setup start stop logs test clean build deploy-prep

# Default target
help:
	@echo "DuckLake Application Development Commands"
	@echo "========================================"
	@echo ""
	@echo "Local Development:"
	@echo "  setup      - Initial setup (create .env, data dirs)"
	@echo "  start      - Start all local services (PostgreSQL, Kafka, etc.)"
	@echo "  stop       - Stop all local services"
	@echo "  logs       - View application logs"
	@echo "  test       - Run test suite"
	@echo "  shell      - Open shell in running application container"
	@echo ""
	@echo "Development Workflow:"
	@echo "  dev        - Start services and run app in development mode"
	@echo "  restart    - Restart the application container"
	@echo "  rebuild    - Rebuild and restart application"
	@echo ""
	@echo "Cleanup:"
	@echo "  clean      - Clean up containers and volumes"
	@echo "  clean-all  - Clean everything including images"
	@echo ""
	@echo "Cloud Preparation:"
	@echo "  build      - Build container for cloud deployment"
	@echo "  deploy-prep - Prepare for cloud deployment"

# Initial setup
setup:
	@echo "Setting up local development environment..."
	@mkdir -p data/ducklake-data logs
	@cp .env.example .env || echo ".env already exists"
	@echo "Setup complete! Edit .env file if needed."

# Start all services
start:
	@echo "Starting local development services..."
	docker-compose up -d postgres kafka zookeeper kafka-ui
	@echo "Waiting for services to be ready..."
	@sleep 10
	@echo "Services started. You can now run 'make dev' to start the application."

# Start in development mode
dev: start
	@echo "Starting application in development mode..."
	docker-compose up --build ducklake-app

# Stop all services
stop:
	@echo "Stopping all services..."
	docker-compose down

# View logs
logs:
	docker-compose logs -f ducklake-app

# View all service logs
logs-all:
	docker-compose logs -f

# Restart just the application
restart:
	docker-compose restart ducklake-app

# Rebuild and restart application
rebuild:
	docker-compose build ducklake-app
	docker-compose up -d ducklake-app

# Run tests
test:
	@echo "Running test suite..."
	docker-compose exec ducklake-app python test_local.py || \
	docker run --rm --network ducklake_default \
		-e RUN_MODE=local \
		-e POSTGRES_HOST=localhost \
		-e KAFKA_BOOTSTRAP_SERVERS=ducklake-kafka:29092 \
		ducklake-app python test_local.py

# Open shell in application container
shell:
	docker-compose exec ducklake-app /bin/bash

# Clean up containers and volumes
clean:
	@echo "Cleaning up containers and volumes..."
	docker-compose down -v
	docker system prune -f

# Clean everything including images
clean-all: clean
	@echo "Removing all images..."
	docker-compose down --rmi all -v
	docker system prune -a -f

# Build for cloud deployment
build:
	@echo "Building container for cloud deployment..."
	docker build -f Dockerfile.cloud -t ducklake-app:latest .

# Prepare for cloud deployment
deploy-prep:
	@echo "Preparing for cloud deployment..."
	@echo "1. Build cloud container:"
	@echo "   make build"
	@echo ""
	@echo "2. Tag for your container registry:"
	@echo "   docker tag ducklake-app:latest <your-registry>/ducklake-app:latest"
	@echo ""
	@echo "3. Push to registry:"
	@echo "   docker push <your-registry>/ducklake-app:latest"
	@echo ""
	@echo "4. Deploy with your Terraform configuration"

# Quick development cycle
quick: rebuild logs

# Health check
health:
	@echo "Checking service health..."
	@docker-compose ps
	@echo ""
	@echo "PostgreSQL:"
	@docker-compose exec postgres pg_isready -U postgres || echo "PostgreSQL not ready"
	@echo ""
	@echo "Kafka:"
	@docker-compose exec kafka kafka-topics --bootstrap-server kafka:29092 --list || echo "Kafka not ready"
