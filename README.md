# A small datalake cluster

A small cluster composed of ducklake, kafka, postgres, and a custom service to consume messages from Kafka and insert them into Ducklake.

## Quick Start

1. **Setup environment:**
   ```bash
   make setup
   ```

2. **Start local development:**
   ```bash
   make start
   make dev
   ```

3. **Run tests:**
   ```bash
   make test
   ```

## Architecture

- **Local Mode**: PostgreSQL + Kafka + Local filesystem
- **Cloud Mode**: Azure PostgreSQL + Event Hub + Blob Storage + Managed Identity

## Development

See `docs/development-guide.md` for detailed development instructions.

## Deployment
TODO: deploy to Azure Container Apps using Terraform.
