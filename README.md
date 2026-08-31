# ORO Event-Driven Order Processing System

Welcome to the **ORO** project, an event-driven order processing system built with Spring Boot, PostgreSQL, Kafka, and Redis.

## Architecture

The project is structured as a multi-module Maven project consisting of several microservices and common libraries:

- **common-event-schemas**: Contains shared event schema definitions.
- **common-idempotency-starter**: A Spring Boot Starter providing idempotency capabilities.
- **order-service**: Manages order creation and lifecycle. (Port: `8081`)
- **payment-service**: Handles payment processing. (Port: `8082`)
- **inventory-service**: Manages product inventory and reservations. (Port: `8083`)
- **shipping-service**: Manages shipping and fulfillment. (Port: `8084`)

Each service has its own dedicated PostgreSQL database to ensure data independence. Event-driven communication is handled via Kafka, while Redis is used for fast, ephemeral state and idempotency checks.

## Prerequisites

- **Java 21**
- **Maven 3.8+**
- **Docker & Docker Compose**

## Local Infrastructure

The project includes a `docker-compose.yml` file to quickly spin up the required local infrastructure:
- **PostgreSQL 16** (Exposed on `5432`)
  - Automatically initializes four databases: `order_db`, `payment_db`, `inventory_db`, `shipping_db`.
  - Credentials: `postgres` / `password`
- **Redis 7** (Exposed on `6379`)
- **Kafka** (KRaft mode, Exposed on `9092`)
- **Kafka UI** (Exposed on `8090` for visualizing Kafka topics and messages)

### Starting the Infrastructure

```bash
docker compose up -d
```

### Stopping the Infrastructure

```bash
docker compose down -v
```

## Building the Project

From the root directory, you can build all modules and run tests using:

```bash
mvn clean install
```

## Running the Services

You can start each service individually through your IDE or using the Spring Boot Maven Plugin:

```bash
# Order Service
mvn -pl order-service spring-boot:run

# Payment Service
mvn -pl payment-service spring-boot:run

# Inventory Service
mvn -pl inventory-service spring-boot:run

# Shipping Service
mvn -pl shipping-service spring-boot:run
```

Ensure the Docker Compose infrastructure is running before starting the applications.
