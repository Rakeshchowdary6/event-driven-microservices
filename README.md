# event-driven-microservices

A reference implementation of event-driven microservices using **Apache Kafka**, **Spring Boot 3.x**, and **Docker Compose**. Demonstrates producer/consumer patterns, dead-letter queues, idempotent consumers, and schema validation with Avro.

---

## Architecture

```
┌─────────────────┐        Kafka Topic          ┌──────────────────┐
│  Producer       │  ──── orders.created ──────▶ │  Consumer        │
│  Service        │                              │  Service         │
│  (port 8081)    │  ──── orders.dlq ──────────▶ │  (port 8082)     │
└────────┬────────┘                              └────────┬─────────┘
         │                                               │
    PostgreSQL                                      PostgreSQL
    (producer-db)                                  (consumer-db)
```

**Design decisions:**
- Kafka chosen over RabbitMQ for persistent, replayable event log and high throughput
- Avro schema registry enforces contract between services
- Idempotency key on consumer prevents duplicate processing on retry
- Dead-letter queue captures poison messages for investigation without blocking the main topic

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 3.2, Spring Kafka |
| Messaging | Apache Kafka 3.6, Confluent Schema Registry |
| Schema | Apache Avro |
| Database | PostgreSQL 15 |
| Containerisation | Docker, Docker Compose |
| Testing | JUnit 5, Mockito, Testcontainers |
| CI | GitHub Actions |

---

## Running Locally

**Prerequisites:** Docker Desktop, Java 21, Maven 3.9+

```bash
# 1. Start infrastructure
docker-compose -f docker/docker-compose.yml up -d

# 2. Start producer service
cd service-producer
mvn spring-boot:run

# 3. Start consumer service (new terminal)
cd service-consumer
mvn spring-boot:run

# 4. Send a test event
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"ORD-001","amount":150.00,"currency":"USD"}'

# 5. Check consumer processed it
curl http://localhost:8082/api/orders/ORD-001
```

**Stop everything:**
```bash
docker-compose -f docker/docker-compose.yml down -v
```

---

## Project Structure

```
event-driven-microservices/
├── service-producer/
│   └── src/main/java/com/example/producer/
│       ├── config/        KafkaProducerConfig.java
│       ├── controller/    OrderController.java
│       ├── model/         OrderEvent.java
│       └── service/       OrderProducerService.java
├── service-consumer/
│   └── src/main/java/com/example/consumer/
│       ├── config/        KafkaConsumerConfig.java
│       └── service/       OrderConsumerService.java
├── docker/
│   └── docker-compose.yml
├── docs/
│   └── architecture.png
└── .github/workflows/ci.yml
```

---

## Key Design Decisions

- **Idempotency:** Consumer checks a `processed_events` table before acting — safe to replay
- **DLQ:** After 3 retries, messages route to `orders.dlq` — an alerting rule fires in production
- **Schema Registry:** Avro schemas live in `/schemas` — breaking changes are rejected at publish time
- **Transactional outbox** pattern used in producer to avoid dual-write between DB and Kafka

---

## Tests

```bash
# Run all tests (uses Testcontainers — Docker required)
mvn test

# Run only unit tests
mvn test -Dgroups="unit"
```
