# Notification Service — Event-Driven Architecture with Apache Kafka

A production-grade event-driven notification system built with Java Spring Boot and Apache Kafka. Payment events are published asynchronously to Kafka topics and consumed in real-time to generate and persist notifications.

## Architecture
```
Payment Event → Kafka Producer → payment-notifications Topic → Kafka Consumer → Notification Handler → PostgreSQL
```

## Features

- Async event publishing via Apache Kafka
- Real-time event consumption and processing
- Human-readable notification messages per event type
- Full notification audit trail in PostgreSQL
- Retry count tracking for failed notifications
- REST API for querying notification history
- Structured exception handling

## Tech Stack

- **Java 21**
- **Spring Boot 3.5.11**
- **Apache Kafka 4.2.0**
- **Spring Data JPA**
- **PostgreSQL 16**
- **Maven**
- **Lombok**

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/notifications/publish` | Publish a payment event to Kafka |
| GET | `/api/notifications` | Get all notifications |
| GET | `/api/notifications/{id}` | Get notification by ID |
| GET | `/api/notifications/recipient?email=` | Get notifications by email |
| GET | `/api/notifications/status?status=` | Get notifications by status |

## Event Types

| Event Type | Notification Message |
|------------|---------------------|
| PAYMENT_COMPLETED | Payment successfully processed confirmation |
| PAYMENT_FAILED | Payment failed with retry instructions |
| PAYMENT_REFUNDED | Payment refund confirmation |

## Getting Started

### Prerequisites
- Java 21+
- PostgreSQL 16+
- Apache Kafka 4.2.0+
- Maven 3.9+

### Setup Kafka (KRaft mode — no ZooKeeper needed)
```bash
# Generate cluster ID
bin/windows/kafka-storage.bat random-uuid

# Format storage
bin/windows/kafka-storage.bat format -t <uuid> -c config/server.properties --standalone

# Start Kafka
bin/windows/kafka-server-start.bat config/server.properties

# Create topic
bin/windows/kafka-topics.bat --create --topic payment-notifications \
  --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### Setup Application

1. Clone the repository
```
git clone https://github.com/muneebiqbal13337/notification-service.git
```

2. Create PostgreSQL database
```sql
CREATE DATABASE notification_db;
```

3. Configure credentials in `src/main/resources/application.properties`
```properties
spring.datasource.url=jdbc:postgresql://localhost:5432/notification_db
spring.datasource.username=postgres
spring.datasource.password=your_password
spring.kafka.bootstrap-servers=localhost:9092
```

4. Run the application
```
mvn spring-boot:run
```

API starts on `http://localhost:8082`

## Example — Publish a Payment Event
```json
POST /api/notifications/publish
{
    "paymentId": "PAY-001",
    "payerEmail": "john.doe@example.com",
    "payerName": "John Doe",
    "amount": "250.00",
    "currency": "USD",
    "status": "COMPLETED",
    "eventType": "PAYMENT_COMPLETED"
}
```

## Example — Notification Response
```json
{
    "id": 1,
    "eventType": "PAYMENT_COMPLETED",
    "entityId": "PAY-001",
    "recipientEmail": "john.doe@example.com",
    "message": "Dear John Doe, your payment of 250.00 USD has been successfully processed. Payment ID: PAY-001",
    "status": "DELIVERED",
    "retryCount": 0,
    "createdAt": "2026-03-09T16:13:33.92636",
    "processedAt": "2026-03-09T16:13:33.897437"
}
```

## How It Works

1. Client sends a payment event to `POST /api/notifications/publish`
2. Producer publishes the event to the `payment-notifications` Kafka topic
3. Consumer listens on all 3 partitions and picks up the event instantly
4. Consumer builds a personalised notification message based on event type
5. Notification is persisted to PostgreSQL with `DELIVERED` status
6. Full audit trail available via REST API
