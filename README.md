# Flink Stream Processing Platform

Real-time Apache Flink streaming application demonstrating stateful processing, Kafka integration, and AWS deployment patterns for personalization and recommendation workflows.

## Features

- **Stateful Stream Processing**: Event-time watermarking, windowed aggregations, and state management
- **Kafka Integration**: Consumes from Kafka topics with exactly-once semantics and backpressure handling
- **Fault Tolerance**: Checkpoint-based recovery with configurable savepoint strategies
- **MongoDB Serving Layer**: Low-latency read path for personalization results
- **Production Observability**: Custom metrics, CloudWatch integration, distributed tracing

## Architecture

```
Kafka Topic (user events)
    ↓
Flink Stream Processing
    ├── Event-time watermarking
    ├── Windowed aggregations (tumbling/sliding)
    ├── Stateful enrichment
    └── Fault-tolerant checkpointing
    ↓
MongoDB (serving layer)
    ↓
REST API (low-latency reads)
```

## Technical Stack

- **Apache Flink** 1.18 (Java API)
- **Kafka / AWS MSK** for event streaming
- **MongoDB Atlas** for serving layer
- **AWS S3** for checkpoint storage
- **CloudWatch** for metrics and monitoring
- **Docker** for local development

## Key Components

### 1. UserEventProcessor.java
Main Flink job implementing:
- Schema-aware Kafka deserializer
- Event-time assignment with watermark strategies
- Tumbling/sliding window aggregations
- User behavior state tracking
- MongoDB sink with connection pooling

### 2. PersonalizationFunction.java
KeyedProcessFunction implementing:
- Stateful user profile enrichment
- Time-based window expiration
- Late-event handling
- Custom metrics emission

### 3. CheckpointConfig.java
Production checkpoint configuration:
- Exactly-once semantics
- S3 checkpoint backend
- Incremental checkpointing
- Savepoint on failure

## Non-Functional Requirements

| Requirement | Implementation | Target |
|-------------|----------------|--------|
| **Correctness** | Exactly-once processing via checkpointing | 100% event delivery |
| **Fault Tolerance** | Savepoint recovery with S3 backend | < 2min RTO |
| **Backpressure** | Network buffer tuning + operator chaining | No data loss |
| **Performance** | Parallelism tuning + state backend optimization | 500K events/hour |
| **Observability** | Custom Flink metrics + CloudWatch dashboards | < 1min MTTD |

## Setup & Deployment

### Prerequisites
- Java 11+
- Docker & Docker Compose
- AWS CLI configured
- Kafka cluster (or AWS MSK)

### Local Development

```bash
# Start local Kafka + MongoDB
docker-compose up -d

# Build project
mvn clean package

# Run Flink job locally
./bin/flink run target/flink-stream-processing-poc-1.0-SNAPSHOT.jar

# Generate test events
python scripts/generate_events.py --topic user-events --count 10000
```

### Production Deployment (AWS)

```bash
# Build production artifact
mvn clean package -P production

# Upload to S3
aws s3 cp target/flink-stream-processing-poc-1.0-SNAPSHOT.jar s3://flink-jobs/

# Deploy via CloudFormation
aws cloudformation deploy \
  --template-file cfn/flink-job.yaml \
  --stack-name flink-personalization-prod \
  --parameter-overrides \
    FlinkJobJar=s3://flink-jobs/flink-stream-processing-poc-1.0-SNAPSHOT.jar \
    KafkaBootstrapServers=$KAFKA_BROKERS \
    MongoDBConnectionString=$MONGODB_URI
```

## Monitoring & Operations

### CloudWatch Dashboards
- **Throughput**: Records in/out per second, backpressure indicators
- **Latency**: Event-time lag, processing time percentiles
- **Checkpoints**: Success rate, duration, state size growth
- **Errors**: Failed events, deserialization errors, MongoDB write failures

### Operational Runbooks
- [Checkpoint Failure Recovery](docs/runbooks/checkpoint-recovery.md)
- [Backpressure Investigation](docs/runbooks/backpressure.md)
- [Schema Evolution](docs/runbooks/schema-evolution.md)
- [Scaling Strategy](docs/runbooks/scaling.md)

## Testing

```bash
# Unit tests
mvn test

# Integration tests (requires Docker)
mvn verify -P integration-tests

# Performance tests
./scripts/perf-test.sh --duration 600 --rate 1000
```

## Knowledge Transfer Materials

- [Flink Internals Overview](docs/architecture/flink-internals.md)
- [Watermarking Strategy](docs/architecture/watermarking.md)
- [State Management Patterns](docs/architecture/state-management.md)
- [Code Review Checklist](docs/development/code-review.md)

## License

MIT License - see LICENSE file for details
