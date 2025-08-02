# Financial Data Pipeline

A reactive financial data aggregation system built with Java 24, RxJava 3, and Spring Boot. This project teaches reactive programming patterns and distributed systems concepts used in modern trading platforms.

## Quick Start

```bash
# 1. Start infrastructure
docker-compose up -d

# 2. Run the application
./gradlew bootRun

# 3. Check health
curl http://localhost:8080/actuator/health
```

## Technology Stack

- **Java 24** - Latest LTS with modern language features
- **RxJava 3** - Reactive streams for handling high-volume market data
- **Spring Boot 3.2** - Framework for dependency injection and configuration
- **Spring WebFlux** - Reactive REST APIs
- **gRPC** - High-performance streaming APIs
- **Apache Kafka** - Event streaming platform
- **Redis** - In-memory caching
- **PostgreSQL + R2DBC** - Reactive database access
- **Gradle 8.14** - Build automation

## Learning Modules

1. **RxJava Basics** (2-3 hours) - Create observables and understand reactive fundamentals
2. **Backpressure & Concurrency** (2-3 hours) - Handle high-volume streams with proper threading
3. **Complex Operators** (3-4 hours) - Build financial algorithms using RxJava operators
4. **APIs - gRPC & WebFlux** (2-3 hours) - Serve data via both streaming protocols
5. **Data Integration** (2-3 hours) - Connect to databases and message queues reactively
6. **Production Patterns** (3-4 hours) - Add monitoring, error handling, and reliability

## Development Commands

```bash
# Run application
./gradlew bootRun

# Run tests
./gradlew test

# Run benchmarks
./gradlew jmh

# Generate gRPC classes
./gradlew generateProto

# View dependencies
./gradlew dependencies
```

## API Endpoints

- REST API: http://localhost:8080
- gRPC API: localhost:9090
- Metrics: http://localhost:8080/actuator/prometheus
- Health: http://localhost:8080/actuator/health

## Project Structure

```
financial-data-pipeline/
├── src/main/java/com/pipeline/
│   ├── models/         # Domain models
│   ├── ingester/       # Data ingestion components
│   ├── processor/      # Stream processing logic
│   ├── storage/        # Data persistence layer
│   ├── api/            # REST and gRPC APIs
│   └── config/         # Configuration classes
├── src/test/           # Unit and integration tests
├── src/jmh/            # Performance benchmarks
├── proto/              # Protocol buffer definitions
└── docs/               # Documentation and guides
```

## Getting Help

- Check the [TUTORIAL.md](TUTORIAL.md) for detailed exercises
- Review [PROJECT_CONTEXT.md](PROJECT_CONTEXT.md) for architecture details
- See module guides in `docs/module_guides/` for step-by-step instructions