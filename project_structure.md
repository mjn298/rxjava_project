# Financial Data Pipeline - Java + RxJava + Gradle

## Project Overview

A reactive financial data aggregation system built with **Java 24**, **RxJava 3**, and **Gradle**. This project teaches reactive programming, distributed systems, and financial data processing patterns used in modern trading platforms.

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

## Project Structure

```
financial-data-pipeline/
├── README.md
├── PROJECT_CONTEXT.md
├── TUTORIAL.md
├── build.gradle
├── gradle.properties
├── settings.gradle
├── gradlew
├── gradlew.bat
├── gradle/
│   └── wrapper/
│       ├── gradle-wrapper.jar
│       └── gradle-wrapper.properties
├── .gitignore
├── docker-compose.yml
├── proto/
│   └── market_data.proto
├── src/
│   ├── main/
│   │   ├── java/com/pipeline/
│   │   │   ├── FinancialDataPipelineApplication.java
│   │   │   ├── config/
│   │   │   │   ├── KafkaConfig.java
│   │   │   │   ├── RedisConfig.java
│   │   │   │   └── DatabaseConfig.java
│   │   │   ├── models/
│   │   │   │   ├── MarketTick.java
│   │   │   │   ├── AggregatedData.java
│   │   │   │   └── TradingSession.java
│   │   │   ├── ingester/
│   │   │   │   ├── MarketDataSimulator.java
│   │   │   │   ├── KafkaProducer.java
│   │   │   │   └── ReactiveIngester.java
│   │   │   ├── processor/
│   │   │   │   ├── StreamProcessor.java
│   │   │   │   ├── PriceAggregator.java
│   │   │   │   └── TechnicalIndicators.java
│   │   │   ├── storage/
│   │   │   │   ├── PostgresRepository.java
│   │   │   │   ├── RedisCache.java
│   │   │   │   └── ReactiveDataService.java
│   │   │   └── api/
│   │   │       ├── grpc/
│   │   │       │   ├── MarketDataGrpcService.java
│   │   │       │   └── GrpcServerConfig.java
│   │   │       └── rest/
│   │   │           ├── MarketDataController.java
│   │   │           └── WebFluxConfig.java
│   │   └── resources/
│   │       ├── application.yml
│   │       └── logback-spring.xml
│   ├── test/
│   │   └── java/com/pipeline/
│   │       ├── integration/
│   │       │   └── PipelineIntegrationTest.java
│   │       ├── unit/
│   │       │   ├── MarketDataSimulatorTest.java
│   │       │   └── StreamProcessorTest.java
│   │       └── performance/
│   │           └── RxJavaBenchmark.java
│   └── jmh/
│       └── java/com/pipeline/
│           └── PerformanceBenchmarks.java
├── docs/
│   ├── architecture.md
│   ├── rxjava_patterns.md
│   └── module_guides/
│       ├── module_1_basics.md
│       ├── module_2_streams.md
│       ├── module_3_operators.md
│       ├── module_4_apis.md
│       ├── module_5_data.md
│       └── module_6_production.md
└── scripts/
    ├── setup.sh
    ├── start_infrastructure.sh
    └── run_benchmarks.sh
```

## Build Configuration

### build.gradle
```gradle
plugins {
    id 'java'
    id 'org.springframework.boot' version '3.2.0'
    id 'io.spring.dependency-management' version '1.1.4'
    id 'com.google.protobuf' version '0.9.4'
    id 'jacoco'
}

group = 'com.pipeline'
version = '0.1.0'

java {
    sourceCompatibility = JavaVersion.VERSION_24
    targetCompatibility = JavaVersion.VERSION_24
}

repositories {
    mavenCentral()
}

ext {
    rxjavaVersion = '3.1.8'
    grpcVersion = '1.58.0'
    protobufVersion = '3.24.0'
}

dependencies {
    // Spring Boot
    implementation 'org.springframework.boot:spring-boot-starter'
    implementation 'org.springframework.boot:spring-boot-starter-webflux'
    implementation 'org.springframework.boot:spring-boot-starter-data-r2dbc'
    implementation 'org.springframework.boot:spring-boot-starter-data-redis-reactive'
    implementation 'org.springframework.boot:spring-boot-starter-actuator'
    implementation 'org.springframework.kafka:spring-kafka'
    
    // RxJava
    implementation "io.reactivex.rxjava3:rxjava:${rxjavaVersion}"
    
    // Database
    implementation 'org.postgresql:r2dbc-postgresql'
    runtimeOnly 'org.postgresql:postgresql'
    
    // gRPC
    implementation 'net.devh:grpc-spring-boot-starter:2.15.0.RELEASE'
    implementation "io.grpc:grpc-netty-shaded:${grpcVersion}"
    implementation "io.grpc:grpc-protobuf:${grpcVersion}"
    implementation "io.grpc:grpc-stub:${grpcVersion}"
    
    // Protocol Buffers
    implementation "com.google.protobuf:protobuf-java:${protobufVersion}"
    
    // Financial calculations
    implementation 'org.javamoney:moneta:1.4.2'
    
    // JSON and validation
    implementation 'com.fasterxml.jackson.core:jackson-databind'
    implementation 'com.fasterxml.jackson.datatype:jackson-datatype-jsr310'
    implementation 'org.springframework.boot:spring-boot-starter-validation'
    
    // Monitoring
    implementation 'io.micrometer:micrometer-registry-prometheus'
    
    // Development
    developmentOnly 'org.springframework.boot:spring-boot-devtools'
    annotationProcessor 'org.springframework.boot:spring-boot-configuration-processor'
    
    // Testing
    testImplementation 'org.springframework.boot:spring-boot-starter-test'
    testImplementation 'io.projectreactor:reactor-test'
    testImplementation 'org.springframework.kafka:spring-kafka-test'
    testImplementation 'org.testcontainers:junit-jupiter'
    testImplementation 'org.testcontainers:postgresql'
    testImplementation 'org.testcontainers:kafka'
    
    // Performance testing
    jmhImplementation 'org.openjdk.jmh:jmh-core:1.37'
    jmhAnnotationProcessor 'org.openjdk.jmh:jmh-generator-annprocess:1.37'
}

// Protocol Buffers
protobuf {
    protoc {
        artifact = "com.google.protobuf:protoc:${protobufVersion}"
    }
    plugins {
        grpc {
            artifact = "io.grpc:protoc-gen-grpc-java:${grpcVersion}"
        }
    }
    generateProtoTasks {
        all()*.plugins {
            grpc {}
        }
    }
}

// JMH Configuration
sourceSets {
    jmh {
        java.srcDirs = ['src/jmh/java']
        compileClasspath += sourceSets.main.runtimeClasspath
        runtimeClasspath += sourceSets.main.runtimeClasspath
    }
}

task jmh(type: JavaExec, dependsOn: 'jmhClasses') {
    classpath = sourceSets.jmh.runtimeClasspath
    mainClass = 'org.openjdk.jmh.Main'
}

// Testing
test {
    useJUnitPlatform()
    testLogging {
        events "passed", "skipped", "failed"
        exceptionFormat "full"
    }
}

// Code Coverage
jacoco {
    toolVersion = "0.8.8"
}

jacocoTestReport {
    reports {
        xml.required = true
        html.required = true
    }
}

// Spring Boot
springBoot {
    buildInfo()
}

// Custom development task
task runDev(type: JavaExec, dependsOn: 'classes') {
    group = 'application'
    description = 'Run with development profile'
    classpath = sourceSets.main.runtimeClasspath
    mainClass = 'com.pipeline.FinancialDataPipelineApplication'
    args = ['--spring.profiles.active=dev']
}
```

### gradle.properties
```properties
org.gradle.jvmargs=-Xmx2g -XX:MaxMetaspaceSize=512m
org.gradle.parallel=true
org.gradle.caching=true
org.gradle.configureondemand=true

app.version=0.1.0
app.name=financial-data-pipeline
```

### settings.gradle
```gradle
rootProject.name = 'financial-data-pipeline'
```

## Core Application Files

### src/main/java/com/pipeline/FinancialDataPipelineApplication.java
```java
package com.pipeline;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * Financial Data Pipeline Application
 * 
 * A reactive financial data processing system using RxJava 3.
 * Built for learning reactive programming and distributed systems.
 */
@SpringBootApplication
@EnableAsync
public class FinancialDataPipelineApplication {
    
    public static void main(String[] args) {
        SpringApplication.run(FinancialDataPipelineApplication.class, args);
    }
}
```

### src/main/java/com/pipeline/models/MarketTick.java
```java
package com.pipeline.models;

import com.fasterxml.jackson.annotation.JsonFormat;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Represents a single market data tick.
 * 
 * TODO: Module 1, Exercise 1.1 - Complete this class implementation
 */
public class MarketTick {
    
    private UUID id;
    private String symbol;
    private BigDecimal price;  // NEVER use double for financial data!
    private Long volume;
    
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
    private Instant timestamp;
    
    private String exchange;
    
    // Default constructor
    public MarketTick() {
        this.id = UUID.randomUUID();
        this.timestamp = Instant.now();
    }
    
    // Constructor for creating test data
    public MarketTick(String symbol, BigDecimal price, Long volume, String exchange) {
        this();
        this.symbol = symbol;
        this.price = price;
        this.volume = volume;
        this.exchange = exchange;
    }
    
    // TODO: Module 1, Exercise 1.1 - Implement this method
    public boolean isExpensive() {
        // Return true if price > $100
        // Hint: Use price.compareTo(BigDecimal.valueOf(100)) > 0
        return false; // TODO: Replace this
    }
    
    // TODO: Module 1, Exercise 1.1 - Add getters and setters
    
    public UUID getId() { return id; }
    public void setId(UUID id) { this.id = id; }
    
    // TODO: Add remaining getters/setters for:
    // - symbol
    // - price  
    // - volume
    // - timestamp
    // - exchange
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        MarketTick that = (MarketTick) o;
        return Objects.equals(id, that.id);
    }
    
    @Override
    public int hashCode() {
        return Objects.hash(id);
    }
    
    @Override
    public String toString() {
        return String.format("MarketTick{symbol='%s', price=%s, volume=%d, timestamp=%s}", 
                symbol, price, volume, timestamp);
    }
}
```

### src/main/java/com/pipeline/ingester/MarketDataSimulator.java
```java
package com.pipeline.ingester;

import com.pipeline.models.MarketTick;
import io.reactivex.rxjava3.core.Observable;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Simulates real-time market data using RxJava observables.
 * 
 * TODO: Module 1, Exercise 1.2 - Implement tick generation
 */
@Component
public class MarketDataSimulator {
    
    private final Random random = new Random();
    private final List<String> symbols = List.of("AAPL", "GOOGL", "MSFT", "TSLA", "AMZN");
    
    /**
     * Generate market ticks for a single symbol.
     * 
     * TODO: Module 1, Exercise 1.2 
     * - Create Observable that emits ticks every 100ms
     * - Use realistic price movements (random walk)
     * - Start with base price and apply small random changes
     */
    public Observable<MarketTick> generateTicks(String symbol) {
        // TODO: Implement this method
        // Hint: Use Observable.interval(100, TimeUnit.MILLISECONDS)
        //       .map(tick -> createMarketTick(symbol, currentPrice))
        
        return Observable.empty(); // Replace this
    }
    
    /**
     * Generate ticks for multiple symbols simultaneously.
     * 
     * TODO: Module 2 - Merge multiple symbol streams
     */
    public Observable<MarketTick> generateMultiSymbolTicks() {
        // TODO: Create observables for each symbol and merge them
        // Hint: Use Observable.merge()
        
        return Observable.empty(); // Replace this
    }
    
    /**
     * Generate high-frequency ticks for stress testing.
     * 
     * TODO: Module 2 - Handle backpressure
     */
    public Observable<MarketTick> generateHighFrequencyTicks(String symbol, int ticksPerSecond) {
        // TODO: Generate ticks at specified frequency
        // Consider backpressure handling
        
        return Observable.empty(); // Replace this
    }
    
    // Helper method for realistic price movements
    private BigDecimal simulatePriceMovement(BigDecimal currentPrice) {
        // 2% volatility with normal distribution
        double changePercent = random.nextGaussian() * 0.02;
        double multiplier = 1.0 + changePercent;
        return currentPrice.multiply(BigDecimal.valueOf(multiplier));
    }
    
    // Helper to get base price for symbol
    private BigDecimal getBasePrice(String symbol) {
        return switch (symbol) {
            case "AAPL" -> BigDecimal.valueOf(150.0);
            case "GOOGL" -> BigDecimal.valueOf(2800.0);
            case "MSFT" -> BigDecimal.valueOf(300.0);
            case "TSLA" -> BigDecimal.valueOf(200.0);
            case "AMZN" -> BigDecimal.valueOf(3200.0);
            default -> BigDecimal.valueOf(100.0);
        };
    }
}
```

### src/main/resources/application.yml
```yaml
spring:
  application:
    name: financial-data-pipeline
    
  profiles:
    active: dev
    
  r2dbc:
    url: r2dbc:postgresql://localhost:5432/financial_data
    username: postgres
    password: password
    pool:
      initial-size: 10
      max-size: 20
      
  data:
    redis:
      host: localhost
      port: 6379
      timeout: 2000ms
      
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      acks: all
      retries: 3
    consumer:
      group-id: financial-pipeline
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      auto-offset-reset: earliest
      
grpc:
  server:
    port: 9090
    
server:
  port: 8080
  
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
  endpoint:
    health:
      show-details: always
      
logging:
  level:
    com.pipeline: DEBUG
    io.reactivex: DEBUG
    org.springframework.kafka: INFO
  pattern:
    console: "%d{HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n"
```

### docker-compose.yml
```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: true

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    command: redis-server --appendonly yes
    volumes:
      - redis_data:/data

  postgres:
    image: postgres:15-alpine
    environment:
      POSTGRES_DB: financial_data
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: password
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data

volumes:
  redis_data:
  postgres_data:
```

### .gitignore
```gitignore
# Gradle
.gradle/
build/
!gradle/wrapper/gradle-wrapper.jar

# Java
*.class
*.jar
!gradle/wrapper/*.jar
*.war
*.ear

# IDE
.idea/
*.iws
*.iml
*.ipr
.vscode/

# OS
.DS_Store
Thumbs.db

# Logs
*.log
logs/

# Environment
.env
.env.local

# Database
*.db
*.sqlite

# Spring Boot
application-local.yml
```

## Learning Modules

### Module 1: RxJava Basics (2-3 hours)
**Goal**: Create observables and understand reactive fundamentals

**Exercises**:
1. Complete `MarketTick` class with proper getters/setters
2. Implement `generateTicks()` method using `Observable.interval()`
3. Add price validation and movement simulation
4. Write unit tests for market tick generation

### Module 2: Backpressure & Concurrency (2-3 hours)  
**Goal**: Handle high-volume streams with proper threading

**Exercises**:
1. Implement `generateMultiSymbolTicks()` using `Observable.merge()`
2. Add backpressure handling with `Flowable`
3. Use different schedulers for I/O vs computation
4. Benchmark performance with JMH

### Module 3: Complex Operators (3-4 hours)
**Goal**: Build financial algorithms using RxJava operators

**Exercises**:
1. Implement moving averages using `window()` operator
2. Create MACD indicator with `combineLatest()`
3. Build risk monitoring with `scan()` and `filter()`
4. Add error handling and retry logic

### Module 4: APIs - gRPC & WebFlux (2-3 hours)
**Goal**: Serve data via both streaming protocols

**Exercises**:
1. Create gRPC service with bidirectional streaming
2. Build WebFlux REST endpoints with Server-Sent Events
3. Convert between RxJava and Reactor types
4. Implement proper error handling for both APIs

### Module 5: Data Integration (2-3 hours)
**Goal**: Connect to databases and message queues reactively

**Exercises**:
1. Implement R2DBC repository for market data
2. Add Redis caching with reactive operations
3. Create Kafka producer/consumer with RxJava
4. Build cache-aside pattern with fallback logic

### Module 6: Production Patterns (3-4 hours)
**Goal**: Add monitoring, error handling, and reliability

**Exercises**:
1. Implement circuit breaker pattern
2. Add metrics collection with Micrometer
3. Create health checks and readiness probes
4. Build graceful shutdown handling

## Getting Started

```bash
# 1. Create project
mkdir financial-data-pipeline
cd financial-data-pipeline

# 2. Initialize Gradle project
gradle init --type java-application --dsl groovy --test-framework junit-jupiter

# 3. Replace build.gradle with the version above

# 4. Create directory structure
mkdir -p src/main/java/com/pipeline/{models,ingester,processor,storage,api/grpc,api/rest,config}
mkdir -p src/main/resources
mkdir -p src/test/java/com/pipeline/{unit,integration,performance}
mkdir -p src/jmh/java/com/pipeline
mkdir -p proto docs/module_guides scripts

# 5. Copy the Java files above into appropriate directories

# 6. Start infrastructure
docker-compose up -d

# 7. Run the application
./gradlew bootRun

# 8. Start with Module 1!
# Implement MarketTick class and basic observables
```

## Development Commands

```bash
# Development workflow
./gradlew bootRun                    # Run application
./gradlew test                       # Run tests
./gradlew check                      # Run tests + quality checks
./gradlew jmh                        # Run performance benchmarks

# gRPC
./gradlew generateProto             # Generate protobuf classes

# Monitoring
./gradlew bootRun                   # App runs on :8080
# Metrics available at: http://localhost:8080/actuator/prometheus
# Health check: http://localhost:8080/actuator/health

# Dependency management
./gradlew dependencies              # Show dependency tree
./gradlew dependencyUpdates         # Check for updates (with plugin)
```

This project teaches reactive programming patterns used in real financial systems while building hands-on experience with the Java ecosystem's reactive stack.