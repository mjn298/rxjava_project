#!/bin/bash

echo "Starting infrastructure services..."

# Start all services
docker-compose up -d

# Wait for PostgreSQL to be ready
echo "Waiting for PostgreSQL..."
until docker-compose exec -T postgres pg_isready -U postgres > /dev/null 2>&1; do
    echo -n "."
    sleep 1
done
echo " Ready!"

# Wait for Kafka to be ready
echo "Waiting for Kafka..."
until docker-compose exec -T kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1; do
    echo -n "."
    sleep 1
done
echo " Ready!"

# Wait for Redis to be ready
echo "Waiting for Redis..."
until docker-compose exec -T redis redis-cli ping > /dev/null 2>&1; do
    echo -n "."
    sleep 1
done
echo " Ready!"

# Create Kafka topics
echo "Creating Kafka topics..."
docker-compose exec -T kafka kafka-topics --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic market-ticks \
    --partitions 3 \
    --replication-factor 1

docker-compose exec -T kafka kafka-topics --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic aggregated-data \
    --partitions 3 \
    --replication-factor 1

echo "Infrastructure is ready!"
docker-compose ps