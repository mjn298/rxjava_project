#!/bin/bash

echo "Running performance benchmarks..."

# Build the project first
./gradlew clean build

# Run JMH benchmarks
echo "Starting JMH benchmarks..."
./gradlew jmh

# Generate report
echo "Benchmark results are available in build/reports/jmh/"

# Optional: Run specific benchmarks
# ./gradlew jmh -Pjmh.include=".*StreamProcessorBenchmark.*"