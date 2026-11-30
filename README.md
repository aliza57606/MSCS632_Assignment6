# Concurrent Data Processing System
Java 17+ and Go implementations process 12 tasks with three workers. Each task sleeps for 80 ms and squares its input. Java uses a synchronized queue, synchronized results list and executor; Go uses channels, goroutines and a WaitGroup. Failed tasks receive an ERROR record, rather than silently disappearing. Results are sorted by ID before writing CSV. Worker log order can vary.

## Java
```
cd java
javac DataProcessingSystem.java
java DataProcessingSystem
java DataProcessingSystem errors.csv --error
java DataProcessingSystem missing-directory/results.csv
```
## Go
```
cd go
go run main.go
go run main.go errors.csv --error
go run main.go missing-directory/results.csv
```
Normal runs report 12 unique results and zero errors; injected failure runs report one error and still account for all 12 tasks. The missing-directory example demonstrates file error handling. Tasks are submitted as a finite batch before workers start.
