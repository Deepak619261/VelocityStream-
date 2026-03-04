# Event Processing Playground (.NET 8 Edition)

This application demonstrates a scalable, event-driven microservices architecture using **.NET 8 Web API**, **.NET Worker Services**, **Entity Framework Core**, **Apache Kafka**, and **MySQL**.

## Prerequisites
- .NET 8 SDK
- Docker and Docker Compose

## Architecture 

1. **Producer Service**: A .NET Minimal API that exposes `/events/generate` to bulk-publish mock events to a Kafka topic.
2. **Kafka Broker**: Acts as the high-throughput message bus, using `Confluent.Kafka` clients to ensure persistence. 
3. **Consumer Service**: A scalable .NET Background Service that consumes the Kafka topic through a Consumer Group and writes the JSON events securely to a MySQL relational database via Entity Framework Core.
4. **Kafka UI**: Included in the architecture for an easy, visual way of tracking Topics, Partitions, Consumer Groups, and message streams.

## Setup & Running

### 1. Start Infrastructure
Run the following command to start Zookeeper, Kafka, MySQL, and Kafka-UI:
```bash
docker-compose up -d
```
MySQL will execute `init.sql` automatically, generating the `events` table. 

### 2. View Kafka UI
Open your browser and navigate to:
**http://localhost:8080**
You can view topics, monitor consumer groups, and manually inspect the `user-events` topic once messages begin flowing.

### 3. Start the Consumer
In a terminal, start the .NET background worker:
```bash
cd src/EventPlayground.Consumer
dotnet run
```
The consumer will start listening on the `user-events` topic.

### 4. Start the Producer
In a separate terminal, start the web API:
```bash
cd src/EventPlayground.Producer
dotnet run
```

### 5. Generate Events
To spawn 10,000 events, issue an HTTP POST request to the Web API:
```bash
curl -X POST "http://localhost:5000/events/generate?count=10000"
```
*(Swap out `5000` for whatever port `dotnet run` mapped your application to. By default minimal APIs in .NET 8 without https will run on port `5000` or `5001`. Check the console logs of the Producer for the exact port.)*

## Verifying

### Consumer Group Behavior
1. Run multiple instances of `EventPlayground.Consumer` in separate terminals.
2. Hit the producer API to generate thousands of events.
3. Observe how the topic's partitions are rebalanced across all active consumers seamlessly. You can also view this in real-time on Kafka UI under "Consumers".

### Data Persistence
Connect to the MySQL container to run queries:
```bash
docker exec -it <mysql_container_id> mysql -u event_user -pevent_password events_db
```
Using the `user_id` index makes queries very fast!
```sql
SELECT * FROM events WHERE user_id = '<uuid>';
```
