# Kafka Consumer Challenge

A Python-based Kafka consumer that processes messages from a NestJS producer and stores them in MongoDB.

## Start

### Prerequisites

- Docker
- Docker Compose
- NestJS Producer (running on port 3000)

### 1. Clone the repository

```bash
git clone <repo-url>
cd consumer-kafka
```

### 2. Start the consumer services

```bash
# Start Kafka, MongoDB, and Python Consumer
docker-compose up --build
```

### 3. Verify services are running

```bash
# Check service status
docker-compose ps

# View logs
docker-compose logs python-consumer
```

### 4. Send a test message from your NestJS producer

```bash
curl -X POST http://localhost:3000/messages \
  -H "Content-Type: application/json" \
  -H "x-api-key: key-kafka-service" \
  -d '{"content":"Test message using Kafka"}'
```

### 5. Check processed messages

```bash
# Query messages from MongoDB
docker-compose run --rm python-consumer python utils/query_messages.py
```

## Services

### Kafka (Port 9092)

- **Image**: `confluentinc/cp-kafka:7.4.0`
- **Purpose**: Message broker for producer-consumer communication
- **External Port**: 9092 (accessible by NestJS producer)

### Zookeeper (Port 2181)

- **Image**: `confluentinc/cp-zookeeper:7.4.0`
- **Purpose**: Coordination service for Kafka
- **External Port**: 2181

### MongoDB (Port 27019)

- **Image**: `mongo:latest`
- **Purpose**: Database for storing processed messages
- **External Port**: 27019 (isolated from other MongoDB instances)

### Python Consumer (Docker)

- **Image**: Custom Python 3.11
- **Purpose**: Processes Kafka messages and stores in MongoDB
- **Dependencies**: Kafka, MongoDB

## 🔧 Configuration

### Environment Variables

```env
# MongoDB Configuration
MONGO_URI=mongodb://mongodb-consumer:27019/
MONGO_DATABASE=kafka_consumer_db
MONGO_COLLECTION=messages

# Kafka Configuration
KAFKA_BROKERS=kafka:9092
KAFKA_TOPIC=messages
KAFKA_GROUP_ID=message-consumer-group
```

### Docker Compose Services

```yaml
services:
  zookeeper:
    # Zookeeper coordination service

  kafka:
    # Kafka message broker

  mongodb-consumer:
    # MongoDB database

  python-consumer:
    # Python consumer application
```

## Development

### Local Development

```bash
# Create virtual environment
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Run consumer locally
python main.py
```

### Docker Development

```bash
# Build and run
docker-compose up --build

# View logs
docker-compose logs -f python-consumer

# Execute commands in container
docker-compose run --rm python-consumer python utils/query_messages.py
```

**Note**: This consumer is designed to work with a NestJS producer. Ensure your producer is configured to send messages to `localhost:9092`.
