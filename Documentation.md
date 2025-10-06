# Kafka Stock Data Pipeline Documentation

## Table of Contents
1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Prerequisites](#prerequisites)
4. [Installation & Setup](#installation--setup)
5. [Configuration](#configuration)
6. [Usage](#usage)
7. [Database Schema](#database-schema)
8. [Troubleshooting](#troubleshooting)
9. [API Reference](#api-reference)
10. [Best Practices](#best-practices)

---

## Overview

This project implements a real-time data pipeline that fetches stock market data from the Polygon.io API, streams it through Apache Kafka, and stores it in a PostgreSQL database. The pipeline demonstrates modern data engineering practices including event streaming, microservices architecture, and containerization.

### Key Features
- **Real-time data streaming** using Apache Kafka
- **Automatic data persistence** to PostgreSQL
- **Upsert functionality** to handle duplicate stock tickers
- **Containerized deployment** with Docker Compose
- **Error handling and logging** for production reliability
- **Scalable architecture** supporting multiple consumers

### Use Cases
- Building stock market dashboards
- Real-time financial data analysis
- Historical stock data warehousing
- Learning Kafka and event-driven architecture

---

## Architecture

### System Design

```
┌─────────────┐      ┌─────────┐      ┌──────────┐      ┌────────────┐
│ Polygon API │─────▶│Producer │─────▶│  Kafka   │─────▶│  Consumer  │
│             │      │         │      │  Topic   │      │            │
└─────────────┘      └─────────┘      └──────────┘      └──────┬─────┘
                                                                │
                                                                ▼
                                                         ┌─────────────┐
                                                         │ PostgreSQL  │
                                                         │  Database   │
                                                         └─────────────┘
```

### Components

#### 1. **Producer** (`produceStock.py`)
- Fetches stock data from Polygon.io API
- Converts data to JSON format
- Publishes messages to Kafka topic "stocks"
- Handles API rate limiting and errors

#### 2. **Apache Kafka**
- Acts as message broker between producer and consumer
- Topic: `stocks`
- Provides durability and scalability
- Runs in KRaft mode (no Zookeeper required)

#### 3. **Consumer** (`consumeStock.py`)
- Subscribes to Kafka topic "stocks"
- Processes incoming messages
- Transforms data (type conversions, date parsing)
- Stores data in PostgreSQL with upsert logic

#### 4. **PostgreSQL Database**
- Stores processed stock data
- Table: `stocks`
- Primary key: `ticker`
- Persistent storage with Docker volumes

---

## Prerequisites

### Software Requirements
- **Docker Desktop** (version 20.0+)
- **Docker Compose** (version 2.0+)
- **Python** (version 3.8+)
- **Git** (for version control)

### Required Python Packages
```
confluent-kafka==2.3.0
psycopg2-binary==2.9.9
python-dotenv==1.0.0
requests==2.31.0
```

### API Access
- **Polygon.io API Key** (free tier available at https://polygon.io)

---

## Installation & Setup

### Step 1: Clone the Repository
```bash
git clone <your-repo-url>
cd first-kafka-project
```

### Step 2: Create Python Virtual Environment
```bash
# Windows
python -m venv .venv
.venv\Scripts\activate

# macOS/Linux
python3 -m venv .venv
source .venv/bin/activate
```

### Step 3: Install Dependencies
```bash
pip install confluent-kafka psycopg2-binary python-dotenv requests
```

### Step 4: Configure Environment Variables

Create a `.env` file in the project root:

```env
# Database Configuration
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
POSTGRES_DB=kafkaDB
POSTGRES_HOST=localhost

# API Configuration
POLYGON_API_KEY=your_api_key_here
```

**Important:** Replace `your_api_key_here` with your actual Polygon.io API key.

### Step 5: Start Docker Containers
```bash
docker-compose up -d
```

Verify containers are running:
```bash
docker ps
```

You should see `kafka` and `postgresDB` containers running.

### Step 6: Wait for Services to Initialize
```bash
# Check Kafka readiness
docker logs kafka

# Check PostgreSQL readiness
docker exec -it postgresDB pg_isready -U postgres
```

---

## Configuration

### Docker Compose Configuration (`compose.yaml`)

```yaml
services:
  kafka:
    image: confluentinc/cp-kafka:7.8.3
    container_name: kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_KRAFT_MODE: "true"
      CLUSTER_ID: "my-cluster-id"
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka:9093"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_LOG_DIRS: "/tmp/kraft-combined-logs"
    volumes:
      - kafka_kraft:/var/lib/kafka/data

  postgresDB:
    image: postgres:latest
    container_name: postgresDB
    restart: always
    environment:
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_DB: ${POSTGRES_DB}
    ports:
      - "5433:5432"
    env_file:
      - .env
    volumes:
      - pgdata:/var/lib/postgresql/data

volumes:
  kafka_kraft:
  pgdata:
```

### Kafka Consumer Configuration

```python
consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'first-kafka-test',
    'auto.offset.reset': 'earliest'
}
```

**Configuration Options:**
- `bootstrap.servers`: Kafka broker address
- `group.id`: Consumer group identifier for offset tracking
- `auto.offset.reset`: Start reading from earliest/latest message

### Kafka Producer Configuration

```python
producer_config = {
    'bootstrap.servers': 'localhost:9092'
}
```

---

## Usage

### Running the Pipeline

#### Option 1: Manual Execution

**Terminal 1 - Start Consumer (Keep Running):**
```bash
python consumeStock.py
```

Expected output:
```
🟢 Consumer is running and subscribed to topic = stocks
Connecting to Postgres DB...
✅ Connected to Postgres DB
Creating tables...
✅ Table created/verified

⏳ Waiting for messages...
```

**Terminal 2 - Run Producer:**
```bash
python produceStock.py
```

Expected output:
```
✅ Delivered to stocks [partition 0] at offset 0
Message: {"ticker":"AAPL","name":"Apple Inc.",...}
✅ Delivered to stocks [partition 0] at offset 1
...
✅ All messages sent to Kafka.
```

**Consumer Terminal Output:**
```
📩 Message #1 from topic 'stocks'
   Ticker: AAPL
✅ Inserted/Updated: AAPL - Apple Inc.

📩 Message #2 from topic 'stocks'
   Ticker: MSFT
✅ Inserted/Updated: MSFT - Microsoft Corporation
...
```

#### Option 2: Background Execution

```bash
# Run consumer in background
nohup python consumeStock.py > consumer.log 2>&1 &

# Run producer multiple times
python produceStock.py
```

### Verifying Data in Database

#### Method 1: Command Line
```bash
# View all stocks
docker exec -it postgresDB psql -U postgres -d kafkaDB -c "SELECT * FROM stocks;"

# Count total records
docker exec -it postgresDB psql -U postgres -d kafkaDB -c "SELECT COUNT(*) FROM stocks;"

# View specific ticker
docker exec -it postgresDB psql -U postgres -d kafkaDB -c "SELECT * FROM stocks WHERE ticker='AAPL';"

# View top 10 by name
docker exec -it postgresDB psql -U postgres -d kafkaDB -c "SELECT ticker, name, market FROM stocks LIMIT 10;"
```

#### Method 2: Interactive psql
```bash
docker exec -it postgresDB psql -U postgres -d kafkaDB
```

Then run SQL queries:
```sql
\dt                          -- List all tables
SELECT COUNT(*) FROM stocks; -- Count records
SELECT * FROM stocks WHERE active = true LIMIT 5;
\q                          -- Quit
```

#### Method 3: Using Database GUI
Connect with tools like **DBeaver**, **pgAdmin**, or **TablePlus**:
- **Host:** localhost
- **Port:** 5433
- **Database:** kafkaDB
- **Username:** postgres
- **Password:** postgres

---

## Database Schema

### Table: `stocks`

```sql
CREATE TABLE stocks (
    ticker TEXT PRIMARY KEY,
    name TEXT,
    market TEXT,
    locale TEXT,
    primary_exchange TEXT,
    type TEXT,
    active BOOLEAN,
    currency_name TEXT,
    cik TEXT,
    composite_figi TEXT,
    share_class_figi TEXT,
    last_updated_utc TIMESTAMP
);
```

### Column Descriptions

| Column | Type | Description | Example |
|--------|------|-------------|---------|
| `ticker` | TEXT | Stock symbol (Primary Key) | "AAPL" |
| `name` | TEXT | Company name | "Apple Inc." |
| `market` | TEXT | Market type | "stocks" |
| `locale` | TEXT | Country code | "us" |
| `primary_exchange` | TEXT | Main exchange | "NASDAQ" |
| `type` | TEXT | Security type | "CS" (Common Stock) |
| `active` | BOOLEAN | Trading status | true |
| `currency_name` | TEXT | Currency | "usd" |
| `cik` | TEXT | SEC Central Index Key | "0000320193" |
| `composite_figi` | TEXT | Financial Instrument Global ID | "BBG000B9XRY4" |
| `share_class_figi` | TEXT | Share class identifier | "BBG001S5N8V8" |
| `last_updated_utc` | TIMESTAMP | Last update time | "2025-01-01 00:00:00" |

### Example Query Results

```sql
SELECT ticker, name, active, primary_exchange 
FROM stocks 
WHERE active = true 
LIMIT 3;
```

| ticker | name | active | primary_exchange |
|--------|------|--------|------------------|
| AAPL | Apple Inc. | true | NASDAQ |
| MSFT | Microsoft Corporation | true | NASDAQ |
| GOOGL | Alphabet Inc. | true | NASDAQ |

---

## Troubleshooting

### Issue 1: Consumer Not Receiving Messages

**Symptom:** Consumer shows "Waiting for messages..." but never processes anything.

**Solutions:**

1. **Check if Kafka is running:**
```bash
docker ps | grep kafka
```

2. **Check Kafka topic exists:**
```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
```

3. **Reset consumer offset:**
```bash
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group first-kafka-test \
  --reset-offsets \
  --to-earliest \
  --topic stocks \
  --execute
```

4. **Check for messages in topic:**
```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic stocks \
  --from-beginning \
  --max-messages 5
```

### Issue 2: Database Connection Errors

**Symptom:** `psycopg2.OperationalError: connection to server failed`

**Solutions:**

1. **Check if PostgreSQL is running:**
```bash
docker ps | grep postgres
docker logs postgresDB
```

2. **Verify port is not in use:**
```bash
# Windows
netstat -ano | findstr :5433

# macOS/Linux
lsof -i :5433
```

3. **Test connection manually:**
```bash
docker exec -it postgresDB psql -U postgres -d kafkaDB
```

4. **Recreate containers:**
```bash
docker-compose down -v
docker-compose up -d
```

### Issue 3: Only First 100 Records Inserted

**Symptom:** Running producer multiple times doesn't add new records.

**Cause:** Consumer has already processed those offsets.

**Solutions:**

1. **Keep consumer running continuously** (recommended)
2. **Reset consumer offsets** (see Issue 1, Solution 3)
3. **Use unique consumer group ID:**
```python
import uuid
consumer_config = {
    'group.id': f'stocks-consumer-{uuid.uuid4()}'
}
```

### Issue 4: API Rate Limit Exceeded

**Symptom:** Producer fails with HTTP 429 error.

**Solutions:**

1. **Add delay between API calls:**
```python
import time
time.sleep(12)  # Free tier: 5 calls/minute
```

2. **Reduce limit parameter:**
```python
limit=10  # Instead of 100
```

3. **Upgrade Polygon.io plan** for higher limits

### Issue 5: Port Already in Use

**Symptom:** Docker fails to start: "port is already allocated"

**Solutions:**

1. **Change port in compose.yaml:**
```yaml
ports:
  - "5434:5432"  # Use different host port
```

2. **Stop conflicting service:**
```bash
# Windows
netstat -ano | findstr :5433
taskkill /PID <PID> /F

# macOS/Linux
lsof -i :5433
kill -9 <PID>
```

---

## API Reference

### Polygon.io API Endpoint

**URL:** `https://api.polygon.io/v3/reference/tickers`

**Method:** GET

**Parameters:**

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `market` | string | No | "stocks" | Market type |
| `active` | boolean | No | true | Filter active tickers |
| `order` | string | No | "asc" | Sort order (asc/desc) |
| `limit` | integer | No | 100 | Results per page (max 1000) |
| `sort` | string | No | "ticker" | Sort field |
| `apiKey` | string | Yes | - | Your API key |

**Example Request:**
```
https://api.polygon.io/v3/reference/tickers?market=stocks&active=true&limit=100&apiKey=YOUR_KEY
```

**Example Response:**
```json
{
  "results": [
    {
      "ticker": "AAPL",
      "name": "Apple Inc.",
      "market": "stocks",
      "locale": "us",
      "primary_exchange": "XNAS",
      "type": "CS",
      "active": true,
      "currency_name": "usd",
      "cik": "0000320193",
      "composite_figi": "BBG000B9XRY4",
      "share_class_figi": "BBG001S5N8V8",
      "last_updated_utc": "2024-01-01T00:00:00Z"
    }
  ],
  "status": "OK",
  "count": 100
}
```

---

## Best Practices

### 1. **Keep Consumer Running**
- Run consumer as a background service
- Use process managers like `systemd`, `supervisor`, or `pm2`
- Monitor consumer health with logging

### 2. **Error Handling**
- Always wrap API calls in try-except blocks
- Log errors to files for debugging
- Implement retry logic for transient failures

### 3. **Database Management**
- Regularly backup PostgreSQL data
- Create indexes on frequently queried columns
- Monitor database size and performance

### 4. **Security**
- Never commit `.env` file to version control
- Use strong passwords for PostgreSQL
- Restrict network access to Kafka and PostgreSQL

### 5. **Monitoring**
- Check consumer lag regularly
- Monitor Kafka topic size
- Set up alerts for pipeline failures

### 6. **Scalability**
- Use multiple Kafka partitions for parallel processing
- Add consumer instances to process faster
- Consider using Kafka Connect for production

### 7. **Data Quality**
- Validate data before inserting to database
- Handle missing or null values gracefully
- Implement data transformation rules

---

## Advanced Topics

### Running Multiple Consumers

Create multiple consumer instances to process messages in parallel:

```python
# consumer1.py
consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'first-kafka-test',  # Same group
    'auto.offset.reset': 'earliest'
}
```

Run multiple instances:
```bash
python consumeStock.py &  # Consumer 1
python consumeStock.py &  # Consumer 2
```

Kafka will automatically distribute partitions among consumers.

### Scheduling with Cron

Add to crontab to run producer hourly:
```bash
crontab -e

# Add this line
0 * * * * cd /path/to/project && /path/to/.venv/bin/python produceStock.py
```

### Data Retention Policies

Configure Kafka retention:
```bash
docker exec -it kafka kafka-configs \
  --bootstrap-server localhost:9092 \
  --entity-type topics \
  --entity-name stocks \
  --alter \
  --add-config retention.ms=604800000  # 7 days
```

---

## Project Structure

```
first-kafka-project/
├── compose.yaml              # Docker Compose configuration
├── .env                      # Environment variables (not in git)
├── .gitignore               # Git ignore file
├── requirements.txt         # Python dependencies
├── produceStock.py          # Kafka producer script
├── consumeStock.py          # Kafka consumer script
├── README.md                # Project documentation
└── .venv/                   # Python virtual environment
```

---

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/new-feature`)
3. Commit your changes (`git commit -m 'Add new feature'`)
4. Push to the branch (`git push origin feature/new-feature`)
5. Open a Pull Request

---

## License

This project is licensed under the MIT License.

---

## Resources

### Documentation
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Confluent Kafka Python](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)
- [Polygon.io API Docs](https://polygon.io/docs/stocks)

### Tutorials
- [Kafka Quickstart](https://kafka.apache.org/quickstart)
- [Docker Compose Guide](https://docs.docker.com/compose/)
- [Python psycopg2 Tutorial](https://www.psycopg.org/docs/)

---

## Support

For issues and questions:
- Open an issue on GitHub
- Check existing documentation
- Review troubleshooting section

---

**Last Updated:** October 6, 2025  
**Version:** 1.0.0