# kafka_stmrkt_stream
# Real-Time Crypto Streaming Pipeline

A real-time end-to-end streaming data pipeline that ingests live cryptocurrency prices, streams through Apache Kafka, processes with Apache Spark Structured Streaming, and stores as Parquet files in AWS S3.

## Architecture
CoinGecko API → producer.py → Kafka (Docker) → Spark Structured Streaming (Docker) → AWS S3 (Parquet)

## Tech Stack
- **Apache Kafka** — real-time message streaming with KRaft mode (no Zookeeper)
- **Apache Spark 3.5** — structured streaming and data transformation
- **AWS S3** — Parquet file storage
- **Docker** — containerized Kafka and Spark cluster
- **Python** — producer and consumer scripts

## Project Structure
├── docker-compose.yml       # Kafka + Spark cluster setup
├── producer.py              # Fetches crypto prices and publishes to Kafka
├── spark_consumer.py        # Spark Structured Streaming job → S3
├── requirements.txt         # Python dependencies
└── README.md
## Setup & Run

### Prerequisites
- Docker Desktop
- Python 3.8+
- AWS account with S3 bucket and IAM credentials

### 1. Clone the repo
```bash
git clone https://github.com/your-username/your-repo-name.git
cd your-repo-name
```

### 2. Install dependencies
```bash
pip install -r requirements.txt
```

### 3. Configure AWS credentials
In `spark_consumer.py`, update:
```python
S3_BUCKET = "s3a://your-bucket-name/crypto-prices/"
AWS_ACCESS_KEY = "your-access-key"
AWS_SECRET_KEY = "your-secret-key"
```

### 4. Start Kafka and Spark
```bash
docker-compose up -d
```

### 5. Run the producer
```bash
python3 producer.py
```

### 6. Submit the Spark consumer
```bash
docker cp spark_consumer.py spark-master:/opt/spark_consumer.py

docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark_consumer.py
```

### 7. Verify in AWS S3
Check your S3 bucket — Parquet files appear every 30 seconds under `crypto-prices/`.

## Notes
- CoinGecko free tier allows ~30 calls/minute — producer is set to 30 second intervals
- AWS credentials should never be committed to GitHub — use environment variables in production
