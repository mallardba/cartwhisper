# Real-Time E-Commerce Recommendation System

> **Note**: This project is source-available for portfolio purposes only. See [LICENSE](./LICENSE) for details.

A production-grade data pipeline demonstrating real-time event processing, machine learning model orchestration, and scalable caching strategies. Built with modern data engineering tools commonly used at tech companies.

## Overview

This project simulates an e-commerce platform's recommendation engine, processing user events in real-time to deliver personalized product recommendations. The architecture is designed for local development with Docker but can be seamlessly migrated to cloud-managed services.

## Architecture

### Core Components

**Event Streaming Layer**
- **Apache Kafka**: Handles real-time event ingestion (user clicks, views, purchases)
- **Kafka Connect**: Streams data to PostgreSQL and S3 for long-term storage
- **Schema Registry**: Manages Avro schemas for event serialization

**Processing Layer**
- **Apache Spark Structured Streaming**: Processes Kafka streams for real-time aggregations
- **Python microservices**: Consumer services for recommendation generation
- **FastAPI**: REST API for serving recommendations and ingesting events

**Orchestration Layer**
- **Apache Airflow**: Schedules batch jobs, model training, and data warehouse ETL
- **DBT (Data Build Tool)**: Transforms raw data into analytics-ready tables

**Storage & Caching Layer**
- **Redis**: Caches user sessions, recommendations, and trending products
- **PostgreSQL**: Stores user profiles, product catalog, and transaction history
- **MinIO** (S3-compatible): Object storage for raw events and model artifacts

**Monitoring & Observability**
- **Prometheus**: Metrics collection from all services
- **Grafana**: Visualization dashboards for system health and business metrics
- **ELK Stack** (Elasticsearch, Logstash, Kibana): Centralized logging

## Technology Stack

| Category | Local Development | Cloud Migration Path |
|----------|------------------|---------------------|
| Event Streaming | Kafka + Zookeeper | AWS MSK / Confluent Cloud |
| Processing | Spark on Docker | AWS EMR / Databricks |
| Orchestration | Airflow (Docker) | AWS MWAA / Astronomer |
| Cache | Redis (Docker) | AWS ElastiCache / Redis Cloud |
| Database | PostgreSQL | AWS RDS / Aurora |
| Object Storage | MinIO | AWS S3 / GCS |
| API | FastAPI | AWS ECS / Lambda |
| Monitoring | Prometheus/Grafana | AWS CloudWatch / Datadog |

## Project Structure

```
.
├── airflow/
│   ├── dags/
│   │   ├── model_training_pipeline.py
│   │   ├── daily_analytics_etl.py
│   │   ├── recommendation_batch_update.py
│   │   └── data_quality_checks.py
│   ├── plugins/
│   └── requirements.txt
├── kafka/
│   ├── producers/
│   │   └── event_simulator.py
│   ├── consumers/
│   │   ├── recommendation_consumer.py
│   │   └── analytics_consumer.py
│   └── schemas/
│       ├── user_event.avsc
│       └── purchase_event.avsc
├── spark/
│   ├── streaming_jobs/
│   │   ├── realtime_aggregation.py
│   │   └── trending_products.py
│   └── batch_jobs/
│       └── feature_engineering.py
├── api/
│   ├── main.py
│   ├── routers/
│   │   ├── events.py
│   │   └── recommendations.py
│   ├── models/
│   └── services/
│       ├── redis_service.py
│       └── recommendation_service.py
├── ml/
│   ├── models/
│   │   ├── collaborative_filtering.py
│   │   └── content_based.py
│   ├── training/
│   │   └── train_model.py
│   └── feature_store/
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   └── dbt_project.yml
├── infrastructure/
│   ├── docker-compose.yml
│   ├── docker-compose.cloud.yml
│   └── terraform/
│       ├── aws/
│       └── modules/
├── monitoring/
│   ├── prometheus/
│   │   └── prometheus.yml
│   ├── grafana/
│   │   └── dashboards/
│   └── alerting/
├── tests/
│   ├── unit/
│   ├── integration/
│   └── load/
├── scripts/
│   ├── setup.sh
│   └── seed_data.py
├── .env.example
├── .gitignore
├── Makefile
└── README.md
```

## Data Flow

### Real-Time Path
1. **Event Generation**: User interactions generate events (view, click, add-to-cart, purchase)
2. **Kafka Ingestion**: Events published to Kafka topics (`user-events`, `purchase-events`)
3. **Stream Processing**: Spark Structured Streaming consumes events for real-time aggregations
4. **Recommendation Generation**: Python consumers process events and update Redis cache
5. **API Response**: FastAPI serves cached recommendations with <50ms latency

### Batch Path
1. **Scheduled Extraction**: Airflow DAG triggers daily at 2 AM UTC
2. **Data Transformation**: DBT models transform raw events into feature tables
3. **Model Training**: Airflow executes Spark job to train collaborative filtering model
4. **Batch Recommendations**: Pre-compute recommendations for all users
5. **Cache Update**: Bulk update Redis with new recommendations
6. **Analytics Reports**: Generate business metrics and send to stakeholders

## Key Features

### Real-Time Recommendations
- Collaborative filtering based on user behavior similarity
- Content-based filtering using product attributes
- Hybrid model combining both approaches
- A/B testing framework for model comparison

### Trending Products
- Real-time leaderboard updated every 30 seconds
- Sliding window calculations (last hour, last 24 hours, last 7 days)
- Weighted scoring: views (1x), clicks (2x), purchases (5x)

### User Session Management
- Session tracking with Redis TTL (30-minute expiry)
- Recently viewed products
- Shopping cart state
- Personalization context

### Analytics Pipeline
- Daily active users (DAU), monthly active users (MAU)
- Conversion funnel analysis
- Product performance metrics
- Recommendation click-through rates (CTR)

## Getting Started

### Prerequisites
- Docker Desktop (4GB+ RAM allocated)
- Docker Compose v2.0+
- Python 3.10+
- Make (optional, for shortcuts)

### Quick Start

1. **Clone and setup environment**
```bash
git clone <repository-url>
cd ecommerce-recommendation-system
cp .env.example .env
# Edit .env with your configuration
```

2. **Start infrastructure services**
```bash
docker-compose up -d zookeeper kafka redis postgres minio
```

3. **Initialize schemas and seed data**
```bash
make init-db
make seed-data
```

4. **Start processing services**
```bash
docker-compose up -d spark-master spark-worker
docker-compose up -d airflow-webserver airflow-scheduler
docker-compose up -d api
```

5. **Start monitoring stack**
```bash
docker-compose up -d prometheus grafana elasticsearch kibana
```

6. **Simulate user traffic**
```bash
python kafka/producers/event_simulator.py --users 1000 --duration 3600
```

7. **Access services**
- Airflow: http://localhost:8080 (admin/admin)
- Kafka UI: http://localhost:8081
- API Docs: http://localhost:8000/docs
- Grafana: http://localhost:3000 (admin/admin)
- Kibana: http://localhost:5601

### Configuration

Key environment variables in `.env`:

```bash
# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPICS=user-events,purchase-events,trending-products

# Redis
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_TTL_SESSIONS=1800
REDIS_TTL_RECOMMENDATIONS=86400

# PostgreSQL
POSTGRES_HOST=localhost
POSTGRES_DB=ecommerce
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres

# Spark
SPARK_MASTER=spark://localhost:7077
SPARK_EXECUTOR_MEMORY=2g

# API
API_RATE_LIMIT=100
API_CACHE_ENABLED=true
```

## Development Workflow

### Adding a New Airflow DAG
1. Create DAG file in `airflow/dags/`
2. Define tasks using TaskFlow API or traditional operators
3. Test locally: `docker exec airflow-webserver airflow dags test <dag_id>`
4. Deploy: Airflow auto-detects new DAGs

### Adding a New Kafka Consumer
1. Create consumer in `kafka/consumers/`
2. Define consumer group and topic subscription
3. Implement processing logic with error handling
4. Add monitoring metrics (messages processed, lag)
5. Deploy as separate Docker service or Kubernetes pod

### Training a New Model
1. Implement model in `ml/models/`
2. Create training script in `ml/training/`
3. Add Airflow DAG to schedule training
4. Store model artifacts in MinIO/S3
5. Update API to load and serve new model

### Creating DBT Models
1. Add SQL in `dbt/models/` with appropriate materialization
2. Define tests in schema.yml
3. Run locally: `docker exec dbt dbt run --models <model_name>`
4. Integrate into Airflow DAG for scheduling

## Testing

```bash
# Unit tests
pytest tests/unit/

# Integration tests (requires services running)
pytest tests/integration/

# Load testing
locust -f tests/load/api_load_test.py --host http://localhost:8000
```

## Monitoring & Alerts

### Metrics Tracked
- **Kafka**: Consumer lag, messages per second, partition distribution
- **Redis**: Hit rate, memory usage, key expiration rate
- **API**: Request latency (p50, p95, p99), error rate, throughput
- **Spark**: Job duration, shuffle size, executor utilization
- **Business**: CTR, conversion rate, revenue per user

### Pre-configured Alerts
- Consumer lag > 10,000 messages
- API error rate > 1%
- Redis memory > 80%
- Airflow DAG failure
- Model serving latency > 100ms

## Cloud Migration Path

### Phase 1: Managed Services (Minimal Code Changes)
- Kafka → AWS MSK
- Redis → AWS ElastiCache
- PostgreSQL → AWS RDS
- MinIO → S3
- Update connection strings in `.env`

### Phase 2: Serverless Components
- FastAPI → AWS Lambda + API Gateway
- Event consumers → Lambda functions triggered by MSK
- Add `infrastructure/terraform/aws/` for IaC

### Phase 3: Fully Managed Processing
- Spark → AWS EMR or Databricks
- Airflow → AWS MWAA
- Update DAGs for cloud-specific operators (EmrOperator, GlueOperator)

### Phase 4: Advanced Features
- Feature Store: AWS SageMaker Feature Store
- Model Training: SageMaker Training Jobs
- Model Serving: SageMaker Endpoints
- Data Lake: AWS Lake Formation

## Performance Optimizations

### Kafka
- Partition topics by user_id for even distribution
- Compress messages with Snappy or LZ4
- Tune `batch.size` and `linger.ms` for throughput

### Redis
- Use Redis Cluster for horizontal scaling
- Implement key expiration to manage memory
- Use pipelining for batch operations
- Consider Redis Streams for event sourcing

### Spark
- Tune `spark.sql.shuffle.partitions` based on data size
- Use broadcast joins for small dimension tables
- Enable adaptive query execution (AQE)
- Cache intermediate DataFrames strategically

### API
- Implement connection pooling for Redis and PostgreSQL
- Use async endpoints for I/O-bound operations
- Add rate limiting with Redis sliding window
- Enable response compression

## Security Best Practices

- Store secrets in environment variables, never in code
- Use Kafka ACLs for topic-level access control
- Enable Redis password authentication
- Implement API key authentication for endpoints
- Encrypt data at rest (PostgreSQL, S3)
- Encrypt data in transit (TLS for all services)
- Regular dependency updates and vulnerability scanning

## Common Issues & Troubleshooting

**Kafka consumer lag increasing**
- Scale up consumer instances
- Increase partition count
- Optimize processing logic
- Check for downstream bottlenecks (Redis, PostgreSQL)

**Redis memory exhaustion**
- Implement key expiration policies
- Use Redis eviction policies (allkeys-lru)
- Scale up Redis instance size
- Move cold data to PostgreSQL

**Airflow DAG not triggering**
- Check scheduler logs: `docker logs airflow-scheduler`
- Verify DAG has no syntax errors
- Ensure schedule interval is correct
- Check if DAG is paused in UI

**Spark job failures**
- Increase executor memory
- Add error handling and retries
- Check for data skew in partitions
- Review Spark UI for failed stages

## Contributing

1. Create feature branch: `git checkout -b feature/amazing-feature`
2. Write tests for new functionality
3. Ensure all tests pass: `make test`
4. Update documentation
5. Submit pull request

## Resources

- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Airflow Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [Spark Structured Streaming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [FastAPI Documentation](https://fastapi.tiangolo.com/)
- [DBT Documentation](https://docs.getdbt.com/)
- [Redis Best Practices](https://redis.io/docs/manual/patterns/)

<!-- ## License

MIT License - feel free to use this project for learning and portfolio purposes. -->

## Acknowledgments

Built as a learning project to demonstrate modern data engineering patterns and best practices used in production systems at scale.