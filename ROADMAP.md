# CartWhisper Project Roadmap

A phased development and migration strategy for building out the CartWhisper recommendation system, starting with local Docker development and progressively adding cloud platforms and visualization tools.

---

## Table of Contents

- [Development Philosophy](#development-philosophy)
- [Phase 1: Local Foundation](#phase-1-local-foundation)
- [Phase 2: Add Business Visualization](#phase-2-add-business-visualization)
- [Phase 3: Snowflake Migration](#phase-3-snowflake-migration)
- [Phase 4: Databricks Migration](#phase-4-databricks-migration)
- [Phase 5: Full Cloud Deployment](#phase-5-full-cloud-deployment)
- [Skills Demonstrated by Phase](#skills-demonstrated-by-phase)
- [Timeline Estimate](#timeline-estimate)

---

## Development Philosophy

**Start local, migrate incrementally.**

Each phase builds on the previous one, and each migration becomes its own portfolio talking point. "I built it locally, then migrated to Snowflake and documented the process" is a stronger story than just building in the cloud from day one.

The current architecture is intentionally designed for this—connection strings and configs are externalized, making swaps straightforward.

---

## Phase 1: Local Foundation

**Goal:** Get the full pipeline running locally with Docker.

### Components
- [x] Kafka + Zookeeper for event streaming
- [x] Spark Structured Streaming for real-time processing
- [x] Airflow for orchestration
- [x] PostgreSQL for transactional data
- [x] Redis for caching
- [x] MinIO for object storage (S3-compatible)
- [x] dbt for data transformation
- [x] FastAPI for serving recommendations
- [x] Prometheus + Grafana for system monitoring

### Definition of Done
- [ ] All services start with `docker-compose up`
- [ ] Event simulator generates realistic traffic
- [ ] Recommendations are served via API with <100ms latency
- [ ] Airflow DAGs run successfully on schedule
- [ ] dbt models build without errors
- [ ] Grafana shows system metrics

### Key Files to Build Out
```
kafka/producers/event_simulator.py
kafka/consumers/recommendation_consumer.py
spark/streaming_jobs/realtime_aggregation.py
dbt/models/staging/*.sql
dbt/models/marts/*.sql
api/services/recommendation_service.py
```

---

## Phase 2: Add Business Visualization

**Goal:** Add a BI tool for business dashboards (not just ops monitoring).

### Option A: Metabase (Recommended for Speed)
- Open source, easy Docker setup
- Good for quick dashboards
- Connects directly to PostgreSQL

### Option B: Apache Superset
- More powerful, steeper learning curve
- Better for complex visualizations
- Also open source

### Implementation Steps

1. **Add to docker-compose.yml:**
```yaml
metabase:
  image: metabase/metabase:latest
  ports:
    - "3001:3000"
  environment:
    MB_DB_TYPE: postgres
    MB_DB_DBNAME: metabase
    MB_DB_PORT: 5432
    MB_DB_USER: postgres
    MB_DB_PASS: postgres
    MB_DB_HOST: postgres
  depends_on:
    - postgres
```

2. **Build dashboards on dbt marts:**
   - Conversion funnel (views → clicks → add-to-cart → purchase)
   - Recommendation CTR by model type
   - Trending products leaderboard
   - Daily/weekly revenue metrics
   - User cohort analysis

3. **Document dashboard designs** in `monitoring/metabase/README.md`

### Definition of Done
- [ ] Metabase/Superset container running
- [ ] At least 3 business dashboards created
- [ ] Dashboards refresh automatically with new data
- [ ] Screenshots added to main README

---

## Phase 3: Snowflake Migration

**Goal:** Migrate the analytical data warehouse from PostgreSQL to Snowflake.

### Why Snowflake?
- Mentioned in ~30% of analytics/data engineering job postings
- Separates compute from storage (key architectural concept)
- Native dbt integration
- Free trial available (no credit card for 30 days)

### Migration Steps

1. **Set up Snowflake account**
   - Sign up for free trial at snowflake.com
   - Create warehouse, database, and schema
   - Note connection credentials

2. **Update dbt configuration:**
```yaml
# dbt/profiles.yml
cartwhisper:
  target: snowflake
  outputs:
    snowflake:
      type: snowflake
      account: <your-account>
      user: <your-user>
      password: <your-password>
      role: ACCOUNTADMIN
      database: CARTWHISPER
      warehouse: COMPUTE_WH
      schema: ANALYTICS
      threads: 4
    local:
      type: postgres
      host: localhost
      # ... keep local config for development
```

3. **Modify dbt models (minimal changes):**
   - Update any PostgreSQL-specific syntax
   - Add Snowflake-specific materializations where beneficial
   - Test incrementally: `dbt run --target snowflake`

4. **Update Kafka Connect sink** (or create new Airflow DAG):
   - Stream raw events to Snowflake stage
   - Use Snowpipe for continuous ingestion (optional)

5. **Update Metabase connection** to point to Snowflake

6. **Document the migration:**
   - Create `docs/snowflake-migration.md`
   - Include gotchas, syntax differences, performance notes

### Definition of Done
- [ ] dbt models run successfully in Snowflake
- [ ] Data flows from Kafka → Snowflake
- [ ] Dashboards work with Snowflake backend
- [ ] Migration documented with lessons learned
- [ ] Local PostgreSQL still works (dual-target setup)

---

## Phase 4: Databricks Migration

**Goal:** Migrate Spark jobs to Databricks for managed Spark experience.

### Why Databricks?
- Industry standard for big data processing
- Mentioned in ~17% of data engineering job postings
- Delta Lake for reliable data lakes
- Free Community Edition available

### Migration Steps

1. **Set up Databricks Community Edition**
   - Sign up at community.cloud.databricks.com
   - Create a cluster

2. **Migrate Spark jobs:**
   - Upload `spark/streaming_jobs/*.py` as Databricks notebooks
   - Update connection configs (Kafka bootstrap servers, etc.)
   - Convert to Delta Lake format for better reliability

3. **Key code changes:**
```python
# Before (local Spark)
df.write.parquet("s3a://bucket/path")

# After (Databricks with Delta)
df.write.format("delta").save("/mnt/delta/path")
```

4. **Set up Databricks Jobs:**
   - Schedule streaming jobs to run continuously
   - Schedule batch jobs on cron

5. **Update Airflow DAGs** to use DatabricksSubmitRunOperator:
```python
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

run_spark_job = DatabricksSubmitRunOperator(
    task_id='run_feature_engineering',
    databricks_conn_id='databricks_default',
    existing_cluster_id='<cluster-id>',
    notebook_task={
        'notebook_path': '/Users/you/feature_engineering'
    }
)
```

6. **Document the migration** in `docs/databricks-migration.md`

### Definition of Done
- [ ] Spark streaming job runs in Databricks
- [ ] Batch jobs scheduled via Databricks Jobs or Airflow
- [ ] Data written to Delta Lake format
- [ ] Migration documented
- [ ] Local Spark still works for development

---

## Phase 5: Full Cloud Deployment

**Goal:** Deploy entire stack to AWS (or GCP/Azure) with Infrastructure as Code.

### Components to Migrate

| Local | AWS Equivalent |
|-------|----------------|
| Kafka | MSK |
| Redis | ElastiCache |
| PostgreSQL | RDS Aurora |
| MinIO | S3 |
| Airflow | MWAA |
| FastAPI | ECS or Lambda |
| Metabase | EC2 or Lightsail |

### Implementation Steps

1. **Build Terraform modules** in `infrastructure/terraform/aws/`:
   - `vpc/` - Networking
   - `msk/` - Kafka cluster
   - `elasticache/` - Redis
   - `rds/` - PostgreSQL (or keep Snowflake)
   - `ecs/` - API service
   - `mwaa/` - Airflow

2. **Create deployment scripts:**
```bash
# infrastructure/scripts/deploy.sh
cd infrastructure/terraform/aws
terraform init
terraform plan
terraform apply
```

3. **Update application configs** to read from AWS Secrets Manager

4. **Set up CI/CD** with GitHub Actions:
   - Run tests on PR
   - Deploy to staging on merge to `develop`
   - Deploy to prod on merge to `main`

### Definition of Done
- [ ] Terraform deploys full stack
- [ ] Application runs in AWS
- [ ] CI/CD pipeline functional
- [ ] Cost monitoring enabled
- [ ] Infrastructure documented

---

## Skills Demonstrated by Phase

| Phase | Key Skills for Resume |
|-------|----------------------|
| Phase 1 | Kafka, Spark Streaming, Airflow, dbt, Redis, Docker, FastAPI |
| Phase 2 | Data visualization, business metrics, dashboard design |
| Phase 3 | Snowflake, cloud data warehouses, dbt Cloud patterns |
| Phase 4 | Databricks, Delta Lake, managed Spark, notebook workflows |
| Phase 5 | AWS, Terraform, IaC, CI/CD, production deployment |

---

## Timeline Estimate

| Phase | Effort | Suggested Timeframe |
|-------|--------|---------------------|
| Phase 1 | 2-3 weeks | Start here |
| Phase 2 | 3-5 days | Add early for visual demos |
| Phase 3 | 1 week | After Phase 1 is solid |
| Phase 4 | 1 week | Can parallel with Phase 3 |
| Phase 5 | 2-3 weeks | When ready for production patterns |

**Recommendation:** Complete Phases 1-3 before job applications. Phases 4-5 can continue in parallel with your job search and serve as interview talking points ("here's what I'm building next").

---

## Quick Wins for Interviews

After each phase, you'll have concrete talking points:

- **Phase 1:** "I built a real-time recommendation engine processing 10K events/second with Kafka and Spark Streaming"
- **Phase 2:** "I created dashboards showing recommendation CTR improved 15% after tuning the model"
- **Phase 3:** "I migrated from PostgreSQL to Snowflake, reducing query times by 60% for our analytics workloads"
- **Phase 4:** "I moved our Spark jobs to Databricks and implemented Delta Lake for ACID transactions on our data lake"
- **Phase 5:** "I deployed the full stack to AWS using Terraform with zero-downtime deployments"

---

## Notes

- Keep the local Docker setup working even after cloud migrations—it's valuable for development and demos
- Document everything as you go; the migration docs themselves demonstrate communication skills
- Take screenshots and record metrics before/after each migration for quantifiable improvements
